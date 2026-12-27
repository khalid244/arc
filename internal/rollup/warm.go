package rollup

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

// Warming new cube files (rollup.warm_new_files; query pods). The builder gives
// every rebuilt day a new file name, so the first query over that day reads the
// file from object storage, however warm the rest of the cube is: with days
// rebuilt for late data, a good part of a 30-day range is cold each morning. A
// query pod sees new files the moment it reloads the manifests; it then reads
// each one once in the background, newest day first and one at a time, through
// the same connection pool and disk cache the queries use. Only cubes this pod
// has answered a query from are read: most cubes of a builder are never asked.

const (
	// warmServedWithin: a cube is warmed for this long after the last query
	// answered from it.
	warmServedWithin = 7 * 24 * time.Hour
	// warmMaxAge: only files built this recently are read. An older one that
	// turns up (a restart, a manifest that failed to load before, one put back)
	// was read when it was new; the disk cache outlives the process.
	warmMaxAge = 6 * time.Hour
	// warmMaxFile: the read holds the whole file in memory, and the disk cache
	// asks for all its blocks at once.
	warmMaxFile = 128 << 20
	// warmReadTimeout bounds one file; warmMaxPause the pause after it.
	warmReadTimeout = 5 * time.Minute
	warmMaxPause    = 30 * time.Second
)

// warmQueue holds the cube files waiting to be read.
type warmQueue struct {
	mu     sync.Mutex
	served map[string]time.Time // cube -> the last query answered from it
	queued map[string]bool      // files of the current manifests that were queued once
	queue  []string
	wake   chan struct{}
}

// SetWarmReader enables warming (with Config.WarmNewFiles): read runs a query
// that gives one number on the query connection pool. Call it before Start.
func (m *Manager) SetWarmReader(read func(ctx context.Context, sql string) (int64, error)) {
	m.warmRead = read
	m.warm.wake = make(chan struct{}, 1)
	m.warm.served = map[string]time.Time{}
}

func (m *Manager) warming() bool { return m.warmRead != nil && m.cfg.WarmNewFiles && !m.cfg.Builder }

// noteServed records that a query was answered from cube, a Decision's name
// for it.
func (m *Manager) noteServed(cube string, now time.Time) {
	if !m.warming() {
		return
	}
	m.warm.mu.Lock()
	m.warm.served[strings.TrimSuffix(cube, cteCubeSuffix)] = now
	m.warm.mu.Unlock()
}

// queueNewCubeFiles queues the recently built files of the served cubes that
// were not queued before, newest day first, and forgets queued ones that were
// replaced meanwhile.
func (m *Manager) queueNewCubeFiles(now time.Time) {
	w := &m.warm
	m.mu.RLock()
	defer m.mu.RUnlock()
	w.mu.Lock()
	defer w.mu.Unlock()
	day := map[string]string{} // file -> its manifest date
	for _, man := range m.manifests {
		if at, ok := w.served[man.CubeID]; !ok || now.Sub(at) > warmServedWithin {
			continue
		}
		for _, d := range man.Days {
			if built, ok := cubeFileBuildTime(d.URI); ok && now.Sub(built) <= warmMaxAge {
				day[d.URI] = d.Date
			}
		}
	}
	queued := make(map[string]bool, len(day))
	queue := w.queue[:0:0]
	for _, uri := range w.queue {
		if day[uri] != "" {
			queue = append(queue, uri)
		}
	}
	for uri := range day {
		if !w.queued[uri] {
			queue = append(queue, uri)
		}
		queued[uri] = true
	}
	sort.Slice(queue, func(i, j int) bool {
		if a, b := day[queue[i]], day[queue[j]]; a != b {
			return a > b
		}
		return queue[i] < queue[j]
	})
	w.queued, w.queue = queued, queue
	if len(queue) > 0 {
		select {
		case w.wake <- struct{}{}:
		default:
		}
	}
}

func (w *warmQueue) next() (string, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.queue) == 0 {
		return "", false
	}
	uri := w.queue[0]
	w.queue = w.queue[1:]
	return uri, true
}

// runWarmer reads the queued files until ctx ends. After each one it pauses for
// as long as the read took, so it never holds more than half of the storage
// bandwidth. A file that cannot be read is skipped: the first query over it
// reads it, as without warming.
func (m *Manager) runWarmer(ctx context.Context) {
	var files, failed int
	var bytes int64
	var busy time.Duration
	for {
		uri, ok := m.warm.next()
		if !ok {
			if files+failed > 0 {
				m.log.Info().Int("files", files).Int("failed", failed).Int64("bytes", bytes).Dur("read_time", busy).Msg("Rollup: new cube files read into the cache")
				files, failed, bytes, busy = 0, 0, 0, 0
			}
			select {
			case <-ctx.Done():
				return
			case <-m.warm.wake:
				continue
			}
		}
		start := time.Now()
		n, err := m.warmFile(ctx, uri)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			failed++
			m.log.Debug().Err(err).Str("file", uri).Msg("Rollup: new cube file not warmed")
		} else {
			files++
			bytes += n
		}
		took := time.Since(start)
		busy += took
		select {
		case <-ctx.Done():
			return
		case <-time.After(min(took, warmMaxPause)):
		}
	}
}

// warmFile reads one cube file as bytes, every block of it, and returns its
// size. Not with read_parquet: that decodes on all threads, and the queries of
// that moment wait for them. A panic in the driver is an error here: this
// goroutine has nobody to recover it.
func (m *Manager) warmFile(ctx context.Context, uri string) (n int64, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("panic: %v", p)
		}
	}()
	ctx, cancel := context.WithTimeout(ctx, warmReadTimeout)
	defer cancel()
	from := " FROM read_blob('" + esc(uri) + "')"
	if n, err = m.warmRead(ctx, "SELECT size"+from); err != nil {
		return 0, err
	}
	if n > warmMaxFile {
		return 0, fmt.Errorf("%d bytes, over the limit of %d", n, int64(warmMaxFile))
	}
	return m.warmRead(ctx, "SELECT octet_length(content)"+from)
}

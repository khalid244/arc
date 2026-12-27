package rollup

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

// warmReads is a warm reader that records the files it reads whole.
type warmReads struct {
	mu   sync.Mutex
	sqls []string
	size int64
	fail func(sql string) error
}

func (r *warmReads) read(_ context.Context, sql string) (int64, error) {
	if strings.HasPrefix(sql, "SELECT size") {
		return r.size, nil
	}
	r.mu.Lock()
	r.sqls = append(r.sqls, sql)
	r.mu.Unlock()
	if r.fail != nil {
		return r.size, r.fail(sql)
	}
	return r.size, nil
}

func (r *warmReads) list() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.sqls...)
}

// warmManager warms the given cubes: a query was just answered from them.
func warmManager(r *warmReads, now time.Time, served ...string) *Manager {
	m := &Manager{cfg: Config{WarmNewFiles: true}, log: zerolog.Nop(), manifests: map[string]*Manifest{}}
	m.SetWarmReader(r.read)
	for _, c := range served {
		m.noteServed(c, now)
	}
	return m
}

func cubeFile(day string, built time.Time) string {
	return fmt.Sprintf("s3://b/_arc/rollup/d/t/c/%s_%d.parquet", day, built.UnixNano())
}

func setDays(m *Manager, cube string, uris ...string) {
	man := &Manifest{CubeID: cube}
	for _, u := range uris {
		day := strings.SplitN(filepath.Base(u), "_", 2)[0]
		man.Days = append(man.Days, DayEntry{Date: day, URI: u})
	}
	man.Days = append(man.Days, DayEntry{Date: "2026-06-01-empty"}) // a marker without a file
	m.manifests[cube] = man
}

func TestQueueNewCubeFiles(t *testing.T) {
	now := time.Date(2026, 6, 30, 8, 0, 0, 0, time.UTC)
	m := warmManager(&warmReads{}, now, "a", "b (cte)")
	old28, new28, new29 := cubeFile("2026-06-28", now.Add(-30*time.Hour)), cubeFile("2026-06-28", now.Add(-10*time.Minute)), cubeFile("2026-06-29", now.Add(-2*time.Hour))
	setDays(m, "a", old28, new29)
	setDays(m, "b", "s3://b/_arc/rollup/d/t/b/2026-06-27.parquet") // a legacy name has no build time
	want := func(what string, uris ...string) {
		t.Helper()
		m.queueNewCubeFiles(now)
		if got := fmt.Sprint(m.warm.queue); got != fmt.Sprint(uris) {
			t.Fatalf("%s: %v, want %v", what, got, uris)
		}
	}
	want("only recently built files", new29)
	want("a reload without a change", new29)
	// The 28th was rebuilt, and the 29th again before it was read: its queued file is gone.
	newer29 := cubeFile("2026-06-29", now)
	setDays(m, "a", new28, newer29)
	want("after a rebuild, newest day first, the replaced file dropped", newer29, new28)
	m.warm.next()
	m.warm.next()
	want("a file is queued once")

	// A cube the first load missed, or one put back: its history is not new.
	b := cubeFile("2026-06-30", now.Add(-time.Hour))
	setDays(m, "b", cubeFile("2026-05-01", now.Add(-50*24*time.Hour)), cubeFile("2026-06-29", now.Add(-7*time.Hour)), b)
	want("a cube that turns up late", b)
	m.warm.next()

	// Nobody asks for this cube. Its new file waits for the first query, and one
	// that nobody asked for in a week is left alone again.
	c := cubeFile("2026-06-30", now.Add(-3*time.Hour))
	setDays(m, "c", c)
	want("a cube without queries")
	m.noteServed("c", now)
	want("after a query", c)
	m.warm.next()
	setDays(m, "a", cubeFile("2026-06-30", now.Add(8*24*time.Hour)))
	now = now.Add(8 * 24 * time.Hour)
	want("a week after the last query")
}

// The cube of a served query is noted by each way to route one.
func TestServedCubesAreNoted(t *testing.T) {
	f := tailFixture(t)
	m := warmManager(&warmReads{}, time.Now())
	m.router = f.r
	hour := sprintfWhere(tailSel, "2026-06-01 00:00:00+00", "2026-06-03 00:00:00+00")
	noted := func(route func()) int {
		m.warm.served = map[string]time.Time{}
		route()
		return len(m.warm.served)
	}
	for name, route := range map[string]func(){
		"auto": func() { m.RouteHTTP(hour, "") },
		"only": func() { m.RouteOnlyHTTP(hour, "") },
		"tail": func() { m.RouteTailHTTP(hour, "") },
	} {
		if noted(route) != 1 {
			t.Errorf("%s: noted %v, want the one cube", name, m.warm.served)
		}
	}
	if noted(func() { m.RouteHTTP("SELECT 1", ""); m.ExplainHTTP(hour, "") }) != 0 {
		t.Errorf("noted %v for a query that was not served", m.warm.served)
	}
	m.RouteHTTP("WITH b AS ("+hour+") SELECT sum(n) FROM b", "")
	for c := range m.warm.served {
		if strings.Contains(c, "(cte)") {
			t.Errorf("noted %q, want the cube's own name", c)
		}
	}
}

// A reload that is not clean still queues the files it did load.
func TestUncleanReloadStillWarms(t *testing.T) {
	db := openLocalDuck(t)
	defer db.Close()
	m := driftManager(t, db, t.TempDir(), newFakeStorage()) // its glob of s3://unused fails: every reload is unclean
	m.cfg.WarmNewFiles = true
	m.SetWarmReader((&warmReads{}).read)
	m.manifests = map[string]*Manifest{}
	now := time.Now()
	m.noteServed("a", now)
	setDays(m, "a", cubeFile("2026-06-29", now))
	m.routeOnlyRefresh(context.Background(), now)
	if m.lastCleanReload.Equal(now) {
		t.Fatal("precondition: the reload must not be clean")
	}
	if len(m.warm.queue) != 1 {
		t.Fatalf("queue = %v, want the new file", m.warm.queue)
	}
}

func TestWarmingIsForQueryPodsOnly(t *testing.T) {
	m := warmManager(&warmReads{}, time.Now())
	if !m.warming() {
		t.Fatal("enabled on a query pod")
	}
	m.cfg.Builder = true
	if m.warming() {
		t.Fatal("the builder must not warm")
	}
	m.cfg.Builder, m.cfg.WarmNewFiles = false, false
	if m.warming() {
		t.Fatal("off by default")
	}
	if (&Manager{cfg: Config{WarmNewFiles: true}}).warming() {
		t.Fatal("no reader, no warming")
	}
}

// Each queued file is read once. A failing read and a panicking driver are
// skipped, files queued later are picked up, and the loop ends with ctx.
func TestRunWarmer(t *testing.T) {
	now := time.Now()
	u := func(day string) string { return cubeFile(day, now) }
	r := &warmReads{fail: func(sql string) error {
		if strings.Contains(sql, "2026-06-29") {
			return errors.New("HTTP 503")
		}
		if strings.Contains(sql, "2026-06-28") {
			panic("boom")
		}
		return nil
	}}
	m := warmManager(r, now, "a", "b")
	setDays(m, "a", u("2026-06-27"), u("2026-06-28"), u("2026-06-29"))
	m.queueNewCubeFiles(now)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { m.runWarmer(ctx); close(done) }()
	waitFor := func(n int) []string {
		t.Helper()
		for i := 0; i < 500; i++ {
			if l := r.list(); len(l) >= n {
				return l
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("got %v, want %d reads", r.list(), n)
		return nil
	}
	got := waitFor(3)
	for i, day := range []string{"2026-06-29", "2026-06-28", "2026-06-27"} {
		if !strings.Contains(got[i], day) {
			t.Fatalf("read %d = %s, want %s", i, got[i], day)
		}
	}
	setDays(m, "b", u("2026-06-26"))
	m.queueNewCubeFiles(now)
	if got = waitFor(4); !strings.Contains(got[3], "2026-06-26") || len(got) != 4 {
		t.Fatalf("later file: %v", got)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the warmer did not stop with its context")
	}
}

// The statements read a real file, all of it, and leave out a huge one.
func TestWarmFileReadsACubeFile(t *testing.T) {
	db := openLocalDuck(t)
	file := filepath.Join(t.TempDir(), "2026-06-29_1.parquet")
	if _, err := db.Exec("COPY (SELECT now() AS bucket, 'x' AS region, 5 AS _cnt, 'ab'::BLOB AS _theta_u) TO '" + file + "' (FORMAT parquet)"); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(file)
	if err != nil {
		t.Fatal(err)
	}
	m := warmManager(&warmReads{}, time.Now())
	m.SetWarmReader(func(ctx context.Context, sql string) (n int64, err error) {
		err = db.QueryRowContext(ctx, sql).Scan(&n)
		return n, err
	})
	if n, err := m.warmFile(context.Background(), file); err != nil || n != info.Size() {
		t.Fatalf("read %d bytes, %v; the file has %d", n, err, info.Size())
	}
	if _, err := m.warmFile(context.Background(), file+".gone"); err == nil {
		t.Fatal("a missing file must be an error, not a silent success")
	}
	r := &warmReads{size: warmMaxFile + 1}
	if _, err := warmManager(r, time.Now()).warmFile(context.Background(), file); err == nil || len(r.list()) != 0 {
		t.Fatalf("a file over the limit was read: %v %v", r.list(), err)
	}
}

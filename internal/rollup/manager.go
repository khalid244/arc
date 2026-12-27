package rollup

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"github.com/basekick-labs/arc/internal/storage"
)

// Manager is the production orchestrator. It discovers tables across databases,
// auto-classifies each into a cube set, and incrementally materializes them
// ONE DAY AT A TIME (bounding memory) on a background tick — then keeps the
// read-path Router up to date. No table or column is hardcoded; everything is
// derived from the data and config.
type Manager struct {
	cfg Config
	s3  S3Params
	stg Storage
	log zerolog.Logger

	db       *sql.DB // connection for classification + glob discovery (no datasketches)
	execPath string  // path to this binary, for spawning build subprocesses

	workload *Workload // observed query dimensions, drives per-dim cube selection
	// instanceID names this pod's per-pod workload file. The hostname is the k8s
	// pod name: unique across replicas and stable across container restarts, so a
	// restarted pod resumes (and keeps overwriting) the same file.
	instanceID string
	// podPersistedSeq is the workload Seq at the last per-pod persist, so the
	// route-only loop skips the PUT when nothing new was recorded. Touched only
	// by the runRouteOnly goroutine — no locking needed.
	podPersistedSeq uint64
	// workloadResumePending is set when the startup workload read failed for a
	// reason other than "no file" (S3 down or slow). Until a later read
	// succeeds, nothing persists or plans from the partial in-memory counts, so
	// a restart during an outage can neither overwrite the saved workload nor
	// shrink cube selection.
	workloadResumePending bool
	// podCountsPending is set on the builder until the query pods' usage counts
	// were read in full once: a plan made without them drops cubes that are in use.
	podCountsPending  bool
	podCountsDeadline time.Time // plan with what loaded after this, so one unreadable file cannot stop the builder

	// srcPruner is the shared partition pruner the router uses to existence-prune
	// merge source reads (sourceWindowGlob). Set once at startup; nil = unpruned.
	srcPruner SourcePruner

	// compactionManifests is the read-only view of the compactor's manifests
	// (compaction_exclude.go). Set once at startup; nil = no exclusion.
	compactionManifests CompactionManifests

	mu              sync.RWMutex
	router          *Router                    // immutable once built; swapped atomically on change
	manifests       map[string]*Manifest       // source of truth, keyed by cubeKeyOf
	profiles        map[string]TableProfile    // source -> classified schema profile (cached)
	dimRichBailed   map[string]bool            // sources already warned for skipped dim-rich cube (log once)
	unsafeDimLogged sync.Map                   // sources already logged for skipped '/'-named dims (log once)
	targetedBailed  map[string]bool            // sources already warned for a skipped targeted cube (log once)
	plans           map[string]map[string]bool // source -> cube keys (cubeKeyOf) in its CURRENT plan, recorded by planSpecs
	strandedWarn    map[string]bool            // stranded cube keys already warned on eviction (log once)

	// uriRoot overrides the "s3://<bucket>" root for source partitions and cube
	// files. Production leaves it empty (S3 via httpfs); tests set it to a local
	// directory so the full build pipeline (glob -> temp table -> COPY -> manifest)
	// runs against local Parquet on a plain DuckDB connection.
	uriRoot string
	// monthProbeHook, when non-nil, observes every month source-schema probe
	// (test instrumentation for the probe-amplification bound; nil in production).
	monthProbeHook func(source, ym string)

	// Fresh-day priority state (fresh.go). Touched only by the builder goroutine.
	freshThrough   time.Time             // newest sealed day the fresh step is done with (built, or given up after freshMaxAttempts)
	freshAttempted time.Time             // newest sealed day the fresh step has attempted
	freshAttempts  int                   // failed attempts at freshAttempted
	freshFirstFail time.Time             // first failure at freshAttempted (give-up clock)
	heldSource     string                // source whose cube builds are in held
	heldSpecs      []CubeSpec            // that source's full cube plan for the running pass
	duckVersion    string                // DuckDB library version (folded into source fingerprints)
	dayDBPath      string                // DuckDB file buildExactDays holds a day's source in ("" = a TEMP table; see dayTable)
	dayDBAttached  bool                  // dayDBPath is attached as dayDBAlias
	rebuildLimits  []rebuildLimit        // parsed Config.RebuildLimits (rebuild_limit.go); nil = none
	daysRebuilt    map[string]bool       // source@date days the exact path rebuilt this pass (sketch cubes follow them)
	freshRetryAt   time.Time             // after a failed fresh step: no retry before this
	freshBackoff   time.Duration         // current retry backoff (0 = last run succeeded)
	inFresh        bool                  // re-entrancy guard: the fresh step runs the day loop that hosts its own hook
	held           map[string]*cubeBuild // cube key -> build state of the source the running pass is on
	tickBuilt      map[string]bool       // cube key@date persisted during the current tick
	runBuilt       map[string]bool       // cube key@date persisted during the running fresh step (nil outside it)
	nowFn          func() time.Time      // test clock for the fresh step; nil = time.Now
	genDirty       bool                  // a manifest was written since the last generation bump
	lastBump       time.Time             // when the generation was last bumped
	genSeq         uint64                // generation bump counter

	// lastGeneration is the builder generation this route-only pod last loaded
	// (generationChanged), and lastCleanReload when its manifests last reloaded
	// cleanly. Touched only by the runRouteOnly goroutine (and NewManager).
	lastGeneration  string
	lastCleanReload time.Time
}

// Storage is the subset of arc's storage backend the Manager needs (manifest
// read/write + batch delete for compaction). Table/day discovery is done via
// DuckDB glob, not the backend, so no directory-listing method is required.
type Storage interface {
	Read(ctx context.Context, path string) ([]byte, error)
	Write(ctx context.Context, path string, data []byte) error
	DeleteBatch(ctx context.Context, paths []string) error
	// StatFile returns the byte size of the object at path, or -1 (nil error) if it
	// does not exist. Used by compaction to skip manifest daily entries whose files
	// have been deleted out from under it (the build-side stale-pointer guard), so a
	// single missing daily no longer fails the whole month's COPY forever.
	StatFile(ctx context.Context, path string) (int64, error)

	// ListDirectories lists the immediate child "directories" (S3 CommonPrefixes via
	// Delimiter='/') under a key prefix — one level, NOT recursive. Source-day
	// discovery walks the partition tree with this instead of a recursive glob over
	// every object, the same delimiter-based listing the query path's partition
	// pruner uses.
	ListDirectories(ctx context.Context, prefix string) ([]string, error)
}

// S3Params configures the Manager's build connection (where it reads source
// Parquet and writes cube Parquet via DuckDB httpfs).
type S3Params struct {
	Endpoint, AccessKey, SecretKey, Bucket string
	PathStyle, UseSSL                      bool
}

// NewManager opens the build connection, loads any existing manifests, and wires
// an initial Router so queries are served immediately from whatever is already
// materialized (a restart resumes, it does not rebuild).
func NewManager(cfg Config, s3 S3Params, stg Storage, log zerolog.Logger) (*Manager, error) {
	cfg = cfg.withDefaults()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		return nil, fmt.Errorf("open duckdb: %w", err)
	}
	db.SetMaxOpenConns(1)
	// The Manager's own connection only classifies tables and globs partitions —
	// no datasketches, so the crash-prone sketch path never runs in the server
	// process (builds are subprocessed; see subprocess.go).
	if err := configureBuildConn(db, s3, cfg.MemLimit, cfg.BuildThreads, false); err != nil {
		db.Close()
		return nil, fmt.Errorf("configure duckdb: %w", err)
	}
	execPath, err := os.Executable()
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("resolve executable: %w", err)
	}
	m := &Manager{cfg: cfg, s3: s3, stg: stg, log: log, db: db, execPath: execPath, dayDBPath: "/tmp/duckdb_rollup_day.duckdb",
		workload: NewWorkload(), manifests: map[string]*Manifest{}, profiles: map[string]TableProfile{},
		dimRichBailed: map[string]bool{}, targetedBailed: map[string]bool{}, plans: map[string]map[string]bool{}, strandedWarn: map[string]bool{}}
	if host, herr := os.Hostname(); herr == nil && host != "" {
		m.instanceID = host
	} else {
		// No usable hostname (shouldn't happen in k8s): a startup-unique suffix
		// still keeps this pod's file from colliding with other replicas'.
		m.instanceID = fmt.Sprintf("pod-%d", time.Now().UnixNano())
	}
	// Resume the learned workload so cube selection survives restarts. Each pod
	// resumes only the file it OWNS: the builder its merged _workload.json, a
	// route-only pod its per-pod file. A route-only pod must NOT load
	// _workload.json — it would re-persist the builder's counts as its own and
	// the builder's merge would then count them twice.
	//
	// Every object-storage read in this constructor shares one bounded context:
	// NewManager runs before the HTTP server listens, so an unbounded read during
	// an S3 outage kept /health down (and a hung endpoint blocked startup
	// forever). Whatever does not load here is retried by the run loops.
	initCtx, cancelInit := context.WithTimeout(context.Background(), initialLoadTimeout)
	defer cancelInit()
	m.workloadResumePending = !m.resumeWorkload(initCtx)
	m.podCountsPending, m.podCountsDeadline = cfg.Builder, time.Now().Add(podCountsMaxWait)
	if err := db.QueryRow("SELECT library_version FROM pragma_version()").Scan(&m.duckVersion); err != nil {
		m.duckVersion = "unknown"
	}
	if limits, err := parseRebuildLimits(cfg.RebuildLimits); err != nil {
		// A bad value must not stop rollup: rebuild on every change, as without it.
		log.Error().Err(err).Msg("Rollup rebuild_limits invalid; ignoring it (changed days rebuild on every pass)")
	} else {
		m.rebuildLimits = limits
	}
	// Builder: bump the generation on its first tick, in case a previous builder
	// died with a bump pending. Route-only: this initial load is the baseline.
	m.genDirty = cfg.Builder
	gen, gok := m.readGeneration(initCtx)
	reloadStart := time.Now()
	if m.reloadRouter(initCtx) {
		m.lastCleanReload = reloadStart
		if gok {
			m.lastGeneration = gen
		}
	}
	return m, nil
}

func (m *Manager) workloadKey() string { return m.cfg.StoragePrefix + "/_workload.json" }

// podWorkloadKey is this pod's own observed-workload object. Route-only pods
// persist their recordings here (they never write _workload.json); the builder
// merges every file under _workload/ at the start of each tick. See Workload
// for the layering that keeps the scheme idempotent.
func (m *Manager) podWorkloadKey() string {
	return m.cfg.StoragePrefix + "/_workload/" + m.instanceID + ".json"
}

// mergePodWorkloads merges every per-pod workload file under
// <StoragePrefix>/_workload/ into the in-memory workload, so planSpecs sees the
// queries that landed on route-only replicas — without this the builder ranks
// dims by cardinality alone and the MaxDims cap cuts the dims dashboards
// actually group by. Discovery reuses the DuckDB glob the scan path already
// uses (no new Storage method); each file is merged under its key as namespace
// with replace semantics, so re-merging every tick never double-counts.
//
// It reports whether the listing worked and every file was read, now or before.
func (m *Manager) mergePodWorkloads(ctx context.Context) bool {
	pat := fmt.Sprintf("%s/%s/_workload/*.json", m.rootURI(), m.cfg.StoragePrefix)
	files, err := m.globFilesErr(pat)
	complete := err == nil
	for _, file := range files {
		key := m.keyFromURI(file)
		b, err := m.stg.Read(ctx, key)
		if err != nil || len(b) == 0 {
			// transient read failure: last merged snapshot stays in effect
			complete = complete && (err == nil || storage.IsNotFound(err) || m.workload.HasNamespace(key))
			continue
		}
		if err := m.workload.MergeNamespaceBytes(key, b); err != nil {
			m.log.Warn().Str("file", key).Err(err).Msg("Rollup per-pod workload file unparsable; skipped")
		}
	}
	return complete
}

// podCountsMaxWait is how long the builder waits for usage counts it cannot read.
const podCountsMaxWait = 4 * time.Hour

// usageCountsReady merges the query pods' usage counts and reports whether cubes
// may be planned: every count file was read once, or storage kept refusing one
// for podCountsMaxWait.
func (m *Manager) usageCountsReady(ctx context.Context) bool {
	read := m.mergePodWorkloads(ctx)
	if !m.podCountsPending {
		return true
	}
	if !read {
		if m.now().Before(m.podCountsDeadline) {
			return false
		}
		m.log.Warn().Dur("waited", podCountsMaxWait).Msg("Rollup planning with incomplete usage counts: some count files still cannot be read")
	}
	m.podCountsPending = false
	return true
}

// initialLoadTimeout bounds all object-storage reads NewManager does at startup.
// Production's first router load reads hundreds of cube manifests and takes
// ~17s on Hetzner; the bound only has to stop a hung store from blocking
// startup forever, well inside the 300s startupProbe budget.
var initialLoadTimeout = 2 * time.Minute

// resumeWorkload loads the workload file this pod owns into the in-memory
// counts. It reports true when the file was loaded or provably does not exist,
// false when storage could not answer (the caller retries later).
func (m *Manager) resumeWorkload(ctx context.Context) bool {
	key := m.workloadKey()
	if !m.cfg.Builder {
		key = m.podWorkloadKey()
	}
	b, err := m.stg.Read(ctx, key)
	if err == nil {
		if len(b) > 0 {
			_ = m.workload.LoadBytes(b)
		}
		return true
	}
	if storage.IsNotFound(err) {
		return true
	}
	if size, serr := m.stg.StatFile(ctx, key); serr == nil && size < 0 {
		return true
	}
	m.log.Warn().Err(err).Str("key", key).Msg("Rollup workload resume failed; retrying before the next persist")
	return false
}

// ensureWorkloadResumed retries a failed startup resume. It reports whether the
// workload is complete enough to persist or plan from.
func (m *Manager) ensureWorkloadResumed(ctx context.Context) bool {
	if !m.workloadResumePending {
		return true
	}
	rctx, cancel := context.WithTimeout(ctx, initialLoadTimeout)
	defer cancel()
	if m.resumeWorkload(rctx) {
		m.workloadResumePending = false
		return true
	}
	return false
}

// persistPodWorkloadIfDirty writes this pod's observed workload (absolute
// counters: resumed seed + own recordings) to its per-pod file, skipping the
// PUT when no query was recorded since the last write — the route-only tick
// would otherwise upload an identical object every few minutes per replica,
// needless pressure on object storage. A query recorded between the Seq read
// and the Write is persisted now but re-persisted next tick (harmless).
func (m *Manager) persistPodWorkloadIfDirty(ctx context.Context) {
	seq := m.workload.Seq()
	if seq == m.podPersistedSeq {
		return
	}
	if !m.ensureWorkloadResumed(ctx) {
		return
	}
	b, err := m.workload.Bytes()
	if err != nil {
		return
	}
	if err := m.stg.Write(ctx, m.podWorkloadKey(), b); err != nil {
		m.log.Warn().Err(err).Msg("Rollup per-pod workload persist failed; retries next tick")
		return
	}
	m.podPersistedSeq = seq
}

// RouteHTTP makes the Manager itself the stable RollupRouter handed to the query
// handler. It forwards to the current (immutable) Router, which the Manager swaps
// atomically as builds land — so a single SetRollupRouter at startup always sees
// the latest cubes without races.
func (m *Manager) RouteHTTP(sql, headerDB string) (rewritten string, served bool, cube string) {
	m.mu.RLock()
	r := m.router
	m.mu.RUnlock()
	if r == nil {
		return "", false, "no_router"
	}
	return r.RouteHTTP(sql, headerDB)
}

// RouteOnlyHTTP forwards the best-effort cube-only decision (X-Arc-Rollup-Only)
// to the current router — same atomic-swap contract as RouteHTTP.
func (m *Manager) RouteOnlyHTTP(sql, headerDB string) (rewritten string, served bool, cube string) {
	m.mu.RLock()
	r := m.router
	m.mu.RUnlock()
	if r == nil {
		return "", false, "no_router"
	}
	return r.RouteOnlyHTTP(sql, headerDB)
}

// ExplainHTTP forwards a non-executing rollup-support check to the live router.
func (m *Manager) ExplainHTTP(sql, headerDB string) (served bool, cube, reason string) {
	m.mu.RLock()
	r := m.router
	m.mu.RUnlock()
	if r == nil {
		return false, "", "rollup router not ready yet"
	}
	return r.ExplainHTTP(sql, headerDB)
}

func esc(s string) string { return strings.ReplaceAll(s, "'", "''") }
func urlStyle(pathStyle bool) string {
	if pathStyle {
		return "path"
	}
	return "vhost"
}

// Router returns the live read-path router (its cube/manifest set grows as builds
// complete). Safe to hand to the query handler once.
func (m *Manager) Router() *Router {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.router
}

// Close releases the build connection.
func (m *Manager) Close() error { return m.db.Close() }

// Start runs the forward-build loop until ctx is cancelled. It builds immediately
// on startup, then every ForwardTick. When Builder is false this process never
// materializes cubes — it only refreshes the read-path Router (see runRouteOnly),
// so a single builder pod can own writes while query replicas serve cubes.
func (m *Manager) Start(ctx context.Context) {
	if !m.cfg.Builder {
		m.runRouteOnly(ctx)
		return
	}
	m.log.Info().Dur("tick", m.cfg.ForwardTick).Str("grain", m.cfg.Grain).Int("fresh_days", m.cfg.FreshDays).
		Str("rebuild_limits", m.cfg.RebuildLimits).Msg("Rollup manager started")
	m.tick(ctx)
	t := time.NewTicker(m.cfg.ForwardTick)
	defer t.Stop()
	// While idle between ticks, still build a day as soon as it seals (during a
	// tick the pass itself checks between build units).
	f := time.NewTicker(freshPollInterval)
	defer f.Stop()
	for {
		select {
		case <-ctx.Done():
			m.log.Info().Msg("Rollup manager stopping")
			return
		case <-t.C:
			m.tick(ctx)
		case <-f.C:
			m.maybeFresh(ctx)
		}
	}
}

// runRouteOnly keeps the read-path Router fresh on pods that route but never build
// (rollup.builder = false). It re-reads cube manifests from object storage every
// RouterRefresh (clamped to ForwardTick), so cubes materialized by the sole builder
// pod become servable here within minutes, without this process running the
// (single-writer) build path. The initial Router was already wired in NewManager,
// so queries are served from the first request.
func (m *Manager) runRouteOnly(ctx context.Context) {
	refresh := m.cfg.routerRefresh()
	m.log.Info().Dur("refresh", refresh).Dur("full_reload", m.cfg.ForwardTick).Msg("Rollup router started (builder disabled on this pod)")
	// NewManager already did the initial load (and recorded the generation).
	t := time.NewTicker(refresh)
	defer t.Stop()
	w := time.NewTicker(m.cfg.ForwardTick)
	defer w.Stop()
	for {
		select {
		case <-ctx.Done():
			// Final flush so recordings since the last tick survive the rollover
			// (ctx is already cancelled, so the write gets its own context).
			m.persistPodWorkloadIfDirty(context.Background())
			m.log.Info().Msg("Rollup router stopping")
			return
		case <-t.C:
			m.routeOnlyRefresh(ctx, time.Now())
		case <-w.C:
			// Queries are RECORDED here (the router runs on every replica) but
			// cubes are planned on the builder pod — persist this pod's recordings
			// so the builder's per-tick merge can see them. Without this, reader
			// recordings died in memory and the workload signal stayed empty.
			m.persistPodWorkloadIfDirty(ctx)
		}
	}
}

// routeOnlyRefresh reloads manifests when the builder's generation changed (one
// tiny GET to find out), or when there was no clean reload for a whole
// ForwardTick — the safety net the supersede grace relies on. A reload that is
// not clean (listing or a manifest read failed) forgets the generation, so the
// next refresh retries instead of keeping stale manifests for a ForwardTick.
func (m *Manager) routeOnlyRefresh(ctx context.Context, now time.Time) {
	gen, changed := m.generationChanged(ctx)
	// Half a refresh of slack: refreshes fire every RouterRefresh, so a strict
	// ForwardTick comparison would randomly push the safety-net reload one whole
	// refresh later than the supersede grace assumes.
	if !changed && now.Sub(m.lastCleanReload) < m.cfg.ForwardTick-m.cfg.routerRefresh()/2 {
		return
	}
	if !m.reloadRouter(ctx) {
		m.lastGeneration = ""
		return
	}
	m.lastCleanReload = now
	if changed {
		m.lastGeneration = gen
	}
}

// tick performs one full pass: discover sources+days via glob, classify, build.
func (m *Manager) tick(ctx context.Context) {
	defer func() {
		if r := recover(); r != nil {
			m.log.Error().Interface("panic", r).Msg("Rollup tick panicked")
		}
	}()
	// Planning from a workload that never finished loading could drop cubes the
	// saved counts justify; S3 is unreachable in that case anyway.
	if !m.ensureWorkloadResumed(ctx) {
		m.log.Warn().Msg("Rollup tick skipped: saved workload not loaded yet")
		return
	}
	// Pull in what the query replicas observed BEFORE planning: queries land on
	// route-only pods, so without this merge planSpecs would see zero counts.
	if !m.usageCountsReady(ctx) {
		m.log.Warn().Msg("Rollup tick skipped: the query pods' usage counts are not loaded yet, and planning without them would drop cubes that are in use")
		return
	}
	m.tickBuilt = map[string]bool{}
	parts, complete := m.scanChecked(ctx)
	if m.freshDue() {
		m.runFresh(ctx, parts, complete) // newly sealed days first, ahead of the full pass
	}
	for source, days := range parts {
		select {
		case <-ctx.Done():
			return
		default:
		}
		m.maybeFresh(ctx)
		if err := m.buildSource(ctx, source, days); err != nil {
			m.log.Warn().Str("source", source).Err(err).Msg("Rollup build failed; will retry next tick")
		}
	}
	m.reloadRouter(ctx)
	m.persistWorkload(ctx)
	m.maybeBumpGeneration(ctx, true)
}

// persistWorkload saves the learned dim counts so cube selection survives restarts.
func (m *Manager) persistWorkload(ctx context.Context) {
	if m.workloadResumePending {
		return
	}
	if b, err := m.workload.Bytes(); err == nil {
		_ = m.stg.Write(ctx, m.workloadKey(), b)
	}
}

// scan discovers every "db.measurement" source and its available UTC days using
// delimiter-based directory listing — walking the partition tree db -> measurement
// -> YYYY -> MM -> DD one level at a time via the storage backend's ListDirectories
// (S3 CommonPrefixes). This lists O(partitions) directory entries instead of the old
// recursive "**" glob that enumerated EVERY Parquet object in the bucket each tick —
// the same way the query path's partition pruner avoids full-tree scans. No data scan.
// Per-prefix listing errors are logged and skipped (that subtree just builds a later
// tick) rather than failing the whole pass.
func (m *Manager) scan(ctx context.Context) map[string][]time.Time {
	out, _ := m.scanChecked(ctx)
	return out
}

// scanChecked is scan plus whether every listing succeeded (complete=false means
// some subtree is missing from out).
func (m *Manager) scanChecked(ctx context.Context) (out map[string][]time.Time, complete bool) {
	out = map[string][]time.Time{}
	dbs := m.cfg.Databases
	if len(dbs) == 0 {
		var err error
		if dbs, err = m.stg.ListDirectories(ctx, ""); err != nil {
			m.log.Warn().Err(err).Msg("Rollup scan: listing databases failed; skipping this tick")
			return out, false
		}
	}
	complete = true
	for _, db := range dbs {
		if err := ctx.Err(); err != nil {
			return out, false
		}
		if strings.HasPrefix(db, "_") { // internal prefixes: _arc cubes, _workload
			continue
		}
		meass, err := m.stg.ListDirectories(ctx, db)
		if err != nil {
			m.log.Warn().Str("db", db).Err(err).Msg("Rollup scan: listing measurements failed; skipping db this tick")
			complete = false
			continue
		}
		for _, meas := range meass {
			if m.skipMeasurement(db, meas) {
				continue
			}
			days, ok := m.scanDays(ctx, db, meas)
			if !ok {
				complete = false
			}
			if len(days) > 0 {
				sort.Slice(days, func(i, j int) bool { return days[i].Before(days[j]) })
				out[db+"."+meas] = days
			}
		}
	}
	return out, complete
}

// scanDays lists the available UTC partition days under db/measurement by walking the
// YYYY/MM/DD directory prefixes. Non-date directory names (e.g. an _arc cube folder)
// are filtered by the digit checks; per-prefix listing errors are logged and skipped.
func (m *Manager) scanDays(ctx context.Context, db, meas string) (days []time.Time, ok bool) {
	base := db + "/" + meas
	years, err := m.stg.ListDirectories(ctx, base)
	if err != nil {
		m.log.Warn().Str("source", db+"."+meas).Err(err).Msg("Rollup scan: listing years failed; skipping this tick")
		return nil, false
	}
	ok = true
	for _, y := range years {
		if !isNDigits(y, 4) {
			continue
		}
		months, err := m.stg.ListDirectories(ctx, base+"/"+y)
		if err != nil {
			m.log.Warn().Str("prefix", base+"/"+y).Err(err).Msg("Rollup scan: listing months failed; skipping")
			ok = false
			continue
		}
		for _, mo := range months {
			if !isNDigits(mo, 2) {
				continue
			}
			dds, err := m.stg.ListDirectories(ctx, base+"/"+y+"/"+mo)
			if err != nil {
				m.log.Warn().Str("prefix", base+"/"+y+"/"+mo).Err(err).Msg("Rollup scan: listing days failed; skipping")
				ok = false
				continue
			}
			for _, d := range dds {
				if !isNDigits(d, 2) {
					continue
				}
				if t, err := time.Parse("2006/01/02", y+"/"+mo+"/"+d); err == nil {
					days = append(days, t.UTC())
				}
			}
		}
	}
	return days, ok
}

// isNDigits reports whether s is exactly n ASCII digits — a guard for YYYY/MM/DD path
// segments, so non-partition directory names are ignored without a time.Parse attempt.
func isNDigits(s string, n int) bool {
	if len(s) != n {
		return false
	}
	for i := 0; i < n; i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// globFiles runs DuckDB's glob() to list S3 object paths matching pattern.
func (m *Manager) globFiles(pattern string) []string {
	out, _ := m.globFilesErr(pattern)
	return out
}

// globFilesErr is globFiles that also reports a failed glob (logged either way).
func (m *Manager) globFilesErr(pattern string) ([]string, error) {
	r, err := m.db.Query(fmt.Sprintf("SELECT file FROM glob('%s')", esc(pattern)))
	if err != nil {
		m.log.Warn().Str("pattern", pattern).Err(err).Msg("Rollup glob failed")
		return nil, err
	}
	defer r.Close()
	var out []string
	for r.Next() {
		var f string
		if err := r.Scan(&f); err == nil {
			out = append(out, f)
		}
	}
	return out, r.Err()
}

// skipMeasurement reports sources the rollup never builds or routes: internal
// (_-prefixed db/measurement), late-arrival variants (*_late — the late-event
// reorg merges these back into the base table, so rolling them up would
// double-count), and any operator-excluded measurement names.
func (m *Manager) skipMeasurement(db, meas string) bool {
	if db == "" || meas == "" {
		return true
	}
	if strings.HasPrefix(db, "_") || strings.HasPrefix(meas, "_") {
		return true
	}
	if strings.HasSuffix(meas, "_late") {
		return true
	}
	return m.excluded(meas)
}

func (m *Manager) excluded(ms string) bool {
	for _, e := range m.cfg.ExcludeMeasurements {
		if e == ms {
			return true
		}
	}
	return false
}

// ensureProfile classifies a source's schema once and caches it.
func (m *Manager) ensureProfile(source string) (TableProfile, error) {
	m.mu.RLock()
	p, ok := m.profiles[source]
	m.mu.RUnlock()
	if ok {
		return p, nil
	}
	p, err := ProfileTable(m.db, source, m.cfg.TimeCol, m.cfg.Grain, m.recentSampleGlob(source), m.cfg.classifyConfig())
	if err != nil {
		return TableProfile{}, err
	}
	m.mu.Lock()
	m.profiles[source] = p
	m.mu.Unlock()
	m.log.Info().Str("source", source).Int("dims", len(p.DimCard)).Int("metrics", len(p.Metrics)).
		Int("sketch_cols", len(p.SketchCols)).Msg("Rollup profiled table")
	// Continuous columns are ALWAYS metrics (intentional: the sampled cardinality
	// of a real-valued measure under-counts, and grouping a cube by it explodes the
	// cube toward source size). When such a column's sampled cardinality WAS
	// dim-eligible, that classification silently removes per-dim/dim-rich coverage
	// it would previously have had — surface it (once per source: profiles are
	// cached, so this branch runs once per process).
	if len(p.ForcedMetrics) > 0 {
		cols := make([]string, 0, len(p.ForcedMetrics))
		for c, card := range p.ForcedMetrics {
			cols = append(cols, fmt.Sprintf("%s(card=%d)", c, card))
		}
		sort.Strings(cols)
		m.log.Warn().Str("source", source).Strs("columns", cols).
			Msg("Rollup continuous column(s) forced to metric despite dim-eligible sampled cardinality; per-dim/dim-rich coverage for them is unavailable — group-by/filter on these columns falls through to source scans")
	}
	return p, nil
}

// planSpecs selects the cube set for a source (recomputed each tick as the
// workload grows): the coarse cube always; a per-dim cube for every low-card
// dimension (cheap, commonly grouped — covers the bulk out-of-the-box); and a
// per-dim cube for higher-cardinality dimensions only once they are actually
// queried (workload-driven, so storage scales with use). Capped at MaxDims.
func (m *Manager) planSpecs(source string) ([]CubeSpec, error) {
	p, err := m.ensureProfile(source)
	if err != nil {
		return nil, err
	}
	cubes := []CubeSpec{p.CoarseSpec()}
	queried := m.workload.DimCounts(source)
	type cand struct {
		dim     string
		card, q int
	}
	var cands []cand
	for d, card := range p.DimCard {
		if queried[d] < m.cfg.MinDimQueries {
			continue
		}
		if card <= m.cfg.MaxDimCard || queried[d] > 0 {
			cands = append(cands, cand{d, card, queried[d]})
		}
	}
	sort.Slice(cands, func(i, j int) bool {
		li, lj := cands[i].card <= m.cfg.MaxDimCard, cands[j].card <= m.cfg.MaxDimCard
		if li != lj {
			return li // low-card dims first (always built)
		}
		if cands[i].q != cands[j].q {
			return cands[i].q > cands[j].q // then most-queried
		}
		if cands[i].card != cands[j].card {
			return cands[i].card < cands[j].card
		}
		return cands[i].dim < cands[j].dim
	})
	var unsafeDims []string
	for i, c := range cands {
		if i >= m.cfg.MaxDims {
			break
		}
		// A dim whose name has a '/' (e.g. PostHog's "$feature/<flag>" and
		// "$survey_dismissed/<id>" properties) makes a cube folder with an extra
		// path level, which the router's manifest listing never loads: the cube
		// would be built every pass and never served. Skip it, but AFTER the
		// MaxDims cut, so it keeps its slot and no other dim's cube (and its full
		// backfill) appears in its place.
		if !cubeDimPathSafe(c.dim) {
			unsafeDims = append(unsafeDims, c.dim)
			continue
		}
		cubes = append(cubes, p.PerDimSpec(c.dim))
	}
	if len(unsafeDims) > 0 {
		if _, logged := m.unsafeDimLogged.LoadOrStore(source, true); !logged {
			sort.Strings(unsafeDims)
			m.log.Info().Str("source", source).Int("count", len(unsafeDims)).Strs("dims", unsafeDims).
				Msg("Rollup skipped per-dim cubes for dimensions with '/' in the name (the router cannot load them); group-by on them reads source")
		}
	}
	// Optional dim-rich cube: one exact cube over all eligible dims, covering
	// multi-dimension queries no single-dim cube can serve. lowCard is computed
	// ONCE and feeds both the spec decision and the skip warning, so the signal
	// can never diverge from the decision.
	if m.cfg.DimRich {
		lowCard := pathSafeDims(p.lowCardDims(m.cfg.MaxDimCard))
		if drs, ok := p.dimRichSpecFrom(lowCard, m.cfg.DimRichMaxDims); ok {
			cubes = append(cubes, drs)
		} else if len(p.DimCard) >= 2 {
			// The dim-rich cube was SKIPPED on a table that HAS >=2 dims, so some
			// multi-dimension queries will fall through to a full source scan
			// instead of rolling up. Make that observable, with the actual cause.
			// Logged once per source so it surfaces without spamming every tick.
			m.warnDimRichSkipped(source, p, lowCard)
		}
	}

	// Operator-declared targeted cubes for this source ([[rollup.cube]] blocks): an
	// explicit dim set the auto-deriver would never build (e.g. a multi-dim cube on a
	// wide table). No global knob, so it cannot catch an unrelated high-volume table.
	for _, tc := range m.cfg.TargetedCubes {
		if tc.Source != source {
			continue
		}
		if spec, ok := p.targetedSpec(tc.Dims, tc.Distinct); ok {
			cubes = append(cubes, spec)
		} else {
			m.warnTargetedCubeSkipped(source, tc)
		}
	}

	m.recordPlan(source, cubes)
	return cubes, nil
}

// recordPlan remembers the source's CURRENT cube set, so the reload path can
// evict stranded manifests (cubes a re-classification dropped) instead of
// serving their frozen coverage forever.
func (m *Manager) recordPlan(source string, cubes []CubeSpec) {
	keys := make(map[string]bool, len(cubes))
	for _, c := range cubes {
		keys[cubeKeyOf(c)] = true
	}
	m.mu.Lock()
	if m.plans == nil {
		m.plans = map[string]map[string]bool{}
	}
	m.plans[source] = keys
	m.mu.Unlock()
}

// warnTargetedCubeSkipped warns once per source when a configured [[rollup.cube]] block
// could not be built because a dim/distinct column is unknown to the table (or its dim
// set is empty) — surfacing a config typo as an operator signal instead of a silently
// missing cube. Once per source so a persistent bad config does not spam every tick.
func (m *Manager) warnTargetedCubeSkipped(source string, tc TargetedCube) {
	m.mu.Lock()
	first := !m.targetedBailed[source]
	m.targetedBailed[source] = true
	m.mu.Unlock()
	if !first {
		return
	}
	m.log.Warn().
		Str("source", source).
		Strs("dims", tc.Dims).
		Strs("distinct", tc.Distinct).
		Msg("Rollup targeted cube SKIPPED: a [[rollup.cube]] dim/distinct column is unknown to this table (or dims is empty) — fix the column names in config")
}

// warnDimRichSkipped emits a loud, once-per-source warning when the dim-rich
// cube is skipped — turning a silent multi-dim coverage gap into an
// operator-visible signal with the ACTUAL cause: either too many low-card dims
// (raise rollup.dim_rich_max_dims) or too few of them because medium-card dims
// were excluded (raise rollup.max_dim_card). Lists the eligible and excluded
// dims so the operator can see exactly which coverage is missing.
func (m *Manager) warnDimRichSkipped(source string, p TableProfile, lowCard []string) {
	m.mu.Lock()
	first := !m.dimRichBailed[source]
	m.dimRichBailed[source] = true
	m.mu.Unlock()
	if !first {
		return
	}
	low := make(map[string]bool, len(lowCard))
	for _, d := range lowCard {
		low[d] = true
	}
	var excluded []string // medium-card dims (card > MaxDimCard) the dim-rich union may not include
	for d, card := range p.DimCard {
		if !low[d] {
			excluded = append(excluded, fmt.Sprintf("%s(card=%d)", d, card))
		}
	}
	sort.Strings(excluded)
	ev := m.log.Warn().
		Str("source", source).
		Strs("eligible_low_card_dims", lowCard).
		Strs("excluded_medium_card_dims", excluded).
		Int("dim_rich_max_dims", m.cfg.DimRichMaxDims).
		Int("max_dim_card", m.cfg.MaxDimCard)
	if len(lowCard) > m.cfg.DimRichMaxDims {
		ev.Msg("Rollup dim-rich cube SKIPPED: too many low-card dims (> dim_rich_max_dims); multi-dimension queries on this source will fall through to source — raise rollup.dim_rich_max_dims to cover them")
	} else {
		ev.Msg("Rollup dim-rich cube SKIPPED: fewer than 2 low-card dims (medium-cardinality dims are excluded by rollup.max_dim_card); multi-dimension queries on this source will fall through to source — raise rollup.max_dim_card to include them")
	}
}

// cubeBuild is the per-cube build state for one tick.
type cubeBuild struct {
	spec       CubeSpec
	man        *Manifest
	built      map[string]bool // already-materialized days (incl. days inside monthly files)
	compacted  map[string]bool // days folded into a compacted month — never re-materialize as a loose daily (would overlap the month entry → double-count)
	monthBuild map[string]bool // YYYY-MM months to write as ONE file (clean + fully sealed)
	missing    map[string]bool // in-window days whose cube file vanished from storage (markMissingCubeFiles)
	changed    bool
}

// buildSource materializes every cube for a source up to the seal boundary.
// Build-cost optimizations preserve the proven aggregation (identical SQL, so
// results match source) and stay memory-bounded:
//   - #3: a *fully-sealed, not-yet-built* month is written as ONE monthly file in a
//     single streaming+spilling COPY, skipping the day-by-day + compaction churn.
//   - #1: the remaining recent days are built day-outer, scanning each day's source
//     ONCE into a temp table shared by every exact cube (the Manager's DuckDB is a
//     single connection, so the temp table is visible to all the COPYs).
//   - #2: a cube whose manifest read fails transiently is skipped, never rebuilt
//     from scratch (which would destroy good cube data).
//
// Sketch cubes keep the isolated per-day subprocess path. Manifests persist after
// each unit so a crash resumes cleanly.
func (m *Manager) buildSource(ctx context.Context, source string, days []time.Time) error {
	if len(days) == 0 {
		return nil
	}
	specs, err := m.planSpecs(source)
	if err != nil {
		return err
	}
	sealedUntil := m.now().UTC().Add(-m.cfg.Grace)
	rebuildFloor := sealedUntil.AddDate(0, 0, -m.cfg.RebuildDays)

	// Sealed days only, newest first — recent ranges (the common dashboard view)
	// get covered first; older history backfills over subsequent ticks.
	var sealed []time.Time
	for _, day := range days {
		if !day.AddDate(0, 0, 1).After(sealedUntil) {
			sealed = append(sealed, day)
		}
	}
	sort.Slice(sealed, func(i, j int) bool { return sealed[i].After(sealed[j]) })

	// Every cube loaded below is HELD for the rest of the pass, so a fresh step
	// that fires mid-pass builds through this pass's manifests instead of a copy
	// the pass would later overwrite (fresh.go).
	m.held = map[string]*cubeBuild{}
	m.daysRebuilt = map[string]bool{}
	m.heldSource, m.heldSpecs = source, specs
	defer func() { m.held, m.heldSource, m.heldSpecs = nil, "", nil }()

	// Load manifests (skip transient read failures — #2), compact, classify.
	var exact, sketch []*cubeBuild
	for _, spec := range specs {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		m.maybeFresh(ctx) // between cubes: compaction below can be slow
		man, ok := m.loadManifest(ctx, spec)
		if !ok {
			m.log.Warn().Str("cube", CubeID(spec)).Msg("Rollup manifest unreadable (transient); skipping this tick — NOT rebuilding from scratch")
			continue
		}
		// Delete files superseded by an EARLIER pass first (deferred-deletion grace),
		// before this pass replaces any more — so every parked file outlives at least
		// one full tick after losing its manifest entry. Run per-cube on each pass.
		m.sweepSuperseded(ctx, spec, man, time.Now())
		m.compactCube(ctx, spec, man, rebuildFloor)
		cb := m.newCubeBuild(spec, man, sealed, rebuildFloor)
		m.held[cubeKeyOf(spec)] = cb
		if specHasSketch(spec) {
			sketch = append(sketch, cb)
		} else {
			exact = append(exact, cb)
		}
	}

	for _, cb := range exact {
		m.markMissingCubeFiles(ctx, cb, rebuildFloor)
	}
	for _, cb := range sketch {
		m.markMissingCubeFiles(ctx, cb, rebuildFloor)
	}

	start := time.Now()
	m.buildExactMonths(ctx, source, exact, sealed)                             // #3
	st := m.buildExactDays(ctx, source, exact, sealed, rebuildFloor, needPass) // #1
	for _, cb := range sketch {
		st.add(m.buildSketchDays(ctx, source, cb, sealed, rebuildFloor, needPass))
	}
	m.log.Info().Str("source", source).Int("cubes", len(exact)+len(sketch)).
		Int("cube_days_built", st.built).Int("cube_days_unchanged", st.unchanged).Int("cube_days_deferred", st.deferred).
		Dur("took", time.Since(start)).Msg("Rollup source pass done")
	return nil
}

// dayStats counts a day-build call's outcome: cube-days persisted, cube-days
// skipped because their source fingerprint had not changed, and cube-days that
// changed but wait for their rebuild limit (rebuild_limit.go).
type dayStats struct{ built, unchanged, deferred int }

func (s *dayStats) add(o dayStats) {
	s.built += o.built
	s.unchanged += o.unchanged
	s.deferred += o.deferred
}

// count tallies a skip reason; it reports whether the cube-day is built now.
func (s *dayStats) count(r skipReason) bool {
	switch r {
	case skipUnchanged:
		s.unchanged++
	case skipDeferred:
		s.deferred++
	}
	return r == buildNow
}

// persist upserts a cube build result into the manifest, writes it back, and
// republishes the router — so a cube becomes queryable as soon as any of its data
// lands, mid-backfill, rather than only when the whole (long) tick finishes.
//
// A ZERO-ROW result is still knowledge: it persists as a coverage-only '-empty'
// marker (no URI, no bucket span — the same shape purgeMissingDailies writes),
// so a legitimately-empty period is recorded as built — never rescanned every
// tick, never mistaken for an interior coverage gap — while DaysInRange can
// never select it (empty bucket bounds overlap nothing).
//
// It returns the manifest write error. On failure the entry stays in the in-memory
// manifest (a later successful write of the same cube carries it) but is NOT
// recorded as built this tick, so the pass still builds it.
func (m *Manager) persist(ctx context.Context, cb *cubeBuild, e DayEntry) error {
	date := e.Date
	if e.Rows == 0 {
		// The day is now empty: its previous data entry (if any) must go, or
		// DaysInRange keeps serving the stale file next to the marker.
		cb.man.supersedeRemove(e.Date, time.Now())
		covers := e.Covers
		if len(covers) == 0 {
			covers = []string{e.Date}
		}
		e = DayEntry{Date: e.Date + "-empty", SchemaHash: e.SchemaHash, Covers: covers, SourceSig: e.SourceSig}
	} else {
		cb.man.Remove(e.Date + "-empty") // a real (re)build supersedes an earlier empty marker
	}
	// supersedeUpsert (not Upsert): the new file carries a fresh nonce, so a rebuild
	// of an existing day/month replaces its entry with a DIFFERENT URI. The old URI
	// must not be deleted now — in-flight queries and route-only pods may still hold
	// it — so it is parked for deferred deletion (sweepSuperseded) on a later pass.
	cb.man.supersedeUpsert(e, time.Now())
	cb.changed = true
	err := m.writeManifest(ctx, cb.spec, cb.man)
	if err != nil {
		m.log.Warn().Str("cube", CubeID(cb.spec)).Err(err).Msg("Rollup manifest write failed")
	} else {
		m.markBuilt(cb.spec, date)
	}
	m.updateRouter(cb.man)
	m.maybeBumpGeneration(ctx, false)
	return err
}

// buildExactMonths writes clean fully-sealed months as one monthly file per cube
// (#3), bounded by CompactMaxPerTick months/cube/tick.
//
// The month's source schema is probed ONCE per distinct month per tick (a
// footer-only DESCRIBE shared across every cube of the source). FAILURES are
// bounded the same way: a failed probe is cached for the remainder of the tick
// (no other cube re-probes the same month) and consumes per-tick budget, so an
// S3 outage costs at most CompactMaxPerTick probe attempts per source per tick
// instead of cubes x months requests. A failed month BUILD likewise marks the
// month failed for the tick — the cause is almost always source-side, so letting
// every other cube re-fail it would only amplify load.
func (m *Manager) buildExactMonths(ctx context.Context, source string, cubes []*cubeBuild, sealed []time.Time) {
	monthCols := map[string]map[string]string{} // probed source columns; nil value = probe failed this tick
	monthSrc := map[string]monthSource{}        // listed once per month, shared by every cube
	probed := map[string]bool{}                 // months already probed this tick (success or failure)
	buildFailed := map[string]bool{}            // months whose build failed this tick — skip for remaining cubes
	for _, cb := range cubes {
		months := sortedKeysDesc(cb.monthBuild)
		n := 0
		for _, ym := range months {
			if n >= m.cfg.CompactMaxPerTick {
				break
			}
			select {
			case <-ctx.Done():
				return
			default:
			}
			m.maybeFresh(ctx) // a month backfill must not hold back a newly sealed day
			if buildFailed[ym] {
				n++ // failing months still consume budget — no free retries within the tick
				continue
			}
			if !probed[ym] {
				probed[ym] = true
				if m.monthProbeHook != nil {
					m.monthProbeHook(source, ym)
				}
				c, err := describeColumnSet(m.db, readParquetFrom(m.sourceMonthGlob(source, ym)))
				if err != nil {
					m.log.Warn().Str("source", source).Str("month", ym).Err(err).Msg("Rollup month schema probe failed; retries next tick")
					monthCols[ym] = nil // cache the failure for the tick — no per-cube re-probe
				} else {
					monthCols[ym] = c
				}
			}
			cols := monthCols[ym]
			if cols == nil {
				n++ // probe failed this tick — consume budget and move on
				continue
			}
			src, listed := monthSrc[ym]
			if !listed {
				src = m.monthSourceOf(ctx, source, ym, sealed)
				monthSrc[ym] = src
			}
			if src.failed {
				// Month files are never re-checked: one built from an unverified
				// listing could hold compacted rows twice for good. Retry next tick.
				buildFailed[ym] = true
				n++
				continue
			}
			entry, err := m.buildMonth(cb.spec, ym, src, cols)
			if err != nil {
				m.log.Warn().Str("cube", CubeID(cb.spec)).Str("month", ym).Err(err).Msg("Rollup month build failed; retries next tick")
				buildFailed[ym] = true
				n++
				continue
			}
			m.persist(ctx, cb, entry)
			m.log.Info().Str("cube", CubeID(cb.spec)).Str("month", ym).Int64("rows", entry.Rows).Int("days", len(entry.Covers)).Msg("Rollup built sealed month in one COPY (opt #3)")
			for _, d := range entry.Covers { // so the day phase skips these
				cb.built[d] = true
			}
			delete(cb.monthBuild, ym)
			n++
		}
	}
}

// buildMonth materializes a whole month of a cube into one monthly file. cols is
// the month's physical source columns (probed once per month by the caller).
//
// Source schemas drift across months (sparse event properties come and go), so a
// cube column from the recent-sample profile may be absent from an older month.
// The build layer renders any such column as a TYPED NULL (see buildSelectFrom):
// a missing dimension groups as NULL — matching a raw union_by_name source scan —
// and a missing metric stores NULL aggregates. The month therefore BUILDS and
// persists normally: full store schema, normal Covers, no skips, no special
// resolution paths, no per-tick retry storms.
func (m *Manager) buildMonth(spec CubeSpec, ym string, src monthSource, cols map[string]string) (DayEntry, error) {
	first, err := time.Parse("2006-01", ym)
	if err != nil {
		return DayEntry{}, err
	}
	if len(src.covers) == 0 {
		return DayEntry{}, fmt.Errorf("month %s: no sealed days to build", ym)
	}
	if src.expr == "" {
		// Every covered day listed empty: a zero-row entry, which persist turns
		// into an empty marker covering the days (so they are not retried).
		return DayEntry{Date: ym, SchemaHash: spec.SchemaHash(), Covers: src.covers}, nil
	}
	lo := fmtTS(first.UTC())
	hi := fmtTS(first.AddDate(0, 1, 0).UTC())
	dest := m.cubeFileURI(spec, fmt.Sprintf("m_%s_%d", ym, fileNonce()))
	entry, err := BuildRangeCols(m.db, m.withLayout(spec), src.expr, m.cfg.TimeCol, ym, lo, hi, dest, cols)
	if err != nil {
		return DayEntry{}, err
	}
	entry.Date = ym
	entry.Covers = src.covers
	return entry, nil
}

// monthSource is what a month build reads and the days it claims (Covers).
type monthSource struct {
	failed bool     // a day of the month could not be listed: do not build it now
	covers []string // sealed days of the month, sorted
	expr   string   // read_parquet source over exactly those days; "" when all are empty
}

// monthSourceOf lists every sealed day of month ym once (shared by all cubes of
// the pass). The month reads exactly the days it claims: a whole-month glob would
// also pick up a day partition that appeared after this tick's scan — its rows
// would sit in the month file without the day being covered, and the next tick's
// loose daily for that day would double-count it. A day that lists empty is
// covered but read from nothing (a glob over it would fail "No files found").
func (m *Manager) monthSourceOf(ctx context.Context, source, ym string, sealed []time.Time) monthSource {
	var src monthSource
	var parts []string
	for _, d := range sealed {
		if d.Format("2006-01") != ym {
			continue
		}
		src.covers = append(src.covers, d.Format("2006-01-02"))
		switch ds := m.listDaySource(ctx, source, d); {
		case ds.failed:
			return monthSource{failed: true}
		case ds.empty:
		case ds.ok:
			parts = append(parts, strings.TrimSuffix(strings.TrimPrefix(ds.expr, "["), "]"))
		default:
			parts = append(parts, "'"+esc(m.dayGlobPattern(source, d))+"'")
		}
	}
	sort.Strings(src.covers)
	if len(parts) > 0 {
		src.expr = "[" + strings.Join(parts, ", ") + "]"
	}
	return src
}

// buildExactDays builds the remaining recent days day-outer: each day's source is
// scanned ONCE into a temp table shared by every exact cube that needs it (#1).
// mode selects the candidate days (see dayNeeds); at build time each candidate
// is listed and fingerprinted, and a cube skips it when skipDay says so — so in
// the regular pass a built day is rebuilt only if its source changed
// (fingerprint.go). MaxDaysPerTick caps the days actually built, not candidates.
func (m *Manager) buildExactDays(ctx context.Context, source string, cubes []*cubeBuild, sealed []time.Time, rebuildFloor time.Time, mode needMode) (st dayStats) {
	if len(cubes) == 0 {
		return st
	}
	builtDays := 0
	for _, day := range sealed {
		if builtDays >= m.cfg.MaxDaysPerTick {
			break
		}
		select {
		case <-ctx.Done():
			return st
		default:
		}
		var candidates []*cubeBuild
		for _, cb := range cubes {
			if m.dayNeeds(cb, day, rebuildFloor, mode) {
				candidates = append(candidates, cb)
			}
		}
		if len(candidates) == 0 {
			continue
		}
		date := day.Format("2006-01-02")
		// List + fingerprint the day, then read EXACTLY that file list, so the
		// recorded fingerprint always describes what the cube holds.
		ds := m.listDaySource(ctx, source, day)
		// Decide per DAY: if any cube is due, every changed cube of the day is
		// rebuilt with it (one scan, one point in time) — otherwise the cubes'
		// rebuild limits drift apart and each pass re-reads the day for a few.
		reasons := make([]skipReason, len(candidates))
		due := false
		for i, cb := range candidates {
			reasons[i] = m.skipDay(cb, date, ds, mode)
			due = due || reasons[i] == buildNow
		}
		var needers []*cubeBuild
		for i, cb := range candidates {
			r := reasons[i]
			if r == skipDeferred && due {
				r = buildNow
			}
			if st.count(r) {
				needers = append(needers, cb)
			}
		}
		if len(needers) == 0 {
			continue
		}
		builtDays++
		if m.daysRebuilt != nil { // only a full pass tracks this (the fresh step runs outside one too)
			m.daysRebuilt[source+"@"+date] = true
		}
		if ds.empty {
			for _, cb := range needers {
				if m.persistEmpty(ctx, cb, date, ds.sig) == nil {
					st.built++
				}
			}
			m.maybeFresh(ctx)
			continue
		}
		lo := fmtTS(day.UTC())
		hi := fmtTS(day.UTC().Add(24 * time.Hour))
		tbl, temp := m.dayTable()
		kind := "TABLE"
		if temp {
			kind = "TEMP TABLE"
		}
		create := fmt.Sprintf("CREATE OR REPLACE %s %s AS SELECT %s FROM %s",
			kind, tbl, m.dayProjection(needers, ds.expr), readParquetFrom(ds.expr))
		if _, err := m.db.Exec(create); err != nil {
			m.log.Warn().Str("source", source).Str("day", date).Err(err).Msg("Rollup day source scan failed; retries next tick")
			m.dropDayTable() // frees what a failed load wrote to the day database
			continue
		}
		// Source schemas drift across days (sparse event properties come and go),
		// so a cube column from the recent-sample profile may be absent from an
		// older day. BuildFromTable probes the temp table's physical columns (a
		// local metadata query) and renders any absent spec column as a typed
		// NULL — every cube-day builds and persists; drift never skips a cube.
		for _, cb := range needers {
			entry, berr := BuildFromTable(m.db, m.withLayout(cb.spec), tbl, m.cfg.TimeCol, date, lo, hi, m.cubeDayURI(cb.spec, date))
			if berr != nil {
				m.log.Warn().Str("cube", CubeID(cb.spec)).Str("day", date).Err(berr).Msg("Rollup day build failed")
				continue
			}
			entry.SourceSig = ds.sig
			if m.persist(ctx, cb, entry) == nil {
				cb.built[date] = true
				delete(cb.missing, date)
				st.built++
			}
		}
		m.dropDayTable()
		m.maybeFresh(ctx) // between days, with the temp table gone
	}
	return st
}

// dayDBAlias is the catalog dayDBPath is attached as.
const dayDBAlias = "rollup_day"

// dayTable returns the table buildExactDays holds a day's source in, and
// whether it is a TEMP table. A posthog.events day is ~35M rows x ~170 columns.
// A TEMP table stores it uncompressed (a fixed slot per row per column, even
// NULL), so at memory_limit=12GB it spilled 23-35GB to temp_directory and cube
// builds paging it back rewrote more: one day's build wrote 68GB. In a database
// file large inserts become compressed row groups: the same day wrote 4GB for
// ~10% more CPU. The file is attached on first use; a TEMP table is the
// fallback when it cannot be.
func (m *Manager) dayTable() (string, bool) {
	if m.dayDBPath != "" && !m.dayDBAttached {
		// Anything at the path is a previous process's leftover: start empty.
		os.Remove(m.dayDBPath)
		os.Remove(m.dayDBPath + ".wal")
		if _, err := m.db.Exec(fmt.Sprintf("ATTACH '%s' AS %s", esc(m.dayDBPath), dayDBAlias)); err != nil {
			m.log.Warn().Err(err).Str("path", m.dayDBPath).Msg("Rollup day database unavailable; holding days in a TEMP table")
			m.dayDBPath = ""
		} else {
			m.dayDBAttached = true
		}
	}
	if m.dayDBAttached {
		return dayDBAlias + "._rollup_day", false
	}
	return "_rollup_day", true
}

// dropDayTable drops the day table. In the day database a CHECKPOINT then frees
// its blocks for the next day, so the file stays about one day's size.
func (m *Manager) dropDayTable() {
	tbl, temp := m.dayTable()
	m.db.Exec("DROP TABLE IF EXISTS " + tbl)
	if !temp {
		m.db.Exec("CHECKPOINT " + dayDBAlias)
	}
}

// dayProjection is the select list for a day's _rollup_day table: only the
// source columns cubes read, not SELECT *. posthog.events carries ~250 columns
// and ~65% of a day's bytes (uuid, session_id, distinct_id, ...) sit in columns
// no exact cube reads. Names come from the day's own schema, so a cube column
// the day lacks stays absent and BuildFromTable's probe still renders it as a
// typed NULL. "*" when the schema cannot be read.
func (m *Manager) dayProjection(cubes []*cubeBuild, sourceExpr string) string {
	need := map[string]bool{}
	for _, cb := range cubes {
		cb.spec.sourceCols(m.cfg.TimeCol, need)
	}
	cols, err := describeColumns(m.db, readParquetFrom(sourceExpr))
	if err != nil {
		return "*"
	}
	var sel []string
	for _, c := range cols {
		if need[strings.ToLower(c.name)] {
			sel = append(sel, quoteIdent(c.name))
		}
	}
	if len(sel) == 0 {
		return "*"
	}
	return strings.Join(sel, ", ")
}

// persistEmpty records date as empty for cb (its source listed cleanly with no
// Parquet files): persist's zero-row path drops any old data entry, so the cube
// stops serving rows that no longer exist.
func (m *Manager) persistEmpty(ctx context.Context, cb *cubeBuild, date, sig string) error {
	err := m.persist(ctx, cb, DayEntry{Date: date, SchemaHash: cb.spec.SchemaHash(), SourceSig: sig})
	if err == nil {
		cb.built[date] = true
		delete(cb.missing, date)
	}
	return err
}

// buildSketchDays is the isolated per-day subprocess build for cubes carrying
// HLL/KLL sketches (only the coarse cube), where a datasketches native crash must
// not take down arc. Days run in batches of sketchBatchDays; each batch's days
// are listed and fingerprinted right before the batch starts (a listing taken
// hours earlier could name files compaction has since deleted), with a
// fresh-step check between batches.
func (m *Manager) buildSketchDays(ctx context.Context, source string, cb *cubeBuild, sealed []time.Time, rebuildFloor time.Time, mode needMode) (st dayStats) {
	var candidates []time.Time
	for _, day := range sealed {
		if m.dayNeeds(cb, day, rebuildFloor, mode) {
			candidates = append(candidates, day)
		}
	}
	srcs := map[string]daySource{}
	onDay := func(e DayEntry) {
		e.SourceSig = srcs[e.Date].sig
		if m.persist(ctx, cb, e) == nil {
			cb.built[e.Date] = true
			delete(cb.missing, e.Date)
			st.built++
		}
	}
	builtDays := 0
	for len(candidates) > 0 && builtDays < m.cfg.MaxDaysPerTick {
		if ctx.Err() != nil {
			return st
		}
		var works []DayWork
		for len(candidates) > 0 && len(works) < sketchBatchDays && builtDays < m.cfg.MaxDaysPerTick {
			day := candidates[0]
			candidates = candidates[1:]
			date := day.Format("2006-01-02")
			ds := m.listDaySource(ctx, source, day) // the subprocess reads exactly this list
			r := m.skipDay(cb, date, ds, mode)
			if r == skipDeferred && !ds.failed && m.daysRebuilt[source+"@"+date] {
				r = buildNow // the exact cubes of this day were just rebuilt: keep them in step
			}
			if !st.count(r) {
				continue
			}
			builtDays++
			if ds.empty {
				if m.persistEmpty(ctx, cb, date, ds.sig) == nil {
					st.built++
				}
				continue
			}
			srcs[date] = ds
			works = append(works, DayWork{Date: date, Glob: ds.expr, Dest: m.cubeDayURI(cb.spec, date)})
		}
		if len(works) > 0 {
			if err := m.spawnBuildBatch(ctx, cb.spec, works, onDay); err != nil {
				m.log.Warn().Str("cube", CubeID(cb.spec)).Err(err).Msg("Rollup sketch batch ended early (partial kept; retries next tick)")
				return st
			}
		}
		m.maybeFresh(ctx)
	}
	return st
}

// sketchBatchDays is how many days one sketch-build subprocess handles.
const sketchBatchDays = 7

// cleanFullySealedMonths returns the YYYY-MM months whose whole span is older than
// the rebuild floor AND that have no day already built — safe to write as one file.
func cleanFullySealedMonths(built map[string]bool, sealed []time.Time, rebuildFloor time.Time) map[string]bool {
	byMonth := map[string][]time.Time{}
	for _, d := range sealed {
		ym := d.Format("2006-01")
		byMonth[ym] = append(byMonth[ym], d)
	}
	out := map[string]bool{}
	for ym, dd := range byMonth {
		first, err := time.Parse("2006-01", ym)
		if err != nil || first.AddDate(0, 1, 0).After(rebuildFloor) {
			continue // not fully sealed
		}
		clean := true
		for _, d := range dd {
			if built[d.Format("2006-01-02")] {
				clean = false
				break
			}
		}
		if clean {
			out[ym] = true
		}
	}
	return out
}

// rootURI is the URI root under which source partitions and cube files live:
// "s3://<bucket>" in production, or the local uriRoot override in tests.
func (m *Manager) rootURI() string {
	if m.uriRoot != "" {
		return m.uriRoot
	}
	return "s3://" + m.s3.Bucket
}

// sourceMonthGlob returns the read_parquet list arg for a whole month's source.
func (m *Manager) sourceMonthGlob(source, ym string) string {
	db2, meas := splitSource(source)
	return fmt.Sprintf("['%s/%s/%s/%s/%s/**/*.parquet']", m.rootURI(), db2, meas, ym[:4], ym[5:7])
}

// sortedKeysDesc returns map keys sorted descending (newest month first).
func sortedKeysDesc(set map[string]bool) []string {
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Sort(sort.Reverse(sort.StringSlice(out)))
	return out
}

// compactCube merges a cube's sealed daily files into one file per month. It
// groups the manifest's loose daily entries (date strictly before the rebuild
// floor, so they will never be rebuilt) by calendar month and compacts any month
// that has reached CompactMinDays, newest months first, up to CompactMaxPerTick.
func (m *Manager) compactCube(ctx context.Context, spec CubeSpec, man *Manifest, rebuildFloor time.Time) {
	if m.cfg.CompactMinDays <= 0 {
		return
	}
	loose := map[string][]DayEntry{} // YYYY-MM -> sealed single-day entries
	monthlyURI := map[string]DayEntry{}
	for _, d := range man.Days {
		if len(d.Covers) > 0 {
			monthlyURI[d.Date] = d // existing compacted month (Date == "YYYY-MM")
			continue
		}
		day, err := time.Parse("2006-01-02", d.Date)
		if err != nil || !day.Before(rebuildFloor) {
			continue // not a daily file, or still in the rebuild window
		}
		ym := d.Date[:7]
		loose[ym] = append(loose[ym], d)
	}
	months := make([]string, 0, len(loose))
	for ym, ds := range loose {
		if len(ds) >= m.cfg.CompactMinDays {
			months = append(months, ym)
		}
	}
	sort.Sort(sort.Reverse(sort.StringSlice(months))) // newest first
	for i, ym := range months {
		if i >= m.cfg.CompactMaxPerTick {
			break
		}
		select {
		case <-ctx.Done():
			return
		default:
		}
		old, hasOld := monthlyURI[ym]
		if err := m.compactMonth(ctx, spec, man, ym, loose[ym], old, hasOld); err != nil {
			m.log.Warn().Str("cube", CubeID(spec)).Str("month", ym).Err(err).Msg("Rollup compaction failed; retries next tick")
		}
	}
}

// compactMonth merges a month's loose daily files (and any existing monthly file)
// into a single new monthly Parquet, rewrites the manifest, then PARKS the
// superseded files for deferred deletion. Order matters for crash-safety: write the
// new file, then the manifest (the read path's source of truth), then record the
// supersession — a crash anywhere leaves the read path correct, at worst an orphan
// object. The merged-away files are deleted only on a later pass (sweepSuperseded),
// so a query/route-only pod already reading them keeps its file for a full tick.
func (m *Manager) compactMonth(ctx context.Context, spec CubeSpec, man *Manifest, ym string, dailies []DayEntry, old DayEntry, hasOld bool) error {
	// Pre-filter to daily files that still physically exist. A daily file can be
	// deleted out from under the manifest (a DELETE rewrite, a retention sweep, a
	// never-completed write), leaving a stale pointer. Without this guard the
	// month's COPY 404s on the first missing file and the whole compaction fails
	// EVERY tick, never converging. We compact the files that exist and still purge
	// the missing entries from the manifest below (drop[]), so the stale pointers
	// self-heal instead of poisoning compaction forever. This mirrors the read
	// path's stale-pointer fallback.
	present, missing := m.partitionExistingDailies(ctx, dailies)
	// CORRECTNESS: a missing interior daily must NOT be silently dropped — that
	// publishes a gapped compacted month (surrounding days present, the missing day
	// absent) and the read path would re-aggregate it as if those rows never existed,
	// a silent undercount. Instead REBUILD each missing daily from source FIRST. If
	// source still has the day's rows we materialize a fresh daily file (it joins
	// `present`); if source is genuinely empty the day legitimately has no data and is
	// recorded as known-built (emptyDates) so the merged month's Covers marks it
	// processed — never a gap. Only when source is also unreadable do we leave it as a
	// true stale pointer to purge. This makes the manifest go old-state -> complete,
	// never gapped (approach B); the read-path interior-gap net (approach A) is the
	// belt-and-suspenders catch.
	var emptyDates []string
	if len(missing) > 0 {
		recovered, stillEmpty, unresolved := m.rebuildMissingDailies(ctx, spec, ym, missing)
		present = append(present, recovered...)
		emptyDates = stillEmpty
		missing = unresolved
		if len(recovered) > 0 || len(stillEmpty) > 0 {
			m.log.Info().Str("cube", CubeID(spec)).Str("month", ym).
				Int("rebuilt", len(recovered)).Int("empty", len(stillEmpty)).
				Msg("Rollup compaction: rebuilt missing daily cube files from source before compacting (gap-free)")
		}
	}
	if len(missing) > 0 {
		dates := make([]string, len(missing))
		for i, d := range missing {
			dates[i] = d.Date
		}
		m.log.Warn().Str("cube", CubeID(spec)).Str("month", ym).Int("skipped", len(missing)).
			Strs("missing_dates", dates).Msg("Rollup compaction: daily cube files missing from storage and unrebuildable — purging stale manifest entries")
	}
	// Stat-guard the existing monthly file too. If it has gone missing, appending its
	// URI to the COPY would 404 every tick and the month would never compact — the
	// exact never-converging loop this guard exists to close. Drop the stale monthly
	// pointer; the present (and just-rebuilt) dailies still carry the month's data, so
	// we compact from them. (A monthly file holds already-aggregated days that have no
	// loose daily anymore; if it is gone AND there are no dailies, there is nothing to
	// rebuild from — handled by the empty-sources guard below.)
	if hasOld {
		if size, err := m.stg.StatFile(ctx, m.keyFromURI(old.URI)); err == nil && size < 0 {
			m.log.Warn().Str("cube", CubeID(spec)).Str("month", ym).Str("uri", old.URI).
				Msg("Rollup compaction: existing monthly cube file missing from storage — dropping stale pointer and compacting from dailies")
			hasOld = false
		}
	}
	if len(present) == 0 && !hasOld {
		// Nothing real to compact. Purge the stale daily pointers so this month stops
		// being retried; fold any genuinely-empty rebuilt days into the manifest as a
		// zero-row covered entry so the read path knows they were processed (not gaps).
		return m.purgeMissingDailies(ctx, spec, man, missing, emptyDates, ym)
	}

	srcs := make([]string, 0, len(present)+1)
	for _, d := range present {
		srcs = append(srcs, d.URI)
	}
	if hasOld {
		srcs = append(srcs, old.URI)
	}
	// Unique name so we never read and overwrite the same object in one COPY.
	newName := fmt.Sprintf("m_%s_%d", ym, fileNonce())
	newURI := m.cubeFileURI(spec, newName)
	// KEY-CORRECT dedup, NOT a plain concat. The old `SELECT *` concat relied on the
	// read path's GROUP BY to merge duplicate buckets — but for additive store columns
	// (count/sum/cond-sum) the read path SUMS duplicate (bucket,dims) rows, so any day
	// present in BOTH the loose dailies and the old month was DOUBLE-COUNTED (the
	// May-2026 incident). Keep exactly one row per (bucket,dims), preferring the fresh
	// loose daily over the old month on a collision (last-write-wins) — the same
	// QUALIFY ROW_NUMBER dedup the battle-tested compactor uses (internal/compaction/
	// dedup.go). Sketch-safe: whole rows are copied verbatim, never merged, so theta/
	// KLL BLOBs need no datasketches extension. In steady state there is no overlap
	// (compactedDays stops folded days being re-materialized), so this is a no-op
	// safety net; under any residual overlap it collapses instead of doubling.
	var branches []string
	if len(present) > 0 {
		dq := make([]string, len(present))
		for i, d := range present {
			dq[i] = "'" + d.URI + "'"
		}
		branches = append(branches, fmt.Sprintf("SELECT *, 1 AS _src FROM %s",
			readParquetFrom("["+strings.Join(dq, ", ")+"]")))
	}
	if hasOld {
		branches = append(branches, fmt.Sprintf("SELECT *, 0 AS _src FROM %s",
			readParquetFrom("['"+old.URI+"']")))
	}
	copySQL := mergeCopySQL(m.withLayout(spec), branches, newURI)
	if _, err := m.db.Exec(copySQL); err != nil {
		return fmt.Errorf("copy: %w", err)
	}

	// Build the merged entry: span and rows from the files that actually exist
	// (missing dailies contribute nothing — their data is gone); Covers = every
	// daily date now represented by this one file.
	schemaHash := old.SchemaHash
	if len(present) > 0 {
		schemaHash = present[0].SchemaHash
	}
	merged := DayEntry{Date: ym, URI: newURI, SchemaHash: schemaHash}
	covered := map[string]bool{}
	add := func(e DayEntry) {
		merged.Rows += e.Rows
		if merged.BucketLo == "" || e.BucketLo < merged.BucketLo {
			merged.BucketLo = e.BucketLo
		}
		if e.BucketHi > merged.BucketHi {
			merged.BucketHi = e.BucketHi
		}
	}
	for _, d := range present {
		add(d)
		covered[d.Date] = true
	}
	if hasOld {
		add(old)
		for _, c := range old.Covers {
			covered[c] = true
		}
	}
	// Genuinely-empty rebuilt days contribute no rows but ARE marked covered, so the
	// read-path interior-gap net treats them as known-built (a legitimately-empty day,
	// not a hole) rather than falling every spanning query to source.
	for _, d := range emptyDates {
		covered[d] = true
	}
	for c := range covered {
		merged.Covers = append(merged.Covers, c)
	}
	sort.Strings(merged.Covers)

	// Swap the daily (and old monthly) entries for the single merged entry. Both the
	// present and the missing dailies are dropped from the manifest: present ones are
	// folded into the merged file; missing ones are stale pointers we purge so they
	// stop being retried. Only present files are scheduled for deletion (the missing
	// ones are already gone).
	supersededURIs := make([]string, 0, len(srcs))
	drop := map[string]bool{}
	for _, d := range present {
		drop[d.Date] = true
		supersededURIs = append(supersededURIs, d.URI)
	}
	for _, d := range missing {
		drop[d.Date] = true
	}
	for _, d := range emptyDates {
		drop[d] = true // folded into the merged month's Covers as known-empty
	}
	if hasOld {
		drop[old.Date] = true
		supersededURIs = append(supersededURIs, old.URI)
	}
	kept := man.Days[:0]
	for _, d := range man.Days {
		if !drop[d.Date] {
			kept = append(kept, d)
		}
	}
	man.Days = kept
	man.Upsert(merged)
	// Park the merged-away files for DEFERRED deletion instead of deleting now: a
	// query (≤300s) or a route-only pod (5m manifest cache) selected before this
	// manifest write may still be reading them. They are swept on a later pass
	// (sweepSuperseded), one full tick after losing their manifest entry — the same
	// grace the day-build rebuild path uses, closing the ETag-change race for the
	// compaction swap too.
	now := time.Now()
	for _, u := range supersededURIs {
		man.Superseded = append(man.Superseded, SupersededFile{URI: u, At: now.UnixNano(), pending: true})
	}
	if err := m.writeManifest(ctx, spec, man); err != nil {
		return fmt.Errorf("manifest: %w", err) // new file orphaned; read path still on old files
	}
	m.updateRouter(man)
	m.log.Info().Str("cube", CubeID(spec)).Str("month", ym).Int("merged_files", len(srcs)).Int64("rows", merged.Rows).Msg("Rollup compacted month")
	return nil
}

// partitionExistingDailies splits daily entries into those whose backing object
// still exists and those that have gone missing (a stale manifest pointer). It
// stat's each file via the storage backend (one HEAD per file, no data read). A
// stat error other than "absent" is treated as PRESENT — a transient backend
// blip must never cause us to drop a good file (only a definitive -1 size means
// gone), so we never lose real cube data to a flaky check.
func (m *Manager) partitionExistingDailies(ctx context.Context, dailies []DayEntry) (present, missing []DayEntry) {
	for _, d := range dailies {
		size, err := m.stg.StatFile(ctx, m.keyFromURI(d.URI))
		if err == nil && size < 0 {
			missing = append(missing, d) // definitively absent
			continue
		}
		present = append(present, d) // exists, or stat errored transiently — keep it
	}
	return present, missing
}

// rebuildMissingDailies re-materializes each missing daily cube file directly from
// source so a purged/expired/never-landed file does not become a permanent hole in
// the compacted month. For each missing date it runs the same day build the forward
// loop uses (identical aggregation, so the file is bit-identical to the original):
//   - recovered: source still has the day's rows; a fresh daily file was written and
//     its entry is returned to be folded into the compaction (so the month is gap-free).
//   - empty: source returned zero rows — the day legitimately has no data; no file is
//     written but the date is reported so the caller can mark it known-built (covered),
//     keeping it out of the read-path gap net.
//   - unresolved: the day's source could not be read at all (transient) — left as a
//     stale pointer for the caller to handle (purge / retry), never silently compacted.
//
// This is build-side approach B: never publish a gapped manifest.
func (m *Manager) rebuildMissingDailies(ctx context.Context, spec CubeSpec, ym string, missing []DayEntry) (recovered []DayEntry, empty []string, unresolved []DayEntry) {
	for _, d := range missing {
		select {
		case <-ctx.Done():
			unresolved = append(unresolved, d)
			continue
		default:
		}
		day, err := time.Parse("2006-01-02", d.Date)
		if err != nil {
			unresolved = append(unresolved, d) // not a daily date — cannot rebuild
			continue
		}
		ds := m.listDaySource(ctx, spec.Source, day)
		if ds.failed || ds.empty {
			unresolved = append(unresolved, d) // not listed, or its source files are gone
			continue
		}
		dest := m.cubeFileURI(spec, fmt.Sprintf("%s_%d", d.Date, fileNonce()))
		entry, berr := BuildDay(m.db, m.withLayout(spec), ds.expr, m.cfg.TimeCol, d.Date, dest)
		if berr != nil {
			m.log.Warn().Str("cube", CubeID(spec)).Str("day", d.Date).Err(berr).
				Msg("Rollup compaction: rebuild of missing daily from source failed (transient); leaving for retry")
			unresolved = append(unresolved, d)
			continue
		}
		if entry.Rows == 0 {
			empty = append(empty, d.Date) // source genuinely empty for this day
			continue
		}
		recovered = append(recovered, entry)
	}
	return recovered, empty, unresolved
}

// purgeMissingDailies removes stale daily entries (whose files are gone and could
// not be rebuilt from source) from the manifest. When the month had genuinely-empty
// rebuilt days it also writes a zero-row covered entry recording them as known-built,
// so the read-path interior-gap net does not mistake a legitimately-empty day for a
// purged hole. Used when a month has nothing real left to compact, so it stops being
// retried every tick.
func (m *Manager) purgeMissingDailies(ctx context.Context, spec CubeSpec, man *Manifest, missing []DayEntry, emptyDates []string, ym string) error {
	if len(missing) == 0 && len(emptyDates) == 0 {
		return nil
	}
	drop := map[string]bool{}
	for _, d := range missing {
		drop[d.Date] = true
	}
	for _, d := range emptyDates {
		drop[d] = true
	}
	kept := man.Days[:0]
	for _, d := range man.Days {
		if !drop[d.Date] {
			kept = append(kept, d)
		}
	}
	man.Days = kept
	// Record genuinely-empty days as a known-built, zero-row covered marker so a query
	// spanning them is served from the cube (correct: they contribute nothing) rather
	// than tripping the interior-gap net. The marker has NO file URI and NO bucket span:
	// it is pure coverage metadata, so DaysInRange/ReadExpr skip it (empty bucket bounds
	// never overlap a window) while coveredDays() still registers its Covers dates as
	// known-built. _ = ym (kept for signature symmetry / future per-month markers).
	_ = ym
	if len(emptyDates) > 0 {
		sort.Strings(emptyDates)
		// One marker per empty date keeps Upsert idempotent (keyed by Date) and avoids
		// clobbering an unrelated month marker.
		for _, d := range emptyDates {
			man.Upsert(DayEntry{
				Date:       d + "-empty",
				SchemaHash: spec.SchemaHash(),
				Covers:     []string{d},
			})
		}
	}
	if err := m.writeManifest(ctx, spec, man); err != nil {
		return fmt.Errorf("manifest (purge): %w", err)
	}
	m.updateRouter(man)
	m.log.Info().Str("cube", CubeID(spec)).Int("purged", len(missing)).Int("empty", len(emptyDates)).
		Msg("Rollup compaction: purged stale daily manifest entries (no real files left to compact)")
	return nil
}

// sweepSuperseded deletes cube files parked on the manifest's Superseded list whose
// grace has elapsed — i.e. that were recorded at least one ForwardTick ago, so a
// strictly earlier builder pass. Files parked DURING the current pass (within one
// ForwardTick of now) are kept: an in-flight query (≤300s) or a route-only pod
// (5m manifest cache) may still be reading them. Run at the START of each pass on
// every cube, BEFORE that pass replaces any more files, so each parked file lives
// at least one full tick between losing its manifest entry and being deleted.
//
// Order mirrors compactMonth: persist the cleaned manifest FIRST, then delete — a
// crash between leaves at worst an orphan object, never a manifest pointing at a
// deleted file. A no-op (nothing eligible) writes nothing, so a steady-state cube
// does not churn its manifest object every tick.
func (m *Manager) sweepSuperseded(ctx context.Context, spec CubeSpec, man *Manifest, now time.Time) {
	if len(man.Superseded) == 0 {
		return
	}
	graceNanos := m.cfg.supersedeGrace().Nanoseconds()
	var del []string
	kept := man.Superseded[:0]
	for _, s := range man.Superseded {
		if now.UnixNano()-s.At >= graceNanos {
			del = append(del, s.URI)
			continue
		}
		kept = append(kept, s) // still inside the grace window — keep parked
	}
	if len(del) == 0 {
		return // nothing eligible yet; do not rewrite the manifest needlessly
	}
	man.Superseded = kept
	if err := m.writeManifest(ctx, spec, man); err != nil {
		// Manifest unwritten: leave the files parked (the in-memory drop is lost on
		// the next reload), so we never delete a file the persisted manifest still
		// records as superseded-but-pending. Retry next pass.
		m.log.Warn().Str("cube", CubeID(spec)).Err(err).Msg("Rollup sweep: manifest write failed; deferring deletes")
		return
	}
	m.updateRouter(man)
	keys := make([]string, len(del))
	for i, u := range del {
		keys[i] = m.keyFromURI(u)
	}
	if err := m.stg.DeleteBatch(ctx, keys); err != nil {
		m.log.Warn().Str("cube", CubeID(spec)).Err(err).Msg("Rollup sweep: superseded files not deleted (orphaned)")
	}
	m.log.Info().Str("cube", CubeID(spec)).Int("deleted", len(del)).Msg("Rollup swept superseded cube files (deferred deletion)")
}

// recentSampleGlob points the classifier at the whole table (it row-caps its own
// sample), keeping classification independent of which day is latest.
func (m *Manager) recentSampleGlob(source string) string {
	db2, meas := splitSource(source)
	return readParquetFrom(fmt.Sprintf("'%s/%s/%s/**/*.parquet'", m.rootURI(), db2, meas))
}

func (m *Manager) sourceDayGlob(source string, day time.Time) string {
	return "['" + m.dayGlobPattern(source, day) + "']"
}

// dayGlobPattern is the glob matching every source Parquet file of one day.
func (m *Manager) dayGlobPattern(source string, day time.Time) string {
	db2, meas := splitSource(source)
	return fmt.Sprintf("%s/%s/%s/%s/**/*.parquet", m.rootURI(), db2, meas, day.Format("2006/01/02"))
}

// cubeDayURI returns a UNIQUE-per-build URI for a day cube file:
// "<date>_<unix-nano>.parquet". A fixed "<date>.parquet" name made each rebuild
// (RebuildDays re-rolls the last N days every pass) overwrite the same S3 object
// in place; DuckDB httpfs records the ETag at open and aborts a later range-GET
// when the ETag changed, killing any query overlapping a day being rebuilt with an
// "ETag ... has changed" HTTP 500. The nonce makes every build a new immutable
// object; the old one is retired via the deferred-delete (Superseded) path. Mirrors
// the monthly "m_<ym>_<nonce>" naming.
func (m *Manager) cubeDayURI(spec CubeSpec, date string) string {
	return m.cubeFileURI(spec, fmt.Sprintf("%s_%d", date, fileNonce()))
}

// cubeFileURI is the full s3:// URI of a cube file named <name>.parquet. Every
// cube file is nonce-named so a rebuild never overwrites a live object in place:
// a daily "<date>_<nanos>" file (cubeDayURI) or a compacted "m_<month>_<nanos>" one.
func (m *Manager) cubeFileURI(spec CubeSpec, name string) string {
	return fmt.Sprintf("%s/%s/%s/%s.parquet", m.rootURI(), m.cfg.StoragePrefix, cubeDir(spec), name)
}

// keyFromURI strips the root (s3://<bucket>/ or the local test root) prefix to
// the bucket-relative object key the storage backend's DeleteBatch expects.
func (m *Manager) keyFromURI(uri string) string {
	return strings.TrimPrefix(uri, m.rootURI()+"/")
}

func (m *Manager) manifestKey(spec CubeSpec) string {
	return fmt.Sprintf("%s/%s/manifest.json", m.cfg.StoragePrefix, cubeDir(spec))
}

// loadManifest reads a cube's manifest. ok=false means the read FAILED
// transiently (e.g. an S3 timeout) — the caller must NOT treat that as an empty
// cube and rebuild from scratch (which would destroy good cube data and trigger a
// slow re-backfill). ok=true returns either the stored manifest or, for a
// genuinely-absent / schema-changed cube, a fresh empty one to (re)build into.
func (m *Manager) loadManifest(ctx context.Context, spec CubeSpec) (*Manifest, bool) {
	b, err := m.stg.Read(ctx, m.manifestKey(spec))
	if err != nil {
		if isStorageNotFound(err) {
			return m.freshManifest(spec), true // genuinely new cube — build it
		}
		return nil, false // transient read failure — skip this cube this tick
	}
	if len(b) > 0 {
		if man, perr := ParseManifest(b); perr == nil {
			if man.SchemaHash == spec.SchemaHash() {
				return man, true
			}
			// Schema change (new dims/aggs/types): the existing coverage is
			// discarded ON PURPOSE — but that decision must be operator-visible,
			// not a silent full re-backfill.
			m.log.Warn().Str("source", spec.Source).Str("cube", CubeID(spec)).
				Str("old_schema_hash", man.SchemaHash).Str("new_schema_hash", spec.SchemaHash()).
				Int("discarded_entries", len(man.Days)).
				Msg("Rollup cube schema changed; discarding existing manifest coverage — full rebuild from scratch will follow")
		}
		// empty/corrupt body → rebuild fresh.
	}
	return m.freshManifest(spec), true
}

func (m *Manager) freshManifest(spec CubeSpec) *Manifest {
	return &Manifest{CubeID: CubeID(spec), Source: spec.Source, Grain: spec.Grain, Dims: spec.Dims, Aggs: spec.Aggs, SchemaHash: spec.SchemaHash()}
}

// isStorageNotFound reports whether a storage Read error means "object absent"
// (safe to build a fresh cube) versus a transient failure (must not rebuild).
// String-matched to stay backend-agnostic (S3 / local / Azure / resilient).
func isStorageNotFound(err error) bool {
	if err == nil {
		return false
	}
	s := strings.ToLower(err.Error())
	for _, mark := range []string{"nosuchkey", "not found", "notfound", "404", "no such file", "does not exist", "not exist", "objectnotfound"} {
		if strings.Contains(s, mark) {
			return true
		}
	}
	return false
}

func (m *Manager) writeManifest(ctx context.Context, spec CubeSpec, man *Manifest) error {
	// Files parked since the last landed write get their grace clock started now.
	now := time.Now().UnixNano()
	for i := range man.Superseded {
		if man.Superseded[i].pending {
			man.Superseded[i].At = now
		}
	}
	b, err := man.Bytes()
	if err != nil {
		return err
	}
	m.genDirty = true // even on error: the write may have landed
	if err := m.stg.Write(ctx, m.manifestKey(spec), b); err != nil {
		return err
	}
	for i := range man.Superseded {
		man.Superseded[i].pending = false
	}
	return nil
}

// updateRouter records the latest manifest for one cube and swaps in a freshly
// built (immutable) Router. Copy-on-write: Route never sees a half-mutated router.
func (m *Manager) updateRouter(man *Manifest) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.manifests[cubeKeyOf(man.Spec())] = man
	m.rebuildRouterLocked()
}

// rebuildRouterLocked constructs a new Router from the current manifest set.
// Caller must hold m.mu.
func (m *Manager) rebuildRouterLocked() {
	manifests := make([]*Manifest, 0, len(m.manifests))
	for _, man := range m.manifests {
		if len(man.Days) > 0 {
			manifests = append(manifests, man)
		}
	}
	r := NewRouter(manifests, m.cfg.TimeCol, m.sourceExpr, m.watermark)
	r.SourceWindow = m.sourceWindowGlob    // existence-pruned fresh-tail/head source reads
	r.SourceExclude = m.compactionExcludes // hide compaction inputs whose output is uploaded
	r.OnQuery = m.workload.Record
	m.router = r
}

// reloadRouter reloads all manifests from storage (startup + end of each tick),
// so a restart serves from already-materialized cubes. Manifests are found by
// globbing the cube prefix.
//
// It reports whether the reload was clean (the listing and every manifest read
// succeeded), so a route-only pod only records a generation it fully loaded.
func (m *Manager) reloadRouter(ctx context.Context) (clean bool) {
	pat := fmt.Sprintf("s3://%s/%s/*/*/*/manifest.json", m.s3.Bucket, m.cfg.StoragePrefix)
	files, gerr := m.globFilesErr(pat)
	loaded, failed := m.readManifests(ctx, files)
	clean = gerr == nil && len(failed) == 0
	m.mu.Lock()
	for k, v := range loaded {
		m.manifests[k] = v
	}
	m.evictStrandedLocked()
	m.rebuildRouterLocked() // sets OnQuery on the new router
	m.mu.Unlock()
	if !clean {
		m.log.Warn().Int("listed", len(files)).Int("loaded", len(loaded)).Bool("listing_ok", gerr == nil).
			Int("failed", len(failed)).Strs("failed_cubes", capFailures(failed, maxLoggedManifestFailures)).
			Msg("Rollup manifest reload incomplete; unreadable cubes keep their previous manifest until a clean reload")
	}
	return clean
}

// mergeCopySQL is the monthly merge COPY: the union of the branches deduplicated
// per (bucket, dims), newest source (_src) winning.
func mergeCopySQL(spec CubeSpec, branches []string, newURI string) string {
	partKey := "bucket"
	for _, d := range spec.Dims {
		partKey += ", " + quoteIdent(d)
	}
	return fmt.Sprintf(
		"COPY (WITH _u AS (%s) SELECT * EXCLUDE (_src) FROM _u "+
			"QUALIFY ROW_NUMBER() OVER (PARTITION BY %s ORDER BY _src DESC) = 1%s) TO '%s' %s",
		strings.Join(branches, " UNION ALL BY NAME "), partKey, spec.orderByClause(), newURI, spec.mergeCopyOptions())
}

// withLayout returns spec carrying the configured cube file layout, for every
// build that writes a cube file.
func (m *Manager) withLayout(spec CubeSpec) CubeSpec {
	spec.Layout = FileLayout{RowGroupSize: m.cfg.CubeRowGroupSize, SortFirst: m.cfg.CubeSortFirst}
	return spec
}

// maxLoggedManifestFailures caps how many unreadable manifests one reload warning names.
const maxLoggedManifestFailures = 5

// readManifests reads and parses every listed manifest. It returns the parsed
// manifests by cube key and one "<cube dir>: <error>" line per file that could not
// be read or parsed, so the reload warning can name the failing cube.
func (m *Manager) readManifests(ctx context.Context, files []string) (map[string]*Manifest, []string) {
	loaded := map[string]*Manifest{}
	var failed []string
	for _, file := range files {
		key := strings.TrimPrefix(file, fmt.Sprintf("s3://%s/", m.s3.Bucket))
		b, err := m.stg.Read(ctx, key)
		if err == nil && len(b) == 0 {
			err = errors.New("empty manifest")
		}
		var man *Manifest
		if err == nil {
			man, err = ParseManifest(b)
		}
		if err != nil {
			failed = append(failed, fmt.Sprintf("%s: %v", strings.TrimSuffix(key, "/manifest.json"), err))
			continue
		}
		loaded[cubeKeyOf(man.Spec())] = man
	}
	return loaded, failed
}

func capFailures(failed []string, max int) []string {
	if len(failed) <= max {
		return failed
	}
	return append(append([]string(nil), failed[:max]...), fmt.Sprintf("... and %d more", len(failed)-max))
}

// evictStrandedLocked drops manifests for cubes that are NOT in their source's
// CURRENT plan (recorded by planSpecs). When a re-classification changes a
// source's cube set, the old cube directories (manifest included) stay on disk
// forever — nothing deletes them — and reloadRouter would otherwise re-merge
// them every tick. A stranded cube's coverage is frozen (the builder never
// extends it), so a query routed to it silently drops every row in
// [frozen covHi, watermark). Sources WITHOUT a plan this boot (not profiled yet,
// e.g. on a route-only pod) keep serving their loaded manifests untouched.
// Caller must hold m.mu. Data deletion is intentionally out of scope: the
// warning tells operators which directories are dead.
func (m *Manager) evictStrandedLocked() {
	if len(m.plans) == 0 {
		return
	}
	for k, man := range m.manifests {
		plan, planned := m.plans[man.Source]
		if !planned || plan[k] {
			continue
		}
		delete(m.manifests, k)
		if m.strandedWarn == nil {
			m.strandedWarn = map[string]bool{}
		}
		if m.strandedWarn[k] {
			continue
		}
		m.strandedWarn[k] = true
		m.log.Warn().Str("source", man.Source).Str("cube", CubeID(man.Spec())).
			Str("manifest", m.manifestKey(man.Spec())).
			Msg("Rollup stranded cube manifest ignored: cube is no longer in this source's plan (re-classification changed the cube set); it would never be extended again, so routing to it would silently undercount — its directory is dead and can be deleted")
	}
}

// sourceExpr / watermark are the Router callbacks. Watermark is the seal boundary
// (now-grace); everything before it is served from cubes, the fresh tail from
// source via merge-on-read.
func (m *Manager) sourceExpr(source string) string {
	db2, meas := splitSource(source)
	return fmt.Sprintf("['%s/%s/%s/**/*.parquet']", m.rootURI(), db2, meas)
}

func (m *Manager) watermark(string) string {
	return fmtTS(time.Now().UTC().Add(-m.cfg.Grace))
}

// CubeID is the stable storage/manifest identifier for a cube: source +
// dimensions. The classifier produces one cube per dimension-set per source, so
// this is unique.
func CubeID(s CubeSpec) string {
	db, table := splitSource(s.Source)
	return db + "." + table + "." + cubeKind(s)
}

// cubeDimPathSafe reports whether a dimension name can be part of a cube's
// storage folder (cubeDir): a '/' would add a path level the router's manifest
// listing does not read.
func cubeDimPathSafe(dim string) bool { return !strings.ContainsRune(dim, '/') }

// pathSafeDims returns dims without the ones cubeDimPathSafe rejects.
func pathSafeDims(dims []string) []string {
	out := dims[:0:0]
	for _, d := range dims {
		if cubeDimPathSafe(d) {
			out = append(out, d)
		}
	}
	return out
}

// cubeKind is the cube's role within its table: "coarse" (no dims) or "by_<dims>".
func cubeKind(s CubeSpec) string {
	if len(s.Dims) == 0 {
		return "coarse"
	}
	return "by_" + strings.Join(s.Dims, "_")
}

// cubeDir is the object-storage folder for a cube: <database>/<table>/<kind>, so
// each database and table gets its own folder under the rollup prefix.
func cubeDir(s CubeSpec) string {
	db, table := splitSource(s.Source)
	return db + "/" + table + "/" + cubeKind(s)
}

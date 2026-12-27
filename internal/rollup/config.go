package rollup

import "time"

// Config is Rollup's entire operator surface (the [rollup] section of
// arc.toml). Cube *definitions* are never configured here — they are derived from
// each table's schema. This only governs whether/where/how often to build.
type Config struct {
	Enabled bool // router active: serve queries from cubes on this process
	Builder bool // run the cube build loop here; false = route-only (serve existing cubes, never materialize). Set true on exactly ONE builder pod cluster-wide.

	TimeCol string // time column name (default "time")
	Grain   string // base cube grain (default "hour"); finer grains cost storage

	ForwardTick time.Duration // build cadence (default 5m)
	Grace       time.Duration // seal delay before a day is built (default 6h)
	RebuildDays int           // recent days re-built each pass for late data (default 2)

	// FreshDays is how many of the newest sealed days the builder materializes
	// AHEAD of everything else, as soon as a day seals — even mid-pass (see
	// fresh.go). Default 2; negative disables (a sealed day then waits for the
	// next full pass).
	FreshDays int
	// RouterRefresh is how often a route-only pod checks the builder's generation
	// object and reloads manifests if it changed (default 5m, minimum 1m, at most
	// ForwardTick). Replaced cube files are deleted ForwardTick + RouterRefresh +
	// 10m after losing their manifest entry; a route-only pod reloads at least
	// every ForwardTick, so its ForwardTick must not exceed the builder's.
	RouterRefresh time.Duration
	// WarmNewFiles makes a route-only pod read each new file of the cubes it
	// answers queries from once in the background, so the first query over a
	// rebuilt day finds it in the disk cache (warm.go). Needs SetWarmReader.
	// Default false.
	WarmNewFiles bool
	// RebuildLimits caps how often a CHANGED day is rebuilt, by the day's age:
	// "1d:4h, 7d:24h, 30d:72h" (rebuild_limit.go). Empty = rebuild on every change.
	RebuildLimits string
	// TieredStorage: source files may migrate to a cold tier, so an empty hot
	// listing is not proof a day is empty (it is then treated as unknown).
	TieredStorage bool

	Databases           []string // allow-list; empty = all discovered databases
	ExcludeMeasurements []string // measurements to skip

	MaxDimCard    int // shared-dim cardinality cap (default 1024)
	MaxPerDimCard int // per-dim-cube cardinality cap (default 50000)
	MaxDims       int // max per-dim cubes per table (default 16)

	MemLimit       string // DuckDB memory_limit per build (default "2GB"; spills beyond)
	BuildThreads   int    // DuckDB threads per build connection (default 4; <0 => DuckDB default = host cores)
	StoragePrefix  string // object prefix for cubes + manifests (default "_arc/rollup")
	MaxDaysPerTick int    // backfill pacing: max day-builds per cube per tick (default 120)

	// Compaction merges sealed daily cube files into one file per month, so a
	// long-range query reads a few files instead of one per day (the per-file S3
	// round-trip dominates long-range latency). A month is compacted once it has
	// CompactMinDays sealed daily files past the rebuild floor — those are never
	// rebuilt, so there is no double-count risk.
	CompactMinDays    int // sealed daily files in a month before compacting (default 7; 0 disables)
	CompactMaxPerTick int // max months compacted per cube per tick (default 6)

	// DimRich builds one exact cube over ALL eligible low/medium-card dimensions,
	// so multi-dimension queries (e.g. site × response) roll up. Costs more storage
	// and slower reads for single-dim queries (the 1-dim cubes still serve those).
	DimRich        bool // default false
	DimRichMaxDims int  // skip the dim-rich cube above this many dims (default 12)

	// CubeRowGroupSize > 0 writes cube files sorted by their dims in Parquet row
	// groups of this many rows (default 0 = unsorted, DuckDB's default row group).
	// Sorting is tied to this switch: without small row groups it prunes nothing.
	CubeRowGroupSize int
	// CubeSortFirst lists dims sorted before the rest (default ["event"]); only
	// used when CubeRowGroupSize > 0.
	CubeSortFirst []string

	// TargetedCubes are operator-declared cubes ([[rollup.cube]] blocks): one
	// explicit dim set per table, built in addition to the auto-derived cubes. This
	// is how a multi-dimension query on a WIDE table (e.g. the Hammel Survey
	// dashboard on posthog.events) rolls up without touching the global
	// DimRichMaxDims knob — so it cannot catch an unrelated high-volume table.
	TargetedCubes []TargetedCube

	// DimExpressions lets the router serve aggregates whose group keys or WHERE
	// conjuncts are scalar expressions over stored dims (CASE WHEN m ILIKE …,
	// LEFT(m, 140), lib = 'x', OR across dims). Default false: those queries run
	// from source, as before. See DimExpr.
	DimExpressions bool
}

// TargetedCube is one operator-declared cube: an explicit dim set for a specific
// table, plus optional COUNT(DISTINCT) sketch columns. Each [[rollup.cube]] block in
// arc.toml maps to one of these. Its build cost is bounded by the dims the operator
// chooses, so there is no global blast radius.
type TargetedCube struct {
	Source   string   // db-qualified table: "<db>.<measurement>"
	Dims     []string // group-by/filter dimensions the cube stores
	Distinct []string // optional Theta-sketch columns for COUNT(DISTINCT)
}

func (c Config) withDefaults() Config {
	if c.TimeCol == "" {
		c.TimeCol = "time"
	}
	if c.Grain == "" {
		c.Grain = "hour"
	}
	if c.ForwardTick == 0 {
		c.ForwardTick = 5 * time.Minute
	}
	if c.Grace == 0 {
		c.Grace = 6 * time.Hour
	}
	if c.RebuildDays == 0 {
		c.RebuildDays = 2
	}
	if c.FreshDays == 0 {
		c.FreshDays = 2
	}
	if c.RouterRefresh == 0 {
		c.RouterRefresh = 5 * time.Minute
	} else if c.RouterRefresh < time.Minute {
		c.RouterRefresh = time.Minute // each refresh may trigger a full manifest reload on every route-only pod
	}
	if c.MaxDimCard == 0 {
		c.MaxDimCard = 1024
	}
	if c.MaxPerDimCard == 0 {
		c.MaxPerDimCard = 50000
	}
	if c.MaxDims == 0 {
		c.MaxDims = 16
	}
	if c.MemLimit == "" {
		c.MemLimit = "2GB"
	}
	if c.BuildThreads == 0 {
		// Build containers are often CPU-throttled (e.g. --cpus 0.5) while DuckDB
		// still sees host core count via nproc, so it would spawn N=cores threads —
		// each buffering parquet row groups, multiplying memory under a fixed
		// memory_limit until a sketch-heavy COPY OOMs. 4 bounds that working set
		// (DuckDB's #1 OOM remedy) while keeping enough parallelism for the COPY.
		//
		// 0 is the unset zero value (the common case) and maps to this safe default.
		// An operator who genuinely wants DuckDB's host-core threading sets a NEGATIVE
		// value (e.g. -1): withDefaults leaves it <0, and configureBuildConn skips the
		// `SET threads` statement entirely (its guard is `threads > 0`), so DuckDB picks
		// its own default. That path is now actually reachable — previously 0 meant
		// "host cores" in the doc but withDefaults rewrote it to 4, so it never could be.
		c.BuildThreads = 4
	}
	if c.CubeRowGroupSize < 0 {
		c.CubeRowGroupSize = 0
	}
	if c.StoragePrefix == "" {
		c.StoragePrefix = "_arc/rollup"
	}
	if c.MaxDaysPerTick == 0 {
		c.MaxDaysPerTick = 120
	}
	if c.CompactMinDays == 0 {
		c.CompactMinDays = 7
	}
	if c.CompactMaxPerTick == 0 {
		c.CompactMaxPerTick = 6
	}
	if c.DimRichMaxDims == 0 {
		c.DimRichMaxDims = 12
	}
	return c
}

// routerRefresh is the route-only manifest refresh interval, never slower than
// ForwardTick (the superseded-file deletion grace).
func (c Config) routerRefresh() time.Duration {
	if c.RouterRefresh <= 0 || c.RouterRefresh > c.ForwardTick {
		return c.ForwardTick
	}
	return c.RouterRefresh
}

// supersedeGrace is how long a replaced cube file stays on storage after losing
// its manifest entry. A route-only pod still routing to it reloads within one
// ForwardTick (its full-reload safety net, independent of generation bumps), and
// a query already reading it finishes within the query timeout; the slack covers
// the timeout plus the reload itself.
func (c Config) supersedeGrace() time.Duration {
	return c.ForwardTick + c.routerRefresh() + supersedeSlack
}

// supersedeSlack: query timeout (300s) + manifest reload time + margin.
const supersedeSlack = 10 * time.Minute

func (c Config) classifyConfig() ClassifyConfig {
	return ClassifyConfig{
		MaxDimCard:    c.MaxDimCard,
		MaxPerDimCard: c.MaxPerDimCard,
		MaxDims:       c.MaxDims,
	}
}

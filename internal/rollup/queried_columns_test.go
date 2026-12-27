package rollup

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func planIDs(t *testing.T, m *Manager) map[string]bool {
	t.Helper()
	specs, err := m.planSpecs(freshSrc)
	if err != nil {
		t.Fatal(err)
	}
	ids := map[string]bool{}
	for _, s := range specs {
		ids[CubeID(s)] = true
	}
	return ids
}

// With min_dim_queries set, a column gets its own cube only once it was queried
// often enough; the totals cube and targeted cubes are always planned.
func TestMinDimQueriesPlansOnlyQueriedColumns(t *testing.T) {
	m, _, _, _ := freshFixture(t, "2026-06-02")
	coarse, bySite := freshSrc+".coarse", freshSrc+".by_site"
	if ids := planIDs(t, m); !ids[bySite] {
		t.Fatalf("default: every low-cardinality column is planned, got %v", ids)
	}
	m.cfg.MinDimQueries = 5
	for i := 0; i < 4; i++ {
		m.workload.Record(recShape(freshSrc, "site"))
	}
	if ids := planIDs(t, m); ids[bySite] || !ids[coarse] {
		t.Fatalf("4 of 5 queries: want the totals cube only, got %v", ids)
	}
	m.workload.Record(recShape(freshSrc, "site"))
	if ids := planIDs(t, m); !ids[bySite] || !ids[coarse] {
		t.Fatalf("5 queries: want by_site too, got %v", ids)
	}
	m.workload = NewWorkload()
	m.cfg.TargetedCubes = []TargetedCube{{Source: freshSrc, Dims: []string{"site"}}}
	if ids := planIDs(t, m); !ids[bySite] {
		t.Fatalf("a targeted cube must not need queries, got %v", ids)
	}
}

type unreadableCounts struct {
	*localListStorage
	fail bool
	only string // fail reads of this file name only; "" = every count file
}

func (s *unreadableCounts) Read(ctx context.Context, key string) ([]byte, error) {
	if s.fail && strings.Contains(key, "/_workload/") && strings.HasSuffix(key, s.only) {
		return nil, errors.New("api error SlowDown: 503")
	}
	return s.localListStorage.Read(ctx, key)
}

// Until the query pods' usage counts were read once, nothing is planned or built:
// the plan would drop cubes that are in use and rebuild others from scratch.
func TestBuilderWaitsForUsageCounts(t *testing.T) {
	m, stg, clock, specs := freshFixture(t, "2026-06-02")
	*clock = time.Date(2026, 6, 3, 2, 0, 0, 0, time.UTC)
	dir := filepath.Join(stg.root, "_arc/rollup/_workload")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	counts := dimsBytes(t, freshSrc, "site", 9)
	if err := os.WriteFile(filepath.Join(dir, "pod-a.json"), counts, 0o644); err != nil {
		t.Fatal(err)
	}
	stg.objs["_arc/rollup/_workload/pod-a.json"] = counts
	flaky := &unreadableCounts{localListStorage: stg, fail: true}
	m.stg, m.podCountsPending, m.cfg.MinDimQueries = flaky, true, 5
	m.podCountsDeadline = clock.Add(podCountsMaxWait)
	ctx := context.Background()

	m.tick(ctx)
	m.maybeFresh(ctx)
	for _, s := range specs {
		if entryURI(t, m, s, "2026-06-02") != "" {
			t.Fatalf("%s was built before the usage counts loaded", CubeID(s))
		}
	}
	flaky.fail = false
	m.maybeFresh(ctx)
	if m.podCountsPending {
		t.Fatal("counts are readable again, still pending")
	}
	for _, s := range specs {
		if entryURI(t, m, s, "2026-06-02") == "" {
			t.Errorf("%s not built once the counts loaded", CubeID(s))
		}
	}
}

// No build path may read a day whose listing failed: not a day that has no cube
// yet, not a whole month, not a missing daily rebuilt for a month file.
func TestFailedListingBuildsNothing(t *testing.T) {
	m, stg, specs, dates := passFixture(t, 1)
	ctx := context.Background()
	stg.failList = true
	if w := pass(t, m, stg, dates); w != 0 {
		t.Errorf("a day without a cube was built from an unverified listing (%d manifests)", w)
	}
	ym := dates[0][:7]
	if src := m.monthSourceOf(ctx, freshSrc, ym, daysOf(dates)); !src.failed || src.expr != "" {
		t.Errorf("month source with a failed listing = %+v, want failed", src)
	}
	missing := []DayEntry{{Date: dates[0]}}
	if rec, _, un := m.rebuildMissingDailies(ctx, specs[0], ym, missing); len(rec) != 0 || len(un) != 1 {
		t.Errorf("missing daily with a failed listing: recovered %d unresolved %d, want 0 and 1", len(rec), len(un))
	}
	stg.failList = false
	if rec, _, un := m.rebuildMissingDailies(ctx, specs[0], ym, missing); len(rec) != 1 || len(un) != 0 {
		t.Errorf("missing daily once it lists: recovered %d unresolved %d, want 1 and 0", len(rec), len(un))
	}
	if w := pass(t, m, stg, dates); w == 0 {
		t.Error("the next pass that lists must build the day")
	}
}

// Count files are read independently: one that was read in an earlier try counts,
// and one that never reads holds the builder back for podCountsMaxWait only.
func TestUsageCountsPartialReads(t *testing.T) {
	m, stg, clock, _ := freshFixture(t, "2026-06-02")
	start := time.Date(2026, 6, 3, 2, 0, 0, 0, time.UTC)
	*clock = start
	dir := filepath.Join(stg.root, "_arc/rollup/_workload")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"pod-a.json", "pod-b.json"} {
		b := dimsBytes(t, freshSrc, "site", 3)
		if err := os.WriteFile(filepath.Join(dir, name), b, 0o644); err != nil {
			t.Fatal(err)
		}
		stg.objs["_arc/rollup/_workload/"+name] = b
	}
	flaky := &unreadableCounts{localListStorage: stg, fail: true, only: "pod-a.json"}
	m.stg, m.podCountsPending, m.podCountsDeadline = flaky, true, start.Add(podCountsMaxWait)
	ctx := context.Background()
	if m.usageCountsReady(ctx) {
		t.Fatal("pod-a was never read: want not ready")
	}
	flaky.only = "pod-b.json" // pod-a reads now; pod-b was read in the first try
	if !m.usageCountsReady(ctx) {
		t.Fatal("each file was read once: want ready")
	}

	m.workload, m.podCountsPending, flaky.only = NewWorkload(), true, "pod-a.json"
	*clock = start.Add(podCountsMaxWait - time.Minute)
	if m.usageCountsReady(ctx) {
		t.Fatal("before the deadline with an unread file: want not ready")
	}
	*clock = start.Add(podCountsMaxWait)
	if !m.usageCountsReady(ctx) {
		t.Fatal("after the deadline the builder must plan with what loaded")
	}
	if got := m.workload.DimCounts(freshSrc)["site"]; got != 3 {
		t.Fatalf("counts that loaded = %d, want 3", got)
	}
}

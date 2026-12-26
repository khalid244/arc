package rollup

import (
	"bytes"
	"io"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/rs/zerolog"
)

// TestTargetedSpec pins that an operator-declared targeted cube carries exactly the
// configured dims (sorted) plus COUNT and a Theta sketch per distinct column — the
// shape that lets a multi-dimension dashboard (Hammel Survey) roll up on a wide table.
func TestTargetedSpec(t *testing.T) {
	p := TableProfile{
		Source: "posthog.events", Grain: "hour",
		DimCard:    map[string]int{"event": 120, "survey_name": 3, "survey_response": 6, "os_name": 3, "app_version": 40},
		SketchCols: []string{"distinct_id"},
	}

	spec, ok := p.targetedSpec(
		[]string{"event", "survey_name", "survey_response", "os_name", "app_version"},
		[]string{"distinct_id"},
	)
	if !ok {
		t.Fatal("expected ok=true for a cube over known columns")
	}

	wantDims := []string{"app_version", "event", "os_name", "survey_name", "survey_response"}
	if !reflect.DeepEqual(spec.Dims, wantDims) {
		t.Fatalf("dims = %v, want %v (sorted)", spec.Dims, wantDims)
	}

	wantAggs := []Aggregate{{Kind: AggCount}, {Kind: AggCountDistinct, Col: "distinct_id"}}
	if !reflect.DeepEqual(spec.Aggs, wantAggs) {
		t.Fatalf("aggs = %v, want %v", spec.Aggs, wantAggs)
	}

	if spec.Source != "posthog.events" || spec.Grain != "hour" {
		t.Fatalf("source/grain = %q/%q, want posthog.events/hour", spec.Source, spec.Grain)
	}
}

// TestTargetedSpecRejectsUnknownColumns pins that a typo'd column (dim or distinct)
// or an empty dim set is skipped (ok=false) rather than producing a broken cube —
// so a config typo can't take the builder down.
func TestTargetedSpecRejectsUnknownColumns(t *testing.T) {
	p := TableProfile{
		Source: "posthog.events", Grain: "hour",
		DimCard:    map[string]int{"event": 120, "survey_name": 3},
		SketchCols: []string{"distinct_id"},
	}

	if _, ok := p.targetedSpec([]string{"event", "nope"}, nil); ok {
		t.Fatal("expected ok=false when a dim column is unknown")
	}
	if _, ok := p.targetedSpec([]string{"event"}, []string{"ghost"}); ok {
		t.Fatal("expected ok=false when a distinct column is unknown")
	}
	if _, ok := p.targetedSpec(nil, nil); ok {
		t.Fatal("expected ok=false for an empty dim set")
	}

	// A distinct column may be a high-card sketch column (not a dim) — that's valid.
	if _, ok := p.targetedSpec([]string{"event"}, []string{"distinct_id"}); !ok {
		t.Fatal("expected ok=true: distinct_id is a known sketch column")
	}
}

// TestPlanSpecsEmitsTargetedCube pins that a configured [[rollup.cube]] is planned for
// its table — and only its table.
func TestPlanSpecsEmitsTargetedCube(t *testing.T) {
	surveyDims := []string{"event", "survey_name", "survey_response", "os_name", "app_version"}
	sortedSurvey := []string{"app_version", "event", "os_name", "survey_name", "survey_response"}

	m := &Manager{
		log: zerolog.New(io.Discard),
		cfg: Config{
			TargetedCubes: []TargetedCube{
				{Source: "posthog.events", Dims: surveyDims, Distinct: []string{"distinct_id"}},
			},
		}.withDefaults(),
		profiles: map[string]TableProfile{
			"posthog.events": {
				Source: "posthog.events", Grain: "hour",
				DimCard:    map[string]int{"event": 120, "survey_name": 3, "survey_response": 6, "os_name": 3, "app_version": 40},
				SketchCols: []string{"distinct_id"},
			},
			"default.downloads": {
				Source: "default.downloads", Grain: "hour",
				DimCard: map[string]int{"site": 3319, "tag": 40},
			},
		},
		workload:  NewWorkload(),
		manifests: map[string]*Manifest{},
	}

	specs, err := m.planSpecs("posthog.events")
	if err != nil {
		t.Fatalf("planSpecs(posthog.events): %v", err)
	}
	if !hasCubeWithDims(specs, sortedSurvey) {
		t.Fatalf("targeted survey cube missing from plan; cube dims = %v", cubeDims(specs))
	}

	other, err := m.planSpecs("default.downloads")
	if err != nil {
		t.Fatalf("planSpecs(default.downloads): %v", err)
	}
	if hasCubeWithDims(other, sortedSurvey) {
		t.Fatal("targeted survey cube must not appear on default.downloads")
	}
}

// TestPlanSpecsWarnsOnceOnUnknownTargetedColumn pins that a typo'd targeted-cube column
// is skipped (no cube emitted) and warned — once per source, so a bad config can't crash
// the builder or spam the log every tick.
func TestPlanSpecsWarnsOnceOnUnknownTargetedColumn(t *testing.T) {
	var buf bytes.Buffer
	m := &Manager{
		log: zerolog.New(&buf),
		cfg: Config{
			TargetedCubes: []TargetedCube{{Source: "posthog.events", Dims: []string{"event", "typo_col"}}},
		}.withDefaults(),
		profiles: map[string]TableProfile{
			"posthog.events": {Source: "posthog.events", Grain: "hour", DimCard: map[string]int{"event": 120}},
		},
		workload:       NewWorkload(),
		manifests:      map[string]*Manifest{},
		targetedBailed: map[string]bool{},
	}

	specs, err := m.planSpecs("posthog.events")
	if err != nil {
		t.Fatalf("planSpecs: %v", err)
	}
	if hasCubeWithDims(specs, []string{"event", "typo_col"}) {
		t.Fatal("a cube with an unknown column must not be emitted")
	}
	if !strings.Contains(buf.String(), "targeted cube SKIPPED") {
		t.Fatalf("expected a skip warning; logs:\n%s", buf.String())
	}

	buf.Reset()
	if _, err := m.planSpecs("posthog.events"); err != nil {
		t.Fatalf("planSpecs 2nd: %v", err)
	}
	if strings.Contains(buf.String(), "targeted cube SKIPPED") {
		t.Fatalf("skip warning must fire once per source; fired again:\n%s", buf.String())
	}
}

func hasCubeWithDims(specs []CubeSpec, want []string) bool {
	for _, s := range specs {
		if reflect.DeepEqual(s.Dims, want) {
			return true
		}
	}
	return false
}

func cubeDims(specs []CubeSpec) [][]string {
	out := make([][]string, 0, len(specs))
	for _, s := range specs {
		out = append(out, s.Dims)
	}
	return out
}

// TestTargetedCubeOnColumnAddedLater pins that a declared cube is built when its column
// was added to a table that already holds more rows than the profile sample. The sample
// is the oldest rows, so the column has no value there; superwall.events.platform (2026-12)
// was skipped for that. Days before the column hold NULL, later days hold the values.
func TestTargetedCubeOnColumnAddedLater(t *testing.T) {
	db := openLocalDuck(t)
	defer db.Close()
	root := t.TempDir()
	m := driftManager(t, db, root, newFakeStorage())
	m.cfg.TargetedCubes = []TargetedCube{{Source: "default.events", Dims: []string{"event", "platform"}}}
	m.targetedBailed = map[string]bool{}

	writeSourceDay(t, db, root, "2026/12/01", `SELECT TIMESTAMPTZ '2026-12-01 01:00:00' + INTERVAL (i % 600) SECOND AS "time", 'on' AS event, 'u' || i AS user_id FROM range(5000) r(i)`)
	writeSourceDay(t, db, root, "2026/12/02", `SELECT TIMESTAMPTZ '2026-12-02 01:00:00' + INTERVAL (i % 600) SECOND AS "time", 'on' AS event, 'u' || i AS user_id, CASE WHEN i % 5 = 0 THEN 'android' ELSE 'ios' END AS platform FROM range(5000) r(i)`)

	cc := m.cfg.classifyConfig()
	cc.SampleRows = 1000 // ends inside the first day, as 5M rows does on prod
	p, err := ProfileTable(db, "default.events", "time", "hour", m.recentSampleGlob("default.events"), cc)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := p.DimCard["platform"]; ok {
		t.Fatal("test setup: the sample must not reach a platform value")
	}
	m.profiles["default.events"] = p
	specs, err := m.planSpecs("default.events")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"event", "platform"}
	if !hasCubeWithDims(specs, want) {
		t.Fatalf("declared cube missing from plan; cube dims = %v", cubeDims(specs))
	}
	if hasCubeWithDims(specs, []string{"platform"}) {
		t.Fatal("an unsampled column must not get an automatic cube")
	}
	for _, s := range specs {
		if !reflect.DeepEqual(s.Dims, want) {
			continue
		}
		for day, wantRows := range map[string]string{"2026/12/01": "NULL:5000", "2026/12/02": "android:1000,ios:4000"} {
			date := strings.ReplaceAll(day, "/", "-")
			dest := filepath.Join(t.TempDir(), "cube.parquet")
			if _, err := BuildDay(db, s, "'"+filepath.Join(root, "default/events", day, "*.parquet")+"'", "time", date, dest); err != nil {
				t.Fatal(err)
			}
			var got string
			q := `SELECT string_agg(p || ':' || n, ',' ORDER BY p) FROM (SELECT coalesce(platform, 'NULL') AS p, CAST(sum(_cnt) AS BIGINT) AS n FROM read_parquet('` + dest + `') GROUP BY 1)`
			if err := db.QueryRow(q).Scan(&got); err != nil {
				t.Fatal(err)
			}
			if got != wantRows {
				t.Fatalf("%s: rows = %q, want %q", day, got, wantRows)
			}
		}
	}
}

// TestTargetedSpecUnsampledStaysStrict: an all-NULL DOUBLE is a measure, not a dim, and a
// profiled column is never "unsampled".
func TestTargetedSpecUnsampledStaysStrict(t *testing.T) {
	p := TableProfile{Source: "a.b", Grain: "hour", DimCard: map[string]int{"event": 2},
		SketchCols: []string{"user_id"},
		Types:      map[string]string{"event": "VARCHAR", "price": "DOUBLE", "platform": "VARCHAR", "user_id": "VARCHAR"}}
	if _, ok := p.targetedSpec([]string{"event", "price"}, nil); ok {
		t.Fatal("expected ok=false for an unsampled DOUBLE")
	}
	if _, ok := p.targetedSpec([]string{"event", "platform"}, nil); !ok {
		t.Fatal("expected ok=true for an unsampled VARCHAR")
	}
	for _, d := range []string{"user_id", "User_ID"} { // high-cardinality, whatever the case
		if _, ok := p.targetedSpec([]string{"event", d}, nil); ok {
			t.Fatalf("expected ok=false for sketch column %q as a dim", d)
		}
	}
}

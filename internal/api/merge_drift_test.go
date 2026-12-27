//go:build duckdb_arrow

package api

import (
	gosql "database/sql"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"

	"github.com/basekick-labs/arc/internal/rollup"
)

// A column of the cube that the raw files stopped carrying. The cube holds
// 2026-06-01, built while `level` was still written; the raw files of
// 2026-06-02 do not have it. Every merge selects all the cube's dimensions
// from its raw branches, so each query on the cube used to fail its bind and
// was answered by a source scan, whether or not it used `level`.

const driftWhere = " WHERE time >= '2026-06-01T00:30:00Z' AND time < '2026-06-02T04:00:00Z'"

const (
	withLevel = `SELECT TIMESTAMPTZ '%s %02d:00:00+00' + INTERVAL (i) MINUTE AS time, 'r' || (i %% 3) AS region, CASE WHEN i %% 10 = 0 THEN 'fatal' ELSE 'info' END AS level FROM range(60) t(i)`
	noLevel   = `SELECT TIMESTAMPTZ '%s %02d:00:00+00' + INTERVAL (i) MINUTE AS time, 'r' || (i %% 3) AS region FROM range(60) t(i)`
)

func newDriftEnv(t *testing.T) *forkQueryEnv {
	t.Helper()
	e := newForkQueryEnv(t)
	for h := 0; h < 24; h++ {
		e.writeParquet(fmt.Sprintf("default/events/2026/06/01/%02d/part.parquet", h), fmt.Sprintf(withLevel, "2026-06-01", h))
	}
	for h := 0; h < 4; h++ {
		e.writeParquet(fmt.Sprintf("default/events/2026/06/02/%02d/part.parquet", h), fmt.Sprintf(noLevel, "2026-06-02", h))
	}
	spec := rollup.CubeSpec{Source: "default.events", Grain: "hour", Dims: []string{"level", "region"}, Aggs: []rollup.Aggregate{{Kind: rollup.AggCount}}}
	cubeDir := filepath.Join(e.dataDir, "_arc", "rollup", "events_by_level_region")
	if err := os.MkdirAll(cubeDir, 0o755); err != nil {
		t.Fatal(err)
	}
	builder, err := gosql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer builder.Close()
	entry, err := rollup.BuildDay(builder, spec, "'"+filepath.Join(e.dataDir, "default/events/2026/06/01/**/*.parquet")+"'",
		"time", "2026-06-01", filepath.Join(cubeDir, "2026-06-01.parquet"))
	if err != nil {
		t.Fatal(err)
	}
	m := &rollup.Manifest{CubeID: "events_by_level_region", Source: spec.Source, Grain: spec.Grain, Dims: spec.Dims, Aggs: spec.Aggs, SchemaHash: spec.SchemaHash()}
	m.Upsert(entry)
	r := rollup.NewRouter([]*rollup.Manifest{m}, "time", nil, func(string) string { return "2026-06-02 03:00:00" })
	// Only the hours of the branch's window, as the pruned listing of production gives.
	r.SourceWindow = func(_, lo, hi string) string {
		const f = "2006-01-02 15:04:05-07"
		a, err1 := time.Parse(f, lo)
		b, err2 := time.Parse(f, hi)
		if err1 != nil || err2 != nil {
			t.Errorf("window [%s, %s): %v %v", lo, hi, err1, err2)
			return ""
		}
		var globs []string
		for h := a.Truncate(time.Hour); h.Before(b); h = h.Add(time.Hour) {
			globs = append(globs, "'"+filepath.Join(e.dataDir, "default/events", h.UTC().Format("2006/01/02/15"), "*.parquet")+"'")
		}
		return "[" + strings.Join(globs, ", ") + "]"
	}
	e.h.SetRollupRouter(r)
	return e
}

func TestMergeKeepsItsCubeWhenRawFilesLackAColumn(t *testing.T) {
	cases := []struct {
		name, where string
		want        float64
	}{
		{"column not used", "", 30 + 23*60 + 4*60},
		{"filter on another dimension", " AND region = 'r1'", 10 + 23*20 + 4*20},
		// The first half hour is read from raw files that do have the column:
		// 3 of its rows are fatal. The filled NULL must not hide them.
		{"filter on the column", " AND level = 'fatal'", 3 + 23*6},
	}
	for _, endpoint := range queryEndpoints {
		e := newDriftEnv(t)
		for _, c := range cases {
			t.Run(c.name+endpoint, func(t *testing.T) {
				q := "SELECT count(*) AS n FROM events" + driftWhere + c.where
				if n, _ := countOf(t, e, endpoint, strings.ReplaceAll(q, " AND level = 'fatal'", " AND level = 'fatal' AND time < '2026-06-02T00:00:00Z'"), map[string]string{"X-Arc-No-Rollup": "true"}); n != c.want {
					t.Fatalf("precondition: the raw count is %v, the test expects %v", n, c.want)
				}
				n, h := countOf(t, e, endpoint, q, nil)
				if n != c.want {
					t.Errorf("n = %v, want %v", n, c.want)
				}
				if h.Get("X-Arc-Rollup-Cube") == "" || h.Get("X-Arc-Rollup-Fallback") != "" || h.Get("X-Arc-Drift-Fill") != "level" {
					t.Errorf("cube=%q fallback=%q fill=%q, want the cube, no source fallback, fill=level",
						h.Get("X-Arc-Rollup-Cube"), h.Get("X-Arc-Rollup-Fallback"), h.Get("X-Arc-Drift-Fill"))
				}
			})
		}
		t.Run("grouped by the column"+endpoint, func(t *testing.T) {
			res := postEndpoint(t, e, endpoint, "SELECT level, count(*) AS n FROM events"+driftWhere+" GROUP BY 1 ORDER BY 1", nil)
			if res.status != fiber.StatusOK {
				t.Fatalf("status %d: %s", res.status, res.raw)
			}
			got := strings.ReplaceAll(fmt.Sprint(res.cols["level"], res.cols["n"]), "(null)", "<nil>") // Arrow prints NULL its own way
			if want := "[fatal info <nil>] [141 1269 240]"; got != want {
				t.Fatalf("got %s, want %s", got, want)
			}
		})
	}
}

// The tail limit on such a cube: the filled merge is still the merge.
func TestTailLimitWithAMissingColumn(t *testing.T) {
	for _, endpoint := range queryEndpoints {
		t.Run("cube-only answer whose head patch lacks the column"+endpoint, func(t *testing.T) {
			e := newDriftEnv(t)
			e.writeParquet("default/events/2026/06/01/00/part.parquet", fmt.Sprintf(noLevel, "2026-06-01", 0))
			if err := os.WriteFile(filepath.Join(e.dataDir, "default/events/2026/06/02/01/broken.parquet"), []byte("not a parquet file"), 0o644); err != nil {
				t.Fatal(err)
			}
			n, h := countOf(t, e, endpoint, "SELECT count(*) AS n FROM events"+driftWhere, cubeOnlyHeaders)
			if want := float64(30 + 23*60); n != want {
				t.Errorf("n = %v, want %v (the head and the cube)", n, want)
			}
			if h.Get(partialHeader) != "tail-missing; from=2026-06-02T00:00:00Z; to=2026-06-02T04:00:00Z" || h.Get("X-Arc-Rollup-Fallback") != "" {
				t.Errorf("partial=%q fallback=%q, want the labelled cube-only answer", h.Get(partialHeader), h.Get("X-Arc-Rollup-Fallback"))
			}
		})
		t.Run("the deadline covers the filled merge"+endpoint, func(t *testing.T) {
			f := &fakeTailRouter{cubeOnly: "SELECT 42::BIGINT AS n", served: true}
			e := fakeTailEnv(t, f)
			e.writeParquet("default/events/2026/06/02/00/part.parquet", fmt.Sprintf(noLevel, "2026-06-02", 0))
			f.merged = "SELECT count(*)::BIGINT AS n FROM (SELECT level FROM read_parquet('" + filepath.Join(e.dataDir, "default/events/2026/06/02/00/part.parquet") +
				"') LIMIT 1) x, range(1000000000000) t(i) WHERE i % 7 = 3"
			start := time.Now()
			n, h := countOf(t, e, endpoint, tailQ, map[string]string{tailFallbackHeader: "cube-only", tailDeadlineHeader: "1500"})
			if n != 42 || h.Get(partialHeader) == "" {
				t.Fatalf("n=%v partial=%q, want the labelled cube-only answer 42", n, h.Get(partialHeader))
			}
			if took := time.Since(start); took > 20*time.Second {
				t.Fatalf("took %v: the deadline did not stop the filled merge", took)
			}
		})
	}
}

// A query answered cube-only from the start (its tail could not be planned, or
// too many merges are stalled) keeps its label when its head patch lacks a
// column of the cube.
func TestCubeOnlyFromTheStartWithAMissingColumnIsLabelled(t *testing.T) {
	for _, endpoint := range queryEndpoints {
		for _, stalled := range []bool{false, true} {
			t.Run(fmt.Sprintf("stalled=%v%s", stalled, endpoint), func(t *testing.T) {
				f := &fakeTailRouter{served: stalled}
				e := fakeTailEnv(t, f)
				e.writeParquet("default/events/2026/06/01/00/part.parquet", fmt.Sprintf(noLevel, "2026-06-01", 0))
				head := "read_parquet('" + filepath.Join(e.dataDir, "default/events/2026/06/01/00/part.parquet") + "')"
				f.cubeOnly = "SELECT count(*)::BIGINT AS n FROM (SELECT level, region FROM " + head + ")"
				if stalled {
					f.merged = "SELECT error('a merge must not start')::BIGINT AS n"
					e.h.tailAbandon = newTailAbandoner(zerolog.Nop(), 1, 4)
					e.h.tailAbandon.n = 1
				}
				n, h := countOf(t, e, endpoint, tailQ, cubeOnlyHeaders)
				if n != 60 || !strings.HasPrefix(h.Get(partialHeader), "tail-missing; from=") || h.Get("X-Arc-Drift-Fill") != "level" || h.Get("X-Arc-Rollup-Fallback") != "" {
					t.Fatalf("n=%v partial=%q fill=%q fallback=%q, want 60, labelled, filled, not from source",
						n, h.Get(partialHeader), h.Get("X-Arc-Drift-Fill"), h.Get("X-Arc-Rollup-Fallback"))
				}
			})
		}
	}
}

// A filled merge that fails in a way no other step handles takes the source
// fallback, as every such query did before, whether or not the request accepts
// a cube-only answer.
func TestUnfillableMergeTakesTheSourceFallback(t *testing.T) {
	for _, endpoint := range queryEndpoints {
		for _, headers := range []map[string]string{nil, cubeOnlyHeaders} {
			t.Run(fmt.Sprintf("%v%s", headers, endpoint), func(t *testing.T) {
				f := &fakeTailRouter{served: true, cubeOnly: "SELECT 42::BIGINT AS n"}
				e := fakeTailEnv(t, f)
				writeHours(e, "events", "2026-06-02", []string{"00", "01"}, 60)
				f.merged = "SELECT error('unexpected ' || coalesce(level, ''))::BIGINT AS n FROM read_parquet('" + filepath.Join(e.dataDir, "default/events/2026/06/02/00/part.parquet") + "')"
				n, h := countOf(t, e, endpoint, tailQ, headers)
				if n != 120 || h.Get("X-Arc-Rollup-Fallback") != "source" || h.Get("X-Arc-Drift-Fill") != "" || h.Get(partialHeader) != "" {
					t.Fatalf("n=%v fallback=%q fill=%q partial=%q, want 120 from source", n, h.Get("X-Arc-Rollup-Fallback"), h.Get("X-Arc-Drift-Fill"), h.Get(partialHeader))
				}
			})
		}
	}
}

// Around midnight a short window holds no whole cube bucket: the merge is raw
// files only, and the missing column is text, as in a source query.
func TestMissingColumnIsTextWithoutACubeFile(t *testing.T) {
	e := newDriftEnv(t)
	e.writeParquet("default/events/2026/06/01/23/part.parquet", fmt.Sprintf(noLevel, "2026-06-01", 23))
	const q = "SELECT level, count(*) AS n FROM events WHERE time >= '2026-06-01T23:30:00Z' AND time < '2026-06-02T00:30:00Z' GROUP BY 1"
	body, _ := json.Marshal(QueryRequest{SQL: q})
	req := httptest.NewRequest("POST", "/api/v1/query/arrow", strings.NewReader(string(body)))
	req.Header.Set("Content-Type", "application/json")
	resp, err := e.app.Test(req, 60000)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	r, err := ipc.NewReader(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Release()
	if typ := r.Schema().Field(0).Type; typ.ID() != arrow.STRING {
		t.Errorf("level is %v, want text", typ)
	}
	if resp.Header.Get("X-Arc-Rollup-Fallback") != "" || resp.Header.Get("X-Arc-Drift-Fill") != "level" {
		t.Errorf("fallback=%q fill=%q, want the filled merge", resp.Header.Get("X-Arc-Rollup-Fallback"), resp.Header.Get("X-Arc-Drift-Fill"))
	}
}

func TestFillMergeSource(t *testing.T) {
	const cube = "read_parquet(['s3://b/_arc/rollup/d/t/c/1.parquet'], union_by_name=true)"
	in := "SELECT x FROM " + cube + " UNION ALL BY NAME SELECT x FROM read_parquet('s3://b/d/t/2026/*.parquet')"
	want := "SELECT x FROM " + cube + " UNION ALL BY NAME SELECT x FROM (SELECT *, NULL AS \"x\", NULL AS \"a\"\"b\" FROM read_parquet('s3://b/d/t/2026/*.parquet')) _arc_drift_1"
	if got := fillMergeSource(in, []string{"x", `a"b`}); got != want {
		t.Fatalf("\n got %s\nwant %s", got, want)
	}
	if got := fillMergeSource("SELECT x FROM read_parquet('s3://b/d/t/2026/*.parquet')", []string{"x"}); got != "SELECT x FROM (SELECT *, CAST(NULL AS VARCHAR) AS \"x\" FROM read_parquet('s3://b/d/t/2026/*.parquet')) _arc_drift_0" {
		t.Fatalf("no cube file in the statement: %s", got)
	}
	if got := fillMergeSource("SELECT x FROM "+cube, []string{"x"}); got != "SELECT x FROM "+cube {
		t.Fatalf("a cube read must stay as it is: %s", got)
	}
}

package server

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/a8851625/openetl-go/internal/etl/pipeline"
)

func reconcileCurrentTestSpec() *pipeline.Spec {
	return &pipeline.Spec{
		Name:   "reconcile-current",
		Source: pipeline.SourceSpec{Type: "mysql_snapshot_cdc", Config: map[string]any{"database": "db", "table": "orders"}},
		Sink:   pipeline.SinkSpec{Type: "mysql", Config: map[string]any{"database": "db", "table": "orders"}},
	}
}

func TestReconcileInvalidCountNeverMatches(t *testing.T) {
	for _, cells := range [][][]string{nil, {{""}}, {{"garbage"}}, {{"0.5"}}, {{"-1"}}, {{"9223372036854775808"}}, {{"0"}, {"0"}}, {{}}} {
		t.Run(fmt.Sprint(cells), func(t *testing.T) {
			cols := []columnMetadata{{Name: "id", DataType: "bigint"}}
			env := &fakeReconcileEnv{
				source: &fakeReconcileDB{columns: map[string][]columnMetadata{"orders": cols}, counts: map[string]int64{"orders": 0}},
				target: &fakeReconcileDB{columns: map[string][]columnMetadata{"orders": cols}, counts: map[string]int64{"orders": 0}},
			}
			s := env.server()
			s.reconcileSourceOpener = func(context.Context, *pipeline.Spec) (*reconcileSide, error) {
				side := env.source.side("source", reconcileDialectMySQL)
				side.queryFn = func(context.Context, string, []string) ([][]string, error) { return cells, nil }
				return side, nil
			}
			deep := false
			report, err := s.RunPipelineReconcile(context.Background(), "p1", reconcileCurrentTestSpec(), reconcileRequest{Deep: &deep})
			if err != nil || report.Verdict != reconcileVerdictError {
				t.Fatalf("invalid count must be an error, got report=%+v err=%v", report, err)
			}
		})
	}
}

func TestReconcileHTTPQueryRejectsMissingFields(t *testing.T) {
	for _, data := range []string{`{"data":[{}]}`, `{"data":[{"rows":null}]}`} {
		t.Run(data, func(t *testing.T) {
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(data)) }))
			defer ts.Close()
			side := &reconcileSide{info: reconcileSideInfo{Role: "target", Dialect: reconcileDialectClickHouse, Database: "db"}, chCfg: map[string]any{"host": ts.URL}}
			if rows, err := side.query(context.Background(), "SELECT COUNT(*) AS rows", []string{"rows"}); err == nil {
				t.Fatalf("missing/NULL HTTP result accepted: %+v", rows)
			}
		})
	}
}

func TestReconcileCrossDialectDigestsNeverCompared(t *testing.T) {
	cols := []columnMetadata{{Name: "id", DataType: "bigint"}}
	env := &fakeReconcileEnv{
		source: &fakeReconcileDB{columns: map[string][]columnMetadata{"orders": cols}, counts: map[string]int64{"orders": 3}, digests: map[string]string{"orders": "42"}},
		target: &fakeReconcileDB{columns: map[string][]columnMetadata{"orders": cols}, counts: map[string]int64{"orders": 3}, digests: map[string]string{"orders": "42"}},
	}
	s := env.server()
	s.reconcileTargetOpener = func(context.Context, *pipeline.Spec) (*reconcileSide, error) {
		return env.target.side("target", reconcileDialectPostgres), nil
	}
	report, err := s.RunPipelineReconcile(context.Background(), "p1", reconcileCurrentTestSpec(), reconcileRequest{})
	if err != nil || report.Verdict != reconcileVerdictUnsupported {
		t.Fatalf("coincidentally equal different-method digests must be unsupported: report=%+v err=%v", report, err)
	}
	if row := report.Tables[0]; row.SourceDigest != "" || row.TargetDigest != "" {
		t.Fatalf("incomparable digests were executed/exposed: %+v", row)
	}
}

func TestReconcileClickHouseCountReadsCurrentState(t *testing.T) {
	cols := []columnMetadata{{Name: "id", DataType: "bigint"}, {Name: "note", DataType: "varchar(100)", Nullable: true}}
	targetCols := []columnMetadata{{Name: "id", DataType: "Int64"}, {Name: "note", DataType: "Nullable(String)", Nullable: true}, {Name: "_version", DataType: "UInt64"}, {Name: "_is_deleted", DataType: "UInt8"}}
	env := &fakeReconcileEnv{
		source: &fakeReconcileDB{columns: map[string][]columnMetadata{"orders": cols}, counts: map[string]int64{"orders": 3}},
		target: &fakeReconcileDB{columns: map[string][]columnMetadata{"orders": targetCols}, counts: map[string]int64{"orders": 5}},
	}
	s := env.server()
	s.reconcileTargetOpener = func(context.Context, *pipeline.Spec) (*reconcileSide, error) {
		return &reconcileSide{info: reconcileSideInfo{Role: "target", Dialect: reconcileDialectClickHouse, Database: "db"}, queryFn: func(_ context.Context, query string, keys []string) ([][]string, error) {
			if len(keys) == 2 && keys[0] == "engine" {
				return [][]string{{"ReplacingMergeTree", "ReplacingMergeTree(_version, _is_deleted) ORDER BY id"}}, nil
			}
			if strings.Contains(query, " FINAL ") && strings.Contains(query, "_is_deleted") && strings.Contains(query, "optimize_move_to_prewhere=0") {
				return [][]string{{"3"}}, nil
			}
			return [][]string{{"5"}}, nil
		}}, nil
	}
	spec := reconcileCurrentTestSpec()
	spec.Sink = pipeline.SinkSpec{Type: "clickhouse", Config: map[string]any{"table": "orders", "version_mode": "source_order"}}
	deep := false
	report, err := s.RunPipelineReconcile(context.Background(), "p1", spec, reconcileRequest{Deep: &deep})
	if err != nil || report.Verdict != reconcileVerdictMatch || report.Tables[0].TargetRows != 3 {
		t.Fatalf("physical version rows/tombstones counted: report=%+v err=%v", report, err)
	}
}

func TestReconcileClickHouseAllReadsUseOneCurrentView(t *testing.T) {
	sourceColumns := []columnMetadata{{Name: "ID", DataType: "bigint"}, {Name: "note", DataType: "varchar(100)", Nullable: true}}
	targetColumns := []columnMetadata{{Name: "id", DataType: "Int64"}, {Name: "note", DataType: "Nullable(String)"}, {Name: "_version", DataType: "UInt64"}, {Name: "_is_deleted", DataType: "UInt8"}}
	env := &fakeReconcileEnv{
		source: &fakeReconcileDB{columns: map[string][]columnMetadata{"orders": sourceColumns}, pk: map[string][]string{"orders": {"ID"}}, counts: map[string]int64{"orders": 3}, digests: map[string]string{"orders": "100"}, buckets: map[string]map[int][2]string{"orders": {0: {"3", "100"}}}, rows: map[string][][2]string{"orders": {{"1", "a"}, {"2", "b"}, {"3", "c"}}}},
		target: &fakeReconcileDB{columns: map[string][]columnMetadata{"orders": targetColumns}},
	}
	s := env.server()
	var reads []string
	s.reconcileTargetOpener = func(context.Context, *pipeline.Spec) (*reconcileSide, error) {
		return &reconcileSide{info: reconcileSideInfo{Role: "target", Dialect: reconcileDialectClickHouse, Database: "db"}, queryFn: func(_ context.Context, query string, keys []string) ([][]string, error) {
			if keys[0] == "engine" {
				return [][]string{{"ReplacingMergeTree", "ReplacingMergeTree(_version, _is_deleted) ORDER BY id"}}, nil
			}
			reads = append(reads, query)
			if !strings.Contains(query, " FINAL WHERE `_is_deleted`=0 SETTINGS optimize_move_to_prewhere=0") {
				return nil, fmt.Errorf("read bypassed current state: %s", query)
			}
			switch {
			case len(keys) == 1:
				return [][]string{{"3"}}, nil
			case keys[0] == "rows":
				return [][]string{{"3", "200"}}, nil
			case keys[0] == "bucket":
				return [][]string{{"0", "3", "200"}}, nil
			case keys[0] == "key":
				if !strings.Contains(query, "`_reconcile_rows`.`id`") {
					return nil, fmt.Errorf("target primary key spelling was not mapped")
				}
				return [][]string{{"1", "changed"}, {"2", "b"}, {"3", "c"}}, nil
			}
			return nil, fmt.Errorf("unexpected read")
		}}, nil
	}
	spec := reconcileCurrentTestSpec()
	spec.Sink = pipeline.SinkSpec{Type: "clickhouse", Config: map[string]any{"table": "orders", "version_mode": "source_order"}}
	report, err := s.RunPipelineReconcile(context.Background(), "p1", spec, reconcileRequest{SampleRows: 10})
	if err != nil {
		t.Fatal(err)
	}
	row := report.Tables[0]
	if report.Verdict != reconcileVerdictContentDiff || len(reads) != 4 || len(row.RowDiffs) != 1 || row.RowDiffs[0].Key != "1" || row.RowDiffs[0].Kind != reconcileRowDiffValueMismatch {
		t.Fatalf("current-view localisation failed: reads=%d row=%+v", len(reads), row)
	}
	if !row.ContentCompared || row.DigestMethod != reconcileScalarMethod || row.DigestEncoding != reconcileScalarEncoding || row.ComparisonScope != "full_table_digest" || row.TargetReadMode != "final_live_rows" {
		t.Fatalf("comparison scope/method missing: %+v", row)
	}
}

func TestReconcileScalarSupportedRangeIsExplicit(t *testing.T) {
	for _, tc := range []struct {
		source, target string
		supported      bool
	}{
		{"bigint unsigned", "UInt64", true}, {"int", "Nullable(Int32)", true},
		{"varchar(100)", "Nullable(String)", true}, {"text", "LowCardinality(String)", true},
		{"decimal(12,2)", "Decimal(12, 2)", true}, {"date", "Date", true},
		{"datetime(6)", "DateTime64(6,'UTC')", true}, {"datetime", "DateTime64(3)", true},
		{"datetime(6)", "DateTime64(3,'UTC')", false}, {"datetime", "DateTime64(3,'Asia/Shanghai')", false},
		{"decimal(12,2)", "Decimal(12,3)", false}, {"decimal(65,2)", "Decimal(65,2)", false},
		{"json", "String", false}, {"blob", "String", false}, {"double", "Float64", false},
		{"timestamp", "DateTime64(3)", false}, {"varchar(10)", "FixedString(10)", false}, {"", "String", false},
	} {
		t.Run(tc.source+"->"+tc.target, func(t *testing.T) {
			src, tgt, _, unsupported := reconcileScalarPlans([]columnMetadata{{Name: "value", DataType: tc.source}}, []columnMetadata{{Name: "Value", DataType: tc.target}}, []string{"value"}, []string{"Value"})
			if (unsupported == "") != tc.supported {
				t.Fatalf("supported=%v: %s", tc.supported, unsupported)
			}
			if tc.supported && (src == nil || tgt == nil || !strings.Contains(src.encoded, "CHARACTER SET utf8mb4") && tc.source != "date" && !strings.HasPrefix(tc.source, "datetime")) {
				t.Fatalf("missing deterministic scalar projection")
			}
		})
	}
}

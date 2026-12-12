package server

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/pipeline"
	"github.com/a8851625/openetl-go/internal/etl/source"
)

type multiPreflightSink struct {
	schemaPreflightSink
	exists   bool
	keyError error
}

type multiPreflightBadContract struct{ multiPreflightSink }

func (*multiPreflightBadContract) ValidateTargetContract(context.Context) error {
	return errors.New("Memory requires ReplacingMergeTree")
}

func TestMultiTableCDCPreflightBlocksBadTargetBeforeRollout(t *testing.T) {
	spec, sources := multiPreflightFixture()
	spec.Source.Type = "mysql_cdc"
	for i := range sources {
		sources[i].Snapshot.Kind = "none" // CDC-only, not missing snapshot coverage.
	}
	previousSource, previousSink := describeMultiTablePreflightSources, buildMultiTablePreflightSink
	t.Cleanup(func() {
		describeMultiTablePreflightSources = previousSource
		buildMultiTablePreflightSink = previousSink
	})
	describeMultiTablePreflightSources = func(context.Context, *pipeline.Spec) ([]multiTablePreflightSource, error) { return sources, nil }
	buildMultiTablePreflightSink = func(_ string, cfg map[string]any) (core.Sink, error) {
		if cfg["table"] == "users_synced" {
			return &multiPreflightBadContract{}, nil
		}
		return &multiPreflightSink{exists: true}, nil
	}
	result := &PreflightResult{Passed: true}
	if !(&Server{}).checkMultiTablePreflight(context.Background(), spec, result) || result.Passed || len(result.Tables) != 2 {
		t.Fatalf("bad CDC target accepted: %#v", result)
	}
	if result.Tables[0].Status != "passed" || result.Tables[1].Status != "blocked" ||
		!preflightIssuesContain(result, "sink-target-contract") || preflightIssuesContain(result, "snapshot-table-key") {
		t.Fatalf("wrong per-table CDC result: %#v", result.Tables)
	}
}

func TestMultiTableCDCReaderDerivesCompositeKeysWithoutSnapshotProbe(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	spec, _ := multiPreflightFixture()
	spec.Source.Type = "mysql_cdc"
	spec.Source.Config["database"] = "app"
	for _, table := range []string{"orders", "users"} {
		mock.ExpectQuery("SELECT column_name, column_type, is_nullable, column_key").WithArgs("app", table).
			WillReturnRows(sqlmock.NewRows([]string{"column_name", "column_type", "is_nullable", "column_key"}).
				AddRow("tenant_id", "bigint", "NO", "PRI").AddRow(table+"_id", "varchar(100)", "NO", "PRI"))
		mock.ExpectQuery("SELECT \\* FROM `app`.`" + table + "` LIMIT 0").WillReturnRows(sqlmock.NewRows([]string{"tenant_id", table + "_id"}))
	}
	rows, err := readMultiTablePreflightSourcesDB(context.Background(), db, spec)
	if err != nil || len(rows) != 2 {
		t.Fatalf("rows=%#v err=%v", rows, err)
	}
	for _, row := range rows {
		if len(row.Issues) != 0 || row.Snapshot.Kind != "none" || !reflect.DeepEqual(row.Snapshot.Key, []string{"tenant_id", row.Schema.Table + "_id"}) {
			t.Fatalf("CDC identity unexpectedly used snapshot traversal: %#v", row)
		}
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

type multiPreflightUnknown struct{}

func (multiPreflightUnknown) Error() string             { return "effective grants cannot be read" }
func (multiPreflightUnknown) PreflightUnverified() bool { return true }

func (s *multiPreflightSink) ValidatePreflightTable(context.Context, []string) (bool, error) {
	return s.exists, s.keyError
}

func multiPreflightFixture() (*pipeline.Spec, []multiTablePreflightSource) {
	spec := multiTablePreflightSpec("clickhouse", map[string]any{"database": "analytics", "table_template": "{table}_synced", "pk_columns_from_metadata": true, "auto_create": true})
	spec.Source.Type = "mysql_snapshot_cdc"
	var tables []multiTablePreflightSource
	for _, name := range []string{"orders", "users"} {
		key := name + "_id"
		tables = append(tables, multiTablePreflightSource{Schema: mysqlPreflightTableSchema{Database: "app", Table: name, Columns: []mysqlPreflightColumn{{ColumnInfo: core.ColumnInfo{Name: key, DataType: "bigint"}, Primary: true}, {ColumnInfo: core.ColumnInfo{Name: "note", DataType: "varchar(120)", Nullable: true}}}}, Snapshot: source.SnapshotTableCoverage{Table: name, Kind: "numeric", Key: []string{key}}})
	}
	spec.Source.Config["tables"] = []string{"orders", "users"}
	return spec, tables
}

func TestMultiTablePreflightConcreteTargetsKeysAndDDL(t *testing.T) {
	spec, sources := multiPreflightFixture()
	spec.Sink.Config["table"] = "unused_fixed" // template wins at runtime
	spec.Sink.Config["optimize_interval_sec"] = 1
	previousSource, previousSink := describeMultiTablePreflightSources, buildMultiTablePreflightSink
	t.Cleanup(func() {
		describeMultiTablePreflightSources = previousSource
		buildMultiTablePreflightSink = previousSink
	})
	describeMultiTablePreflightSources = func(context.Context, *pipeline.Spec) ([]multiTablePreflightSource, error) { return sources, nil }
	var probes []string
	buildMultiTablePreflightSink = func(_ string, cfg map[string]any) (core.Sink, error) {
		if cfg["table_template"] != nil || cfg["optimize_interval_sec"] != 0 || cfg["pk_columns_from_metadata"] != false {
			t.Fatalf("unsafe probe: %#v", cfg)
		}
		name := cfg["table"].(string)
		probes = append(probes, name)
		if !reflect.DeepEqual(cfg["pk_columns"], []string{strings.TrimSuffix(name, "_synced") + "_id"}) {
			t.Fatalf("wrong per-table keys: %#v", cfg["pk_columns"])
		}
		return &multiPreflightSink{}, nil
	}
	result := &PreflightResult{Passed: true}
	if !(&Server{}).checkMultiTablePreflight(context.Background(), spec, result) || !result.Passed || len(result.Tables) != 2 {
		t.Fatalf("%#v", result)
	}
	for _, row := range result.Tables {
		if row.Status != "passed" || row.SchemaStatus != "auto_create" || row.DDLPreview == nil || !strings.Contains(row.DDLPreview.Statements[0], "Nullable(String)") || !strings.Contains(row.DDLPreview.Statements[0], row.SinkKeys[0]) {
			t.Fatalf("row=%#v", row)
		}
	}
	if len(probes) != 2 || spec.Sink.Config["table"] != "unused_fixed" || spec.Sink.Config["optimize_interval_sec"] != 1 {
		t.Fatal("spec mutated or tables skipped")
	}
}

func TestMultiTablePreflightNegativeAndUnknownRemainPerTable(t *testing.T) {
	for _, tc := range []string{"collision", "missing key", "sink unreachable", "incompatible", "source unreadable", "advanced", "row hash", "nullable key", "unknown permissions"} {
		t.Run(tc, func(t *testing.T) {
			spec, sources := multiPreflightFixture()
			previousSource, previousSink := describeMultiTablePreflightSources, buildMultiTablePreflightSink
			t.Cleanup(func() {
				describeMultiTablePreflightSources = previousSource
				buildMultiTablePreflightSink = previousSink
			})
			sink := &multiPreflightSink{}
			wantStatus, wantPass := "blocked", false
			switch tc {
			case "collision":
				spec.Sink.Config["table_template"] = "one_target"
			case "missing key":
				sources[0].Snapshot = source.SnapshotTableCoverage{Kind: "none"}
			case "sink unreachable":
				sink.openErr = errors.New("connection refused")
				wantStatus, wantPass = "unknown", true
			case "incompatible":
				sink.keyError = errors.New("wrong ORDER BY")
			case "source unreadable":
				sources[0].Schema.Columns = nil
				sources[0].Issues = []PreflightIssue{{Level: "error", Check: "source-table-read", Message: "SELECT denied"}}
			case "advanced":
				spec.Transforms = []pipeline.TransformSpec{{Type: "filter"}}
				wantStatus, wantPass = "unknown", true
			case "row hash":
				sources[0].Snapshot = source.SnapshotTableCoverage{Kind: "row_hash", Key: []string{source.SnapshotRowHashColumn}}
				wantStatus, wantPass = "unknown", true
			case "nullable key":
				sources[0].Schema.Columns[0].Nullable = true
			case "unknown permissions":
				sink.keyError = multiPreflightUnknown{}
				wantStatus, wantPass = "unknown", true
			}
			describeMultiTablePreflightSources = func(context.Context, *pipeline.Spec) ([]multiTablePreflightSource, error) { return sources, nil }
			buildMultiTablePreflightSink = func(string, map[string]any) (core.Sink, error) { return sink, nil }
			result := &PreflightResult{Passed: true}
			(&Server{}).checkMultiTablePreflight(context.Background(), spec, result)
			if result.Passed != wantPass || result.Tables[0].Status != wantStatus || len(result.Tables) != 2 {
				t.Fatalf("result=%#v rows=%#v", result, result.Tables)
			}
			if tc == "sink unreachable" && !preflightIssuesContain(result, "sink-reachable") {
				t.Fatal("generic outage warning lost")
			}
		})
	}
}

func TestMultiTablePreflightReaderDoesNotMistakeMetadataForSelectGrants(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	spec, _ := multiPreflightFixture()
	spec.Source.Config["database"] = "app"
	mock.ExpectQuery("SELECT column_name, column_type, is_nullable, column_key").WithArgs("app", "orders").WillReturnRows(sqlmock.NewRows([]string{"column_name", "column_type", "is_nullable", "column_key"}).AddRow("orders_id", "bigint", "NO", "PRI"))
	mock.ExpectQuery("SELECT \\* FROM `app`.`orders` LIMIT 0").WillReturnError(errors.New("SELECT command denied"))
	mock.ExpectQuery("SELECT column_name, column_type, is_nullable, column_key").WithArgs("app", "users").WillReturnRows(sqlmock.NewRows([]string{"column_name", "column_type", "is_nullable", "column_key"}))
	rows, err := readMultiTablePreflightSourcesDB(context.Background(), db, spec)
	if err != nil || len(rows) != 2 || len(rows[0].Issues) != 1 || !strings.Contains(rows[0].Issues[0].Message, "denied") || len(rows[1].Issues) != 1 {
		t.Fatalf("rows=%#v err=%v", rows, err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

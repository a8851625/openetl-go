package sink

import (
	"regexp"
	"strings"
	"sync"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/a8851625/openetl-go/internal/etl/core"
)

func TestClickHouseAutoCreatePreservesSourceNullability(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s, err := NewClickHouseSink(map[string]any{
		"database": "analytics", "protocol": "http", "auto_create": true,
		"pk_columns": []any{"id"}, "delete_column": "_is_deleted",
	})
	if err != nil {
		t.Fatal(err)
	}
	s.httpConn = db
	var consumer core.SourceSchemaConsumer = s
	consumer.SetSourceSchema(core.SchemaInfo{Columns: []core.ColumnInfo{
		{Name: "id", DataType: "bigint"},
		{Name: "note", DataType: "varchar(120)", Nullable: true},
	}})
	// The first row is non-NULL: looking only at its sample caused data loss.
	records := []core.Record{
		{Data: map[string]any{"id": uint64(1), "note": "hello"}},
		{Data: map[string]any{"id": uint64(2), "note": nil}},
	}
	ddl := "CREATE TABLE IF NOT EXISTS `analytics`.`orders` (`id` Int64,`note` Nullable(String),`_version` UInt64,`_is_deleted` UInt8) ENGINE = ReplacingMergeTree(`_version`, `_is_deleted`) ORDER BY (`id`)"
	mock.ExpectExec(regexp.QuoteMeta(ddl)).WillReturnResult(sqlmock.NewResult(0, 0))
	if err := s.createTable(t.Context(), "orders", records); err != nil {
		t.Fatal(err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestClickHouseAddColumnPreservesSourceNullability(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s, err := NewClickHouseSink(map[string]any{
		"database": "analytics", "protocol": "http", "version_mode": "append",
		"schema_drift": "add_columns",
	})
	if err != nil {
		t.Fatal(err)
	}
	s.httpConn = db
	s.schemas["orders"] = []clickhouseColumn{{Name: "id", Type: "UInt64"}}
	s.engineCache["orders"] = "MergeTree"
	s.SetSourceSchema(core.SchemaInfo{Columns: []core.ColumnInfo{
		{Name: "note", DataType: "varchar(120)", Nullable: true},
	}})
	mock.ExpectExec(regexp.QuoteMeta("ALTER TABLE `analytics`.`orders` ADD COLUMN IF NOT EXISTS `note` Nullable(String)")).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery("SELECT name, type, default_kind").WithArgs("analytics", "orders").
		WillReturnRows(sqlmock.NewRows([]string{"name", "type", "default_kind"}).
			AddRow("id", "UInt64", "").AddRow("note", "Nullable(String)", ""))
	_, err = s.ensureColumns(t.Context(), "orders", []core.Record{{
		Data:     map[string]any{"id": uint64(1), "note": "hello"},
		Metadata: core.Metadata{ColumnTypes: map[string]string{"note": "varchar(120)"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestClickHouseSourceSchemaKeepsRecordTypePriority(t *testing.T) {
	s := &ClickHouseSink{}
	schema := core.SchemaInfo{Columns: []core.ColumnInfo{
		{Name: "Request_ID", DataType: "varchar(120)", Nullable: true},
		{Name: "id", DataType: "bigint"},
	}}
	s.SetSourceSchema(schema)
	schema.Columns[0].Nullable = false // consumer owns an immutable copy
	if got := s.resolveColumnDDL("request_id", "abc", ""); got != "Nullable(String)" {
		t.Fatalf("source type/nullability = %s", got)
	}
	if got := s.resolveColumnDDL("request_id", int64(7), "bigint"); got != "Nullable(Int64)" {
		t.Fatalf("record type priority = %s", got)
	}
	if got := s.resolveColumnDDL("id", int64(1), ""); got != "Int64" {
		t.Fatalf("primary key type = %s", got)
	}
	if got := s.resolveColumnDDL("unknown", "abc", "varchar(120)"); got != "String" {
		t.Fatalf("schema-unknown fallback = %s", got)
	}
}

func TestClickHouseRoutedSourceSchemaDoesNotMixTablesOrBorrowUnknownNullability(t *testing.T) {
	s := &ClickHouseSink{}
	schemas := map[string][]core.ColumnInfo{
		"business.orders": {{Name: "note", DataType: "varchar(64)", Nullable: true}},
		"business.users":  {{Name: "note", DataType: "bigint"}},
	}
	var consumer core.SourceTableSchemaConsumer = s
	consumer.SetSourceTableSchemas(schemas)
	schemas["business.orders"][0].Nullable = false
	for _, check := range []struct {
		database, table string
		value           any
		want            string
	}{
		{"business", "orders", "hello", "Nullable(String)"},
		{"business", "users", int64(7), "Int64"},
		{"business", "business.orders", "hello", "Nullable(String)"},
		{"other", "orders", "hello", "String"},
	} {
		record := core.Record{Metadata: core.Metadata{Database: check.database, Table: check.table}}
		if got := s.resolveRecordColumnDDL(record, "note", check.value, ""); got != check.want {
			t.Fatalf("%s.%s type = %q, want %q", check.database, check.table, got, check.want)
		}
	}
}

func TestClickHouseRoutedSourceSchemaConcurrentPublication(t *testing.T) {
	s := &ClickHouseSink{}
	schemas := map[string][]core.ColumnInfo{"business.orders": {{Name: "note", DataType: "varchar(64)", Nullable: true}}}
	var workers sync.WaitGroup
	for i := 0; i < 4; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for j := 0; j < 200; j++ {
				s.SetSourceTableSchemas(schemas)
				if got := s.resolveRecordColumnDDL(core.Record{Metadata: core.Metadata{Database: "business", Table: "orders"}}, "note", "hello", ""); got != "Nullable(String)" {
					t.Errorf("published routed type=%s", got)
				}
			}
		}()
	}
	workers.Wait()
}

func TestClickHouseMultiTableAutoCreateUsesDeclaredNullabilityBeforeFirstNull(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s, err := NewClickHouseSink(map[string]any{"database": "analytics", "protocol": "http", "auto_create": true, "pk_columns_from_metadata": true})
	if err != nil {
		t.Fatal(err)
	}
	s.httpConn = db
	s.pkByTable = map[string][]string{"orders_synced": {"order_id"}}
	s.SetSourceTableSchemas(map[string][]core.ColumnInfo{
		"business.orders": {{Name: "order_id", DataType: "bigint"}, {Name: "note", DataType: "varchar(64)", Nullable: true}},
		"business.users":  {{Name: "note", DataType: "bigint"}},
	})
	ddl := "CREATE TABLE IF NOT EXISTS `analytics`.`orders_synced` (`note` Nullable(String),`order_id` Int64,`_version` UInt64,`_is_deleted` UInt8) ENGINE = ReplacingMergeTree(`_version`, `_is_deleted`) ORDER BY (`order_id`)"
	mock.ExpectExec(regexp.QuoteMeta(ddl)).WillReturnResult(sqlmock.NewResult(0, 0))
	records := []core.Record{{Data: map[string]any{"order_id": int64(1), "note": "first non-null row"}, Metadata: core.Metadata{Database: "business", Table: "orders"}}}
	if err := s.createTable(t.Context(), "orders_synced", records); err != nil {
		t.Fatal(err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestClickHouseNullAndEmptyStringRemainDistinct(t *testing.T) {
	s := &ClickHouseSink{versionMode: clickHouseVersionModeAppend}
	for _, httpValue := range []bool{false, true} {
		for _, typ := range []string{"Nullable(String)", "LowCardinality(Nullable(String))"} {
			null, err := s.clickHouseColumnValue(core.Record{Data: map[string]any{"note": nil}}, clickhouseColumn{Name: "note", Type: typ}, httpValue)
			if err != nil || null != nil {
				t.Fatalf("NULL (%s, http=%v) = %v, %v", typ, httpValue, null, err)
			}
		}
		for _, typ := range []string{"String", "Nullable(String)"} {
			empty, err := s.clickHouseColumnValue(core.Record{Data: map[string]any{"note": ""}}, clickhouseColumn{Name: "note", Type: typ}, httpValue)
			if err != nil || empty != "" {
				t.Fatalf("empty string (%s, http=%v) = %v, %v", typ, httpValue, empty, err)
			}
		}
		for _, typ := range []string{"String", "Int64", "LowCardinality(String)", "Array(Nullable(String))"} {
			_, err := s.clickHouseColumnValue(core.Record{Data: map[string]any{"note": nil}}, clickhouseColumn{Name: "note", Type: typ}, httpValue)
			if err == nil || !strings.Contains(err.Error(), "cannot preserve source NULL") {
				t.Fatalf("non-nullable NULL (%s, http=%v) error = %v", typ, httpValue, err)
			}
			if httpValue {
				err = classifyClickHouseWriteError(err)
			}
			if core.ClassifyError(err) != core.ErrorClassSchema || core.IsRetryableError(err) {
				t.Fatalf("non-nullable NULL (%s, http=%v) must remain non-retryable schema: %v", typ, httpValue, err)
			}
		}
		// A missing field in a sparse tombstone keeps its existing behavior.
		if _, err := s.clickHouseColumnValue(core.Record{Data: map[string]any{}}, clickhouseColumn{Name: "note", Type: "String"}, httpValue); err != nil {
			t.Fatalf("missing field: %v", err)
		}
	}
}

func TestClickHouseSourceSchemaConcurrentPublication(t *testing.T) {
	s := &ClickHouseSink{}
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				s.SetSourceSchema(core.SchemaInfo{Columns: []core.ColumnInfo{{Name: "note", DataType: "varchar(120)", Nullable: true}}})
				if got := s.resolveColumnDDL("note", "hello", ""); got != "Nullable(String)" {
					t.Errorf("column type = %s", got)
				}
			}
		}()
	}
	wg.Wait()
}

func TestClickHouseDirectNullabilityPreflightUsesExistingTargetTypes(t *testing.T) {
	for _, typ := range []string{"String", "Nullable(String)", "LowCardinality(Nullable(String))"} {
		t.Run(typ, func(t *testing.T) {
			s := &ClickHouseSink{database: "analytics", table: "orders", schemas: map[string][]clickhouseColumn{
				"orders": {{Name: "id", Type: "Int64"}, {Name: "note", Type: typ}},
			}}
			schema := core.SchemaInfo{Columns: []core.ColumnInfo{{Name: "id", DataType: "bigint"}, {Name: "note", DataType: "varchar(100)", Nullable: true}}}
			err := s.ValidateSourceNullability(t.Context(), schema)
			if typ == "String" {
				if err == nil || !strings.Contains(err.Error(), "cannot preserve source NULL") || !strings.Contains(err.Error(), "note") {
					t.Fatalf("error = %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			schema.Columns[1].Nullable = false
			if err := s.ValidateSourceNullability(t.Context(), schema); err != nil {
				t.Fatalf("non-nullable source rejected: %v", err)
			}
		})
	}
}

//go:build integration

package sink

import (
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/core"
)

func TestClickHouseSourceNullabilityIntegration(t *testing.T) {
	host := os.Getenv("CLICKHOUSE_HOST")
	if host == "" {
		t.Skip("CLICKHOUSE_HOST not set; requires real native and HTTP ClickHouse endpoints")
	}
	for _, protocol := range []string{"native", "http"} {
		t.Run(protocol, func(t *testing.T) {
			port, portKey := 9000, "CLICKHOUSE_NATIVE_PORT"
			if protocol == "http" {
				port, portKey = 8123, "CLICKHOUSE_HTTP_PORT"
			}
			if value := os.Getenv(portKey); value != "" {
				var err error
				port, err = strconv.Atoi(value)
				if err != nil {
					t.Fatal(err)
				}
			}
			table := fmt.Sprintf("it10_null_%s_%d", protocol, time.Now().UnixNano())
			s, err := NewClickHouseSink(map[string]any{
				"host": host, "port": port, "protocol": protocol,
				"user": envDefault("CLICKHOUSE_USER", "default"), "password": os.Getenv("CLICKHOUSE_PASSWORD"),
				"database": envDefault("CLICKHOUSE_DATABASE", "default"), "table": table,
				"auto_create": true, "version_mode": "append", "pk_columns": []any{"id"},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Open(t.Context()); err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			defer func() {
				if err := s.execContext(t.Context(), "DROP TABLE IF EXISTS "+quoteIdent(s.database)+"."+quoteIdent(table)); err != nil {
					t.Errorf("owned table cleanup: %v", err)
				}
			}()
			s.SetSourceSchema(core.SchemaInfo{Columns: []core.ColumnInfo{
				{Name: "id", DataType: "bigint"}, {Name: "note", DataType: "varchar(120)", Nullable: true},
			}})
			records := []core.Record{
				{Operation: core.OpInsert, Data: map[string]any{"id": int64(1), "note": "nonempty"}},
				{Operation: core.OpInsert, Data: map[string]any{"id": int64(2), "note": nil}},
				{Operation: core.OpInsert, Data: map[string]any{"id": int64(3), "note": ""}},
			}
			if err := s.Write(t.Context(), records); err != nil {
				t.Fatal(err)
			}
			var total, nulls, empty, nonempty uint64
			query := "SELECT count(), countIf(isNull(note)), countIf(note=''), countIf(note='nonempty') FROM " + quoteIdent(s.database) + "." + quoteIdent(table)
			if err := s.queryRowContext(t.Context(), query).Scan(&total, &nulls, &empty, &nonempty); err != nil {
				t.Fatal(err)
			}
			if total != 3 || nulls != 1 || empty != 1 || nonempty != 1 {
				t.Fatalf("rows=%d NULL=%d empty=%d nonempty=%d; want 3/1/1/1", total, nulls, empty, nonempty)
			}
			t.Logf("%s real ClickHouse rows=%d NULL=%d empty=%d nonempty=%d", protocol, total, nulls, empty, nonempty)
		})
	}
}

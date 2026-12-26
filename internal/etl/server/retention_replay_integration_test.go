//go:build integration

package server

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/pipeline"
	"github.com/a8851625/openetl-go/internal/etl/registry"
	"github.com/a8851625/openetl-go/internal/etl/storage"
	"github.com/google/uuid"
)

func retentionEnvPort(t *testing.T, key string, fallback int) int {
	t.Helper()
	if raw := os.Getenv(key); raw != "" {
		port, err := strconv.Atoi(raw)
		if err != nil {
			t.Fatal(err)
		}
		return port
	}
	return fallback
}

func retentionCHQuery(t *testing.T, query string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost,
		fmt.Sprintf("http://%s:%d/", os.Getenv("CLICKHOUSE_HOST"), retentionEnvPort(t, "CLICKHOUSE_HTTP_PORT", 8123)), strings.NewReader(query))
	if err != nil {
		t.Fatal(err)
	}
	user := os.Getenv("CLICKHOUSE_USER")
	if user == "" {
		user = "default"
	}
	request.SetBasicAuth(user, os.Getenv("CLICKHOUSE_PASSWORD"))
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil || response.StatusCode != http.StatusOK {
		t.Fatalf("ClickHouse fixture query status=%d err=%v body=%s", response.StatusCode, err, body)
	}
	return strings.TrimSpace(string(body))
}

func retentionRealSink(t *testing.T, spec pipeline.SinkSpec) core.Sink {
	t.Helper()
	config := make(map[string]any)
	for k, v := range spec.Config {
		config[k] = v
	}
	if spec.Type == "mysql" {
		config["password"] = os.Getenv("MYSQL_PASSWORD")
	}
	if spec.Type == "clickhouse" {
		config["password"] = os.Getenv("CLICKHOUSE_PASSWORD")
	}
	s, err := registry.BuildSink(spec.Type, config)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Open(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

// The source is deterministic; the sinks and all three SQL metadata stores
// are real. Existing tagged connector/candidate paths certify live CDC.
func TestRetentionReplaySQLSinksIntegration(t *testing.T) {
	for _, backend := range []string{"sqlite", "mysql", "postgres"} {
		for _, mode := range []string{"mysql-upsert", "ch-native", "ch-http", "ch-append"} {
			t.Run(backend+"/"+mode, func(t *testing.T) {
				if mode == "mysql-upsert" && os.Getenv("MYSQL_DSN") == "" {
					t.Skip("MYSQL_DSN not set; real MySQL sink not executed")
				}
				if mode != "mysql-upsert" && os.Getenv("CLICKHOUSE_HOST") == "" {
					t.Skip("CLICKHOUSE_HOST not set; real ClickHouse sink not executed")
				}
				dir := t.TempDir()
				store := retentionTestStore(t, backend, dir)
				defer store.Close()
				table := "retention_" + strings.ReplaceAll(uuid.NewString(), "-", "")
				cfg := replayProcessConfig{Backend: backend, Dir: dir, Job: uuid.NewString()}
				var mysqlDB *sql.DB
				if mode == "mysql-upsert" {
					var err error
					mysqlDB, err = sql.Open("mysql", os.Getenv("MYSQL_DSN"))
					if err != nil {
						t.Fatal(err)
					}
					defer mysqlDB.Close()
					_, err = mysqlDB.Exec("CREATE TABLE " + table + " (id BIGINT PRIMARY KEY, version BIGINT NOT NULL, value VARCHAR(100) NOT NULL)")
					if err != nil {
						t.Fatal(err)
					}
					defer mysqlDB.Exec("DROP TABLE " + table)
					cfg.Sink = pipeline.SinkSpec{Type: "mysql", Config: map[string]any{"host": os.Getenv("MYSQL_HOST"),
						"port": retentionEnvPort(t, "MYSQL_PORT", 3306), "user": os.Getenv("MYSQL_USER"), "database": os.Getenv("MYSQL_DATABASE"),
						"table": table, "batch_mode": "upsert", "pk_columns": []any{"id"}}}
				} else {
					engine := "ReplacingMergeTree(_version,_is_deleted) ORDER BY id"
					columns := ", _version UInt64, _is_deleted UInt8"
					versionMode, protocol, port := "source_order", "native", retentionEnvPort(t, "CLICKHOUSE_NATIVE_PORT", 9000)
					if mode == "ch-http" || mode == "ch-append" {
						protocol, port = "http", retentionEnvPort(t, "CLICKHOUSE_HTTP_PORT", 8123)
					}
					if mode == "ch-append" {
						engine, columns, versionMode = "MergeTree ORDER BY id", "", "append"
					}
					retentionCHQuery(t, "CREATE TABLE default."+table+" (id Int64, version Int64, value String"+columns+") ENGINE="+engine)
					defer retentionCHQuery(t, "DROP TABLE IF EXISTS default."+table)
					cfg.Sink = pipeline.SinkSpec{Type: "clickhouse", Config: map[string]any{"host": os.Getenv("CLICKHOUSE_HOST"), "port": port,
						"user": os.Getenv("CLICKHOUSE_USER"), "database": "default", "table": table, "protocol": protocol,
						"version_mode": versionMode, "pk_columns": []any{"id"}}}
				}
				queryRows := func() string {
					t.Helper()
					if mysqlDB == nil {
						final := " FINAL"
						if mode == "ch-append" {
							final = ""
						}
						return retentionCHQuery(t, "SELECT id,version,value FROM default."+table+final+" WHERE id<=10 ORDER BY id,version,value FORMAT TSV")
					}
					rows, err := mysqlDB.Query("SELECT id,version,value FROM " + table + " WHERE id<=10 ORDER BY id")
					if err != nil {
						t.Fatal(err)
					}
					defer rows.Close()
					var out []string
					for rows.Next() {
						var id, version int
						var value string
						if err := rows.Scan(&id, &version, &value); err != nil {
							t.Fatal(err)
						}
						out = append(out, fmt.Sprintf("%d\t%d\t%s", id, version, value))
					}
					if err := rows.Err(); err != nil {
						t.Fatal(err)
					}
					return strings.Join(out, "\n")
				}
				var expected []string
				for id := 1; id <= 10; id++ {
					expected = append(expected, fmt.Sprintf("%d\t1\tv1-%d", id, id))
				}
				baseRows := strings.Join(expected, "\n")
				original := []byte(`{"offset":0}`)
				if err := store.SaveCheckpoint(context.Background(), &storage.CheckpointRecord{JobName: cfg.Job, Source: replayFixtureSourceType, Position: original}); err != nil {
					t.Fatal(err)
				}
				defer store.DeleteCheckpoint(context.Background(), cfg.Job)
				runReplayProcess(t, cfg, "run_crash", 0, false)
				cp, err := store.LoadCheckpoint(context.Background(), cfg.Job)
				if err != nil || cp == nil || string(cp.Position) != string(original) {
					t.Fatal("crash committed source checkpoint")
				}
				if got := queryRows(); got != baseRows {
					t.Fatalf("10 ACKed keys/versions/content before crash: %q", got)
				}
				runReplayProcess(t, cfg, "run", 0, false)
				if mode == "ch-append" {
					var doubled []string
					for _, row := range expected {
						doubled = append(doubled, row, row)
					}
					if got := queryRows(); got != strings.Join(doubled, "\n") {
						t.Fatalf("append did not expose 20 physical duplicates: %q", got)
					}
					t.Log("append: 10 ACKed records -> crash -> restart -> 20 physical rows with identical keys/versions/content")
				} else if got := queryRows(); got != baseRows {
					t.Fatalf("upsert/source_order restart changed key/version/content: %q", got)
				}

				// Reuse explicit DLQ success/failure/crash windows on the real
				// sink, before testing out-of-order business versions.
				testRetentionDLQWindows(t, store, cfg)
				s := retentionRealSink(t, cfg.Sink)
				if mode == "ch-append" {
					if err := s.Write(context.Background(), []core.Record{replayBusinessRecord(table, 2, 3, 30, core.OpDelete)}); err == nil {
						t.Fatal("append accepted mutable DELETE")
					}
					return
				}
				v2 := []core.Record{replayBusinessRecord(table, 1, 2, 20, core.OpUpdate)}
				if err := s.Write(context.Background(), v2); err != nil {
					t.Fatal(err)
				}
				v2Expected := append([]string{"1\t2\tv2-1"}, expected[1:]...)
				if got := queryRows(); got != strings.Join(v2Expected, "\n") {
					t.Fatalf("v2 update mismatch: %q", got)
				}
				newer := []core.Record{replayBusinessRecord(table, 1, 3, 30, core.OpUpdate), replayBusinessRecord(table, 2, 3, 31, core.OpDelete)}
				if err := s.Write(context.Background(), newer); err != nil {
					t.Fatal(err)
				}
				// A duplicate version must carry the same operation/content.
				if err := s.Write(context.Background(), newer); err != nil {
					t.Fatal(err)
				}
				newExpected := []string{"1\t3\tv3-1"}
				newExpected = append(newExpected, expected[2:]...)
				if got := queryRows(); got != strings.Join(newExpected, "\n") {
					t.Fatalf("newer/duplicate/tombstone mismatch: %q", got)
				}
				cpBefore, err := store.LoadCheckpoint(context.Background(), cfg.Job)
				if err != nil || cpBefore == nil {
					t.Fatalf("missing checkpoint before stale replay: %v", err)
				}
				for _, id := range []int{1, 2} {
					dlqID := retentionWriteDLQ(t, store, cfg.Job, replayBusinessRecord(table, id, 1, id-1, core.OpInsert))
					runReplayProcess(t, cfg, "replay", dlqID, false)
					item, err := store.GetDeadLetterByID(context.Background(), cfg.Job, dlqID)
					if err != nil || item != nil {
						t.Fatal("stale replay did not delete selected ID")
					}
				}
				cpAfter, err := store.LoadCheckpoint(context.Background(), cfg.Job)
				if err != nil || cpAfter == nil || string(cpBefore.Position) != string(cpAfter.Position) {
					t.Fatal("stale DLQ replay changed source checkpoint")
				}
				want := strings.Join(newExpected, "\n")
				if mode == "mysql-upsert" {
					want = baseRows
				}
				if got := queryRows(); got != want {
					t.Fatalf("delayed old replay boundary: got=%q want=%q", got, want)
				}
				if mode == "mysql-upsert" {
					t.Log("plain SQL upsert absorbs duplicates but stale replay overwrites v3 and revives deleted id=2 (documented boundary)")
				} else {
					t.Log("source_order: v3 wins; delayed v1 cannot overwrite id=1 or revive id=2; checkpoint unchanged")
				}
			})
		}
	}
}

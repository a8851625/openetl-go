//go:build integration

package pipeline

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/core"
	etlsink "github.com/a8851625/openetl-go/internal/etl/sink"
)

type delayedReceiptDLQ struct {
	captureDLQ
	failing bool
}

func (d *delayedReceiptDLQ) WriteDLQ(ctx context.Context, entry DLQEntry) error {
	if d.failing {
		return fmt.Errorf("injected DLQ backend outage")
	}
	return d.captureDLQ.WriteDLQ(ctx, entry)
}

func TestRunnerClickHouseReceiptRecoveryIntegration(t *testing.T) {
	host := os.Getenv("CLICKHOUSE_HOST")
	if host == "" {
		t.Skip("CLICKHOUSE_HOST not set; real native/HTTP ClickHouse required")
	}
	port := func(key string, fallback int) int {
		t.Helper()
		if raw := os.Getenv(key); raw != "" {
			value, err := strconv.Atoi(raw)
			if err != nil {
				t.Fatal(err)
			}
			return value
		}
		return fallback
	}
	user := os.Getenv("CLICKHOUSE_USER")
	if user == "" {
		user = "default"
	}
	query := func(t *testing.T, sql string) string {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, fmt.Sprintf("http://%s:%d/", host, port("CLICKHOUSE_HTTP_PORT", 8123)), strings.NewReader(sql))
		if err != nil {
			t.Fatal(err)
		}
		req.SetBasicAuth(user, os.Getenv("CLICKHOUSE_PASSWORD"))
		response, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		if err != nil || response.StatusCode != http.StatusOK {
			t.Fatalf("ClickHouse query status=%d body=%s err=%v", response.StatusCode, body, err)
		}
		return strings.TrimSpace(string(body))
	}
	for _, protocol := range []string{"native", "http"} {
		for _, bad := range []int{0, 1, 2} {
			for _, throttled := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s-bad-%d-multi-throttled-%v", protocol, bad, throttled), func(t *testing.T) {
					table := fmt.Sprintf("rr1_%s_%d_%d", protocol, bad, time.Now().UnixNano())
					query(t, fmt.Sprintf("CREATE TABLE default.%s (id Int64, note String, _version UInt64, _is_deleted UInt8) ENGINE=ReplacingMergeTree(_version,_is_deleted) ORDER BY id", table))
					t.Cleanup(func() { query(t, "DROP TABLE IF EXISTS default."+table) })
					from := "default." + table + " FINAL"
					if throttled {
						query(t, fmt.Sprintf("CREATE TABLE default.%s_users AS default.%s", table, table))
						t.Cleanup(func() { query(t, "DROP TABLE IF EXISTS default."+table+"_users") })
						from = "(SELECT * FROM default." + table + " FINAL UNION ALL SELECT * FROM default." + table + "_users FINAL)"
					}
					sinkPort := port("CLICKHOUSE_NATIVE_PORT", 9000)
					if protocol == "http" {
						sinkPort = port("CLICKHOUSE_HTTP_PORT", 8123)
					}
					config := map[string]any{
						"host": host, "port": sinkPort, "protocol": protocol, "database": "default", "table": table,
						"user": user, "password": os.Getenv("CLICKHOUSE_PASSWORD"), "version_mode": "source_order", "pk_columns": []any{"id"},
					}
					if throttled {
						config["table_template"] = "{table}"
					}
					s, err := etlsink.NewClickHouseSink(config)
					if err != nil {
						t.Fatal(err)
					}
					if err := s.Open(t.Context()); err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() {
						if err := s.Close(); err != nil {
							t.Error(err)
						}
					})
					store, dlq := newMemoryCPStore(), &delayedReceiptDLQ{failing: throttled && bad > 0}
					r := newCheckpointWriteBatchRunner(t, nil, store, dlq)
					r.retryConfig.MaxAttempts = 3
					r.retryConfig.InitialInterval = time.Millisecond
					r.sink = &SinkWriteHook{Sink: s, Hooks: &MetricsHooks{}}
					if throttled {
						r.checkpointInterval, r.lastCheckpointSave = time.Hour, time.Now()
					}
					records := checkpointTestBatch()
					for i := range records {
						records[i].Operation = core.OpInsert
						records[i].Metadata.Source = "kafka"
						records[i].Metadata.Partition = 1
						records[i].Metadata.Table = table
						if throttled && i == 1 {
							records[i].Metadata.Table = table + "_users"
						}
						records[i].Data["note"] = "value"
						if i+1 == bad {
							records[i].Data["note"] = nil
						}
					}
					r.writeBatch(t.Context(), records)
					if throttled {
						if checkpointSaved(t, store, r.spec.Name) {
							t.Fatal("checkpoint bypassed throttle or DLQ gap")
						}
						dlq.failing = false
						r.flushPendingDLQ()
						if !r.flushPendingCheckpoint(t.Context(), true) {
							t.Fatal("late DLQ recovery did not commit captured receipts")
						}
					}
					written := 1
					if bad == 0 {
						written = 2
					}
					env := requireReceiptCheckpoint(t, r, store, 2, written)
					if env.SinkCommit["native"].(map[string]any)["protocol"] != protocol {
						t.Fatalf("wrong receipt protocol: %#v", env.SinkCommit)
					}
					if got := query(t, "SELECT count() FROM "+from); got != strconv.Itoa(written) {
						t.Fatalf("target rows=%s want=%d", got, written)
					}
					if bad > 0 {
						if len(dlq.entries) != 1 || dlq.entries[0].ErrorClass != string(core.ErrorClassSchema) {
							t.Fatalf("NULL DLQ: %#v", dlq.entries)
						}
						if s.SinkMetrics().Errors != 2 { // batch reject + one isolated reject
							t.Fatalf("schema rejection retried: %#v", s.SinkMetrics())
						}
						// Repair only this owned fixture's target and replay the
						// failed original source version, then replay the whole range.
						query(t, "ALTER TABLE default."+table+" MODIFY COLUMN note Nullable(String)")
						if throttled {
							query(t, "ALTER TABLE default."+table+"_users MODIFY COLUMN note Nullable(String)")
						}
						if err := s.Close(); err != nil {
							t.Fatal(err)
						}
						s, err = etlsink.NewClickHouseSink(config)
						if err != nil {
							t.Fatal(err)
						}
						if err := s.Open(t.Context()); err != nil {
							t.Fatal(err)
						}
						if err := s.Write(t.Context(), []core.Record{dlq.entries[0].Record}); err != nil {
							t.Fatal(err)
						}
					}
					if err := s.Write(t.Context(), records); err != nil {
						t.Fatal(err)
					}
					if got := query(t, "SELECT count(),countIf(isNull(note)) FROM "+from); got != fmt.Sprintf("2\t%d", 2-written) {
						t.Fatalf("replay convergence/NULL: %q", got)
					}
					t.Logf("%s source=2 written=%d DLQ=%d checkpoint=2; replay FINAL=2; NULL preserved; schema failures not retried", protocol, written, 2-written)
				})
			}
		}
	}
}

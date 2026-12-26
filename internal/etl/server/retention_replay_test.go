package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/alert"
	"github.com/a8851625/openetl-go/internal/etl/checkpoint"
	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/pipeline"
	"github.com/a8851625/openetl-go/internal/etl/registry"
	"github.com/a8851625/openetl-go/internal/etl/storage"
	"github.com/a8851625/openetl-go/internal/etl/storage/mysql"
	"github.com/a8851625/openetl-go/internal/etl/storage/postgres"
	"github.com/a8851625/openetl-go/internal/etl/storage/sqlite"
	"github.com/google/uuid"
)

const replayFixtureSourceType = "test_retention_replay_events"
const replayFailingSinkType = "test_retention_replay_failing_sink"
const replayCrashExit = 86

// A deterministic source fixture isolates the sink ACK/SQL checkpoint window.
// Kafka-shaped positions are stable across processes; this does not certify a
// live broker/binlog source. Real file/log-source behavior is tested separately.
type replayEventSource struct{ table string }
type replayEventReader struct {
	index int
	table string
}

// Force the shipped runner's durable-DLQ fallback without live services.
type replayFailingSink struct{}

func (replayFailingSink) Name() string               { return replayFailingSinkType }
func (replayFailingSink) Open(context.Context) error { return nil }
func (replayFailingSink) Close() error               { return nil }
func (replayFailingSink) Write(context.Context, []core.Record) error {
	return errors.New("controlled sink write failure")
}

func init() {
	registry.RegisterSource(replayFixtureSourceType, func(config map[string]any) (core.Source, error) {
		table, _ := config["table"].(string)
		return replayEventSource{table: table}, nil
	})
	registry.RegisterSink(replayFailingSinkType, func(map[string]any) (core.Sink, error) { return replayFailingSink{}, nil })
}
func (replayEventSource) Name() string { return replayFixtureSourceType }
func (s replayEventSource) Open(_ context.Context, cp *core.Checkpoint) (core.RecordReader, error) {
	r := &replayEventReader{table: s.table}
	if cp != nil {
		var pos struct {
			Offset int `json:"offset"`
		}
		if err := json.Unmarshal(cp.Position, &pos); err != nil {
			return nil, err
		}
		if pos.Offset < 0 || pos.Offset > 10 {
			return nil, errors.New("invalid fixture cursor")
		}
		r.index = pos.Offset
	}
	return r, nil
}
func replayBusinessRecord(table string, id, version, offset int, op core.OpType) core.Record {
	return core.Record{Operation: op, Data: map[string]any{"id": id, "version": version, "value": fmt.Sprintf("v%d-%d", version, id)},
		Metadata: core.Metadata{SourceType: core.SourceTypeKafka, Table: table, Partition: 0, Offset: int64(offset),
			PrimaryKeyColumns: []string{"id"}, Key: fmt.Sprintf(`{"id":%d}`, id)}}
}
func (r *replayEventReader) Read(context.Context) (core.Record, error) {
	if r.index == 10 {
		return core.Record{}, io.EOF
	}
	r.index++
	return replayBusinessRecord(r.table, r.index, 1, r.index-1, core.OpInsert), nil
}
func (r *replayEventReader) ReadBatch(ctx context.Context, n int) ([]core.Record, error) {
	var out []core.Record
	for i := 0; i < n; i++ {
		rec, err := r.Read(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return out, err
		}
		out = append(out, rec)
	}
	return out, nil
}
func (r *replayEventReader) Snapshot(context.Context) (core.Checkpoint, error) {
	return replayFixtureCheckpoint(r.index), nil
}
func (*replayEventReader) CheckpointForRecord(_ context.Context, rec core.Record) (core.Checkpoint, error) {
	return replayFixtureCheckpoint(int(rec.Metadata.Offset) + 1), nil
}
func replayFixtureCheckpoint(index int) core.Checkpoint {
	return core.Checkpoint{Source: replayFixtureSourceType, Position: json.RawMessage(fmt.Sprintf(`{"offset":%d}`, index)), Timestamp: time.Now()}
}
func (*replayEventReader) Close() error { return nil }

func retentionTestStore(t *testing.T, backend, dir string) faultStorage {
	t.Helper()
	var store faultStorage
	var err error
	switch backend {
	case "sqlite":
		store, err = sqlite.New(filepath.Join(dir, "metadata.db"))
	case "mysql":
		if os.Getenv("MYSQL_DSN") == "" {
			t.Skip("MYSQL_DSN not set; MySQL retention/replay not executed")
		}
		store, err = mysql.New(os.Getenv("MYSQL_DSN"))
	case "postgres":
		if os.Getenv("POSTGRES_DSN") == "" {
			t.Skip("POSTGRES_DSN not set; PostgreSQL retention/replay not executed")
		}
		store, err = postgres.New(context.Background(), os.Getenv("POSTGRES_DSN"))
	default:
		t.Fatal("unknown backend")
	}
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func runRetentionRunner(t *testing.T, store storage.Storage, spec *pipeline.Spec) pipeline.RunnerInterface {
	t.Helper()
	am := alert.NewManager()
	t.Cleanup(func() { am.Close() })
	r, err := pipeline.NewPipeline(spec, storage.NewCheckpointStoreAdapter(store), storage.NewDLQCompatWriter(store), am)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-r.Done():
	case <-time.After(10 * time.Second):
		r.Stop()
		t.Fatal("pipeline did not finish")
	}
	return r
}

func TestSourceRetentionMetadataBackends(t *testing.T) {
	for _, backend := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			dir := t.TempDir()
			store := retentionTestStore(t, backend, dir)
			job := uuid.NewString()
			defer func() { _ = store.DeleteCheckpoint(context.Background(), job); _ = store.Close() }()
			path := filepath.Join(dir, "source.jsonl")
			body := "{\"id\":1,\"version\":1}\n{\"id\":2,\"version\":1}\n"
			if err := os.WriteFile(path, []byte(body), 0600); err != nil {
				t.Fatal(err)
			}
			spec := &pipeline.Spec{Name: job, Source: pipeline.SourceSpec{Type: "file", Config: map[string]any{"path": path, "format": "json"}},
				Sink: pipeline.SinkSpec{Type: "file_sink", Config: map[string]any{"output_dir": filepath.Join(dir, "out"), "format": "jsonl"}}, BatchSize: 1, FlushIntervalMs: 10}
			r := runRetentionRunner(t, store, spec)
			if r.Stats().RecordsWritten != 2 {
				t.Fatalf("initial ACK count: %+v", r.Stats())
			}
			before, err := store.LoadCheckpoint(context.Background(), job)
			if err != nil || before == nil {
				t.Fatalf("checkpoint: %v", err)
			}
			store.Close()
			store = retentionTestStore(t, backend, dir)
			if err := os.WriteFile(path, []byte(""), 0600); err != nil {
				t.Fatal(err)
			}
			am := alert.NewManager()
			defer am.Close()
			r, err = pipeline.NewPipeline(spec, storage.NewCheckpointStoreAdapter(store), storage.NewDLQCompatWriter(store), am)
			if err != nil {
				t.Fatal(err)
			}
			if err = r.Start(context.Background()); err == nil {
				t.Fatal("truncated source incorrectly resumed")
			}
			if r.Status() != pipeline.StatusFailed || r.Stats().LastErrorCode != "checkpoint.file.retention_gap" {
				t.Fatalf("invisible gap: %+v", r.Stats())
			}
			after, err := store.LoadCheckpoint(context.Background(), job)
			if err != nil || !reflect.DeepEqual(before.Position, after.Position) {
				t.Fatal("retention gap advanced checkpoint")
			}
			if err := os.WriteFile(path, []byte(body+"{\"id\":3,\"version\":2}\n"), 0600); err != nil {
				t.Fatal(err)
			}
			r = runRetentionRunner(t, store, spec)
			if r.Stats().RecordsWritten != 1 {
				t.Fatalf("restore did not resume exactly id=3: %+v", r.Stats())
			}
			rows := retentionFileRows(t, filepath.Join(dir, "out"))
			if len(rows) != 3 || rows["1"] != `{"id":1,"version":1}` || rows["2"] != `{"id":2,"version":1}` || rows["3"] != `{"id":3,"version":2}` {
				t.Fatalf("key/version recovery mismatch: %v", rows)
			}
			t.Log("retained -> truncated/failed (checkpoint unchanged) -> restored; business keys 1/2/3 and versions 1/1/2 match")
		})
	}
}

func retentionFileRows(t *testing.T, dir string) map[string]string {
	t.Helper()
	rows := make(map[string]string)
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(path, ".jsonl") {
			return nil
		}
		file, err := os.Open(path)
		if err != nil {
			return err
		}
		defer file.Close()
		dec := json.NewDecoder(file)
		for {
			var row map[string]any
			if err := dec.Decode(&row); err == io.EOF {
				break
			} else if err != nil {
				return err
			}
			key := fmt.Sprint(row["id"])
			raw, _ := json.Marshal(row)
			if _, exists := rows[key]; exists {
				return fmt.Errorf("duplicate physical key %s", key)
			}
			rows[key] = string(raw)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

type crashBeforeCheckpoint struct {
	core.CheckpointStore
	verifyACK func() error
}

func (s crashBeforeCheckpoint) Save(context.Context, core.Checkpoint) error {
	// Save can also follow durable DLQ writes. Only a successful sink batch
	// qualifies for this crash window; a DLQ fallback must fail the fixture.
	if err := s.verifyACK(); err != nil {
		return err
	}
	// No Stop/defer runs: the process exits before durable metadata Save.
	fmt.Println("CONTROLLED_CRASH sink_ack=true checkpoint_commit=false")
	os.Exit(replayCrashExit)
	return nil
}

type replayProcessConfig struct {
	Backend, Dir, Job string
	Sink              pipeline.SinkSpec
}

func runReplayProcess(t *testing.T, cfg replayProcessConfig, action string, id int64, expectedError bool) {
	t.Helper()
	// Config contains only fixture identity/paths; service credentials remain
	// in inherited environment and are never serialized into the config.
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRetentionReplayProcessHelper$", "-test.v")
	cmd.Env = append(os.Environ(), "OPENETL_REPLAY_PROCESS="+string(raw), "OPENETL_REPLAY_ACTION="+action, "OPENETL_REPLAY_ID="+strconv.FormatInt(id, 10), "OPENETL_REPLAY_EXPECT_ERROR="+strconv.FormatBool(expectedError))
	out, err := cmd.CombinedOutput()
	if action == "run_crash" && expectedError {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 || strings.Contains(string(out), "CONTROLLED_CRASH") || !strings.Contains(string(out), "sink ACK not proven") {
			t.Fatalf("failed sink was accepted as an ACK crash: %v\n%s", err, out)
		}
	} else if strings.Contains(action, "crash") {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != replayCrashExit || !strings.Contains(string(out), "CONTROLLED_CRASH") {
			t.Fatalf("controlled process crash not reached: %v\n%s", err, out)
		}
	} else if err != nil {
		t.Fatalf("replay process: %v\n%s", err, out)
	}
	t.Logf("%s: %s", action, strings.TrimSpace(string(out)))
}

// Invoked in a fresh process by the tests above/below, never by product code.
func TestRetentionReplayProcessHelper(t *testing.T) {
	raw := os.Getenv("OPENETL_REPLAY_PROCESS")
	if raw == "" {
		return
	}
	var cfg replayProcessConfig
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		t.Fatal(err)
	}
	store := retentionTestStore(t, cfg.Backend, cfg.Dir)
	defer store.Close()
	action := os.Getenv("OPENETL_REPLAY_ACTION")
	// Resolve real sink credentials from inherited test environment.
	if cfg.Sink.Type == "mysql" {
		cfg.Sink.Config["password"] = os.Getenv("MYSQL_PASSWORD")
	}
	if cfg.Sink.Type == "clickhouse" {
		cfg.Sink.Config["password"] = os.Getenv("CLICKHOUSE_PASSWORD")
	}
	if action == "run" || action == "run_crash" {
		am := alert.NewManager()
		defer am.Close()
		var cp core.CheckpointStore = storage.NewCheckpointStoreAdapter(store)
		var r pipeline.RunnerInterface
		if action == "run_crash" {
			cp = crashBeforeCheckpoint{CheckpointStore: cp, verifyACK: func() error {
				stats := r.Stats()
				if stats.RecordsWritten != 10 || stats.RecordsFailed != 0 || stats.LastError != "" {
					return fmt.Errorf("sink ACK not proven: written=%d failed=%d error=%s", stats.RecordsWritten, stats.RecordsFailed, stats.LastError)
				}
				return nil
			}}
		}
		table, _ := cfg.Sink.Config["table"].(string)
		spec := &pipeline.Spec{Name: cfg.Job, Source: pipeline.SourceSpec{Type: replayFixtureSourceType, Config: map[string]any{"table": table}}, Sink: cfg.Sink, BatchSize: 10, FlushIntervalMs: 10,
			Retry: &pipeline.RetrySpec{MaxAttempts: 1, InitialIntervalMs: 1, MaxIntervalMs: 1}}
		var err error
		r, err = pipeline.NewPipeline(spec, cp, storage.NewDLQCompatWriter(store), am)
		if err != nil {
			t.Fatal(err)
		}
		if err := r.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		select {
		case <-r.Done():
		case <-time.After(20 * time.Second):
			r.Stop()
			t.Fatal("runner timeout")
		}
		if r.Stats().RecordsWritten != 10 || r.Stats().LastError != "" {
			t.Fatalf("not all events ACKed: %+v", r.Stats())
		}
		return
	}
	if action == "replay_crash_ack" || action == "replay_crash_delete" {
		store.SetFailureInjector(func(operation string) error {
			if (action == "replay_crash_ack" && operation == "dlq.update") || (action == "replay_crash_delete" && operation == "dlq.delete") {
				fmt.Println("CONTROLLED_CRASH " + operation)
				os.Exit(replayCrashExit)
			}
			return nil
		})
	}
	s, err := NewServer(store, cfg.Dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.alertManager.Close()
	s.specs[cfg.Job] = &pipeline.Spec{Name: cfg.Job, Source: pipeline.SourceSpec{Type: replayFixtureSourceType}, Sink: cfg.Sink,
		Retry: &pipeline.RetrySpec{MaxAttempts: 1, InitialIntervalMs: 1, MaxIntervalMs: 1}}
	id, err := strconv.ParseInt(os.Getenv("OPENETL_REPLAY_ID"), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	count, err := s.replayDLQByID(context.Background(), cfg.Job, id)
	if os.Getenv("OPENETL_REPLAY_EXPECT_ERROR") == "true" {
		if err == nil || count != 0 {
			t.Fatal("sink failure reported successful replay")
		}
		t.Log("sink failure retained DLQ ID")
		return
	}
	if err != nil || count != 1 {
		t.Fatalf("replay count=%d err=%v", count, err)
	}
}

func TestRetentionReplayFileProcessCrash(t *testing.T) {
	dir := t.TempDir()
	store := retentionTestStore(t, "sqlite", dir)
	job := uuid.NewString()
	if err := store.SaveCheckpoint(context.Background(), &storage.CheckpointRecord{JobName: job, Source: replayFixtureSourceType, Position: json.RawMessage(`{"offset":0}`), Timestamp: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	baseline := retentionLoadCheckpoint(t, store, job)
	retentionAssertFixtureOffset(t, baseline, 0)
	store.Close()
	cfg := replayProcessConfig{Backend: "sqlite", Dir: dir, Job: job, Sink: pipeline.SinkSpec{Type: "file_sink", Config: map[string]any{"output_dir": filepath.Join(dir, "out"), "format": "jsonl"}}}
	runReplayProcess(t, cfg, "run_crash", 0, false)
	store = retentionTestStore(t, "sqlite", dir)
	retentionAssertCheckpointUnchanged(t, store, baseline)
	store.Close()
	before := retentionFileRows(t, filepath.Join(dir, "out"))
	if len(before) != 10 {
		t.Fatal("crash did not follow 10 real sink ACKs")
	}
	runReplayProcess(t, cfg, "run", 0, false)
	after := retentionFileRows(t, filepath.Join(dir, "out"))
	if !reflect.DeepEqual(before, after) {
		t.Fatal("content-addressed file sink changed key/version/content on replay")
	}
	store = retentionTestStore(t, "sqlite", dir)
	defer store.Close()
	retentionAssertFixtureOffset(t, retentionLoadCheckpoint(t, store, job), 10)
	t.Log("real process crash/restart: 10 keys/version/content match; file sink content-addressed batches (supplementary, not SQL upsert or live broker certification)")
}

func TestRetentionReplayRejectsDLQAsSinkACK(t *testing.T) {
	dir := t.TempDir()
	store := retentionTestStore(t, "sqlite", dir)
	defer store.Close()
	cfg := replayProcessConfig{Backend: "sqlite", Dir: dir, Job: uuid.NewString(), Sink: pipeline.SinkSpec{Type: replayFailingSinkType, Config: map[string]any{}}}
	original := json.RawMessage(`{"offset":0}`)
	if err := store.SaveCheckpoint(context.Background(), &storage.CheckpointRecord{JobName: cfg.Job, Source: replayFixtureSourceType, Position: original, Timestamp: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	baseline := retentionLoadCheckpoint(t, store, cfg.Job)
	retentionAssertFixtureOffset(t, baseline, 0)
	runReplayProcess(t, cfg, "run_crash", 0, true)
	retentionAssertCheckpointUnchanged(t, store, baseline)
	items, err := store.ListDeadLetters(context.Background(), storage.DLQFilter{JobName: cfg.Job, Limit: 100})
	if err != nil || len(items) != 10 {
		t.Fatalf("expected durable DLQ fallback for all 10 failed keys: count=%d err=%v", len(items), err)
	}
}

// Run the same persisted failure windows against every advertised SQL store.
// Each replay helper is a new OS process, including cleanup-only retries.
func TestRetentionDLQProcessRecoveryBackends(t *testing.T) {
	for _, backend := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			dir := t.TempDir()
			store := retentionTestStore(t, backend, dir)
			defer store.Close()
			cfg := replayProcessConfig{Backend: backend, Dir: dir, Job: uuid.NewString(), Sink: pipeline.SinkSpec{
				Type: "file_sink", Config: map[string]any{"output_dir": filepath.Join(dir, "out"), "format": "jsonl"}}}
			defer store.DeleteCheckpoint(context.Background(), cfg.Job)
			baseline := testRetentionDLQWindows(t, store, cfg)
			retentionAssertCheckpointUnchanged(t, store, baseline)
		})
	}
}

func retentionWriteDLQ(t *testing.T, store storage.Storage, job string, rec core.Record) int64 {
	t.Helper()
	item := &storage.DLQRecord{JobName: job, Record: rec, Error: "controlled fixture failure",
		IdentityContext: core.NewDLQIdentityContext(rec, "sink_write", "", "")}
	if err := store.WriteDeadLetter(context.Background(), item); err != nil {
		t.Fatal(err)
	}
	items, err := store.ListDeadLetters(context.Background(), storage.DLQFilter{JobName: job, Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range items {
		if row.Record.Metadata.Offset == rec.Metadata.Offset && row.Record.Metadata.Key == rec.Metadata.Key {
			return row.ID
		}
	}
	t.Fatal("persisted DLQ ID not found")
	return 0
}

func testRetentionDLQWindows(t *testing.T, store storage.Storage, cfg replayProcessConfig) *storage.CheckpointRecord {
	t.Helper()
	ctx := context.Background()
	original := json.RawMessage(`{"offset":10}`)
	if err := store.SaveCheckpoint(ctx, &storage.CheckpointRecord{JobName: cfg.Job, Source: replayFixtureSourceType, Position: original, Timestamp: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_, _ = store.DeleteDeadLettersByFilter(ctx, storage.DLQFilter{JobName: cfg.Job})
		_, _ = store.DeleteDeadLettersByFilter(ctx, storage.DLQFilter{JobName: cfg.Job + "-other"})
	}()
	baseline := retentionLoadCheckpoint(t, store, cfg.Job)
	retentionAssertFixtureOffset(t, baseline, 10)
	// The caller owns the checkpoint through subsequent stale-version replay.
	table, _ := cfg.Sink.Config["table"].(string)
	otherID := retentionWriteDLQ(t, store, cfg.Job+"-other", replayBusinessRecord(table, 99, 1, 99, core.OpInsert))
	unselected := retentionWriteDLQ(t, store, cfg.Job, replayBusinessRecord(table, 98, 1, 98, core.OpInsert))
	assertPreserved := func() {
		t.Helper()
		retentionAssertCheckpointUnchanged(t, store, baseline)
		for _, pair := range []struct {
			job string
			id  int64
		}{{cfg.Job, unselected}, {cfg.Job + "-other", otherID}} {
			item, err := store.GetDeadLetterByID(ctx, pair.job, pair.id)
			if err != nil || item == nil {
				t.Fatal("replay deleted an unrelated ID/scope")
			}
		}
	}
	for i, action := range []string{"replay_crash_ack", "replay_crash_delete", "replay"} {
		id := retentionWriteDLQ(t, store, cfg.Job, replayBusinessRecord(table, 50+i, 1, 50+i, core.OpInsert))
		if action != "replay" {
			runReplayProcess(t, cfg, action, id, false)
			item, err := store.GetDeadLetterByID(ctx, cfg.Job, id)
			if err != nil || item == nil {
				t.Fatal("crash lost DLQ row")
			}
			acked := item.IdentityContext.ReplayState == core.DLQReplayStateSinkAcked
			if acked != (action == "replay_crash_delete") {
				t.Fatalf("unexpected persisted ACK state: %+v", item.IdentityContext)
			}
			assertPreserved()
		}
		retry := cfg
		if action == "replay_crash_delete" {
			// An invalid connector config proves retry never opens/writes the
			// sink after the persisted sink_acked boundary.
			retry.Sink = pipeline.SinkSpec{Type: "nonexistent_cleanup_only_sink"}
		}
		runReplayProcess(t, retry, "replay", id, false)
		item, err := store.GetDeadLetterByID(ctx, cfg.Job, id)
		if err != nil || item != nil {
			t.Fatal("successful replay did not delete selected ID")
		}
		assertPreserved()
	}
	id := retentionWriteDLQ(t, store, cfg.Job, replayBusinessRecord(table, 53, 1, 53, core.OpInsert))
	broken := cfg
	broken.Sink.Config = make(map[string]any)
	for key, value := range cfg.Sink.Config {
		broken.Sink.Config[key] = value
	}
	if cfg.Sink.Type == "file_sink" {
		path := filepath.Join(cfg.Dir, "not-a-directory")
		if err := os.WriteFile(path, []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
		broken.Sink.Config["output_dir"] = path
	} else {
		// Keep the frozen record table/identity. MySQL routes by record table,
		// so changing only sink.table would still write to the healthy target.
		broken.Sink.Config["host"] = "127.0.0.1"
		broken.Sink.Config["port"] = 1
	}
	runReplayProcess(t, broken, "replay", id, true)
	item, err := store.GetDeadLetterByID(ctx, cfg.Job, id)
	if err != nil || item == nil || item.IdentityContext.ReplayState == core.DLQReplayStateSinkAcked {
		t.Fatal("sink failure lost retryable DLQ row")
	}
	assertPreserved()
	runReplayProcess(t, cfg, "replay", id, false)
	assertPreserved()
	t.Log("DLQ success, sink failure, crash before replay ACK and after ACK: selected-ID cleanup, unrelated IDs retained, source checkpoint unchanged")
	return baseline
}

// Compare the database-loaded baseline, preserving JSON semantics across JSONB
// and text storage. A formatting difference is not checkpoint advancement.
func retentionPosition(raw json.RawMessage) (any, error) {
	if !json.Valid(raw) {
		return nil, errors.New("invalid checkpoint JSON")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var position any
	err := decoder.Decode(&position)
	return position, err
}

func retentionCheckpointsEqual(before, after *storage.CheckpointRecord) bool {
	if before == nil || after == nil {
		return false
	}
	left, leftErr := retentionPosition(before.Position)
	right, rightErr := retentionPosition(after.Position)
	return leftErr == nil && rightErr == nil && reflect.DeepEqual(left, right) &&
		before.JobName == after.JobName && before.Source == after.Source &&
		before.PipelineID == after.PipelineID && before.Generation == after.Generation &&
		before.Timestamp.Equal(after.Timestamp) && before.UpdatedAt.Equal(after.UpdatedAt)
}

func retentionLoadCheckpoint(t *testing.T, store storage.Storage, job string) *storage.CheckpointRecord {
	t.Helper()
	cp, err := store.LoadCheckpoint(context.Background(), job)
	if err != nil || cp == nil {
		t.Fatalf("load checkpoint job=%s: cp=%+v err=%v", job, cp, err)
	}
	return cp
}

func retentionAssertFixtureOffset(t *testing.T, cp *storage.CheckpointRecord, offset int) {
	t.Helper()
	sourceCP, err := checkpoint.UnwrapForSource(&core.Checkpoint{Source: cp.Source, Position: cp.Position})
	if err != nil {
		t.Fatalf("unwrap fixture checkpoint: %v", err)
	}
	position, err := retentionPosition(sourceCP.Position)
	if err != nil || cp.Source != replayFixtureSourceType || cp.PipelineID != "" || cp.Generation != 0 ||
		!reflect.DeepEqual(position, map[string]any{"offset": json.Number(strconv.Itoa(offset))}) {
		t.Fatalf("fixture checkpoint offset=%d: cp=%+v err=%v", offset, cp, err)
	}
}

func retentionAssertCheckpointUnchanged(t *testing.T, store storage.Storage, before *storage.CheckpointRecord) {
	t.Helper()
	after := retentionLoadCheckpoint(t, store, before.JobName)
	if !retentionCheckpointsEqual(before, after) {
		t.Fatalf("checkpoint changed: before=%+v position=%s after=%+v position=%s", before, before.Position, after, after.Position)
	}
	t.Logf("checkpoint unchanged: job=%s source=%s pipeline=%q generation=%d before=%s after=%s", before.JobName, before.Source, before.PipelineID, before.Generation, before.Position, after.Position)
}

func TestRetentionCheckpointComparison(t *testing.T) {
	before := storage.CheckpointRecord{JobName: "fixture", Source: replayFixtureSourceType, PipelineID: "pipeline", Generation: 7,
		Position: json.RawMessage(`{"offset":10,"partition":0}`), Timestamp: time.Now().UTC()}
	after := before
	after.Position = json.RawMessage(`{"partition": 0, "offset": 10}`)
	if !retentionCheckpointsEqual(&before, &after) {
		t.Fatal("JSONB whitespace/key order was treated as advancement")
	}
	for _, mutate := range []func(*storage.CheckpointRecord){
		func(cp *storage.CheckpointRecord) { cp.Position = json.RawMessage(`{"offset":11,"partition":0}`) },
		func(cp *storage.CheckpointRecord) { cp.Position = json.RawMessage(`{"offset":10}`) },
		func(cp *storage.CheckpointRecord) { cp.Position = json.RawMessage(`{"offset":"10","partition":0}`) },
		func(cp *storage.CheckpointRecord) { cp.Position = json.RawMessage(`invalid`) },
		func(cp *storage.CheckpointRecord) { cp.Source = "another-source" },
		func(cp *storage.CheckpointRecord) { cp.PipelineID = "another-pipeline" },
		func(cp *storage.CheckpointRecord) { cp.Generation++ },
		func(cp *storage.CheckpointRecord) { cp.Timestamp = cp.Timestamp.Add(time.Second) },
	} {
		after = before
		mutate(&after)
		if retentionCheckpointsEqual(&before, &after) {
			t.Fatalf("lost checkpoint identity/position change: %+v", after)
		}
	}
}

package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/alert"
	"github.com/a8851625/openetl-go/internal/etl/checkpoint"
	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/registry"
	"github.com/a8851625/openetl-go/internal/etl/retry"

	_ "github.com/a8851625/openetl-go/internal/etl/sink"
	_ "github.com/a8851625/openetl-go/internal/etl/source"
)

// recordingSink counts Write calls and optionally returns an error on every call.
type recordingSink struct {
	mu         sync.Mutex
	calls      int32
	alwaysFail bool
}

func (s *recordingSink) Name() string                 { return "recording" }
func (s *recordingSink) Open(_ context.Context) error { return nil }
func (s *recordingSink) Write(_ context.Context, _ []core.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	atomic.AddInt32(&s.calls, 1)
	if s.alwaysFail {
		return errors.New("injected write error")
	}
	return nil
}
func (s *recordingSink) Close() error { return nil }

type partialBatchSink struct {
	batchCalls  int32
	singleCalls int32
}

func (s *partialBatchSink) Name() string               { return "partial-batch" }
func (s *partialBatchSink) Open(context.Context) error { return nil }
func (s *partialBatchSink) Write(_ context.Context, records []core.Record) error {
	if len(records) > 1 {
		atomic.AddInt32(&s.batchCalls, 1)
		return testPartialBatchError{}
	}
	atomic.AddInt32(&s.singleCalls, 1)
	return errors.New("single-row isolation should not run")
}
func (s *partialBatchSink) Close() error { return nil }

type testPartialBatchError struct{}

func (e testPartialBatchError) Error() string { return "partial batch failed" }
func (e testPartialBatchError) FailedRecordIndices() []int {
	return []int{1}
}
func (e testPartialBatchError) ErrorForRecord(index int) error {
	if index != 1 {
		return nil
	}
	return core.ClassifiedError{Class: core.ErrorClassSchema, Err: errors.New("record 1 schema mismatch")}
}

type transientThenSuccessSink struct {
	failures int32
	calls    int32
}

func (s *transientThenSuccessSink) Name() string               { return "transient-then-success" }
func (s *transientThenSuccessSink) Open(context.Context) error { return nil }
func (s *transientThenSuccessSink) Write(_ context.Context, _ []core.Record) error {
	call := atomic.AddInt32(&s.calls, 1)
	if call <= s.failures {
		return errors.New("Error 1205 (HY000): Lock wait timeout exceeded; try restarting transaction")
	}
	return nil
}
func (s *transientThenSuccessSink) Close() error { return nil }

type contextDeadlineSink struct {
	calls int32
}

func (s *contextDeadlineSink) Name() string               { return "context-deadline" }
func (s *contextDeadlineSink) Open(context.Context) error { return nil }
func (s *contextDeadlineSink) Write(ctx context.Context, _ []core.Record) error {
	atomic.AddInt32(&s.calls, 1)
	<-ctx.Done()
	return ctx.Err()
}
func (s *contextDeadlineSink) Close() error { return nil }

type schemaSource struct {
	schema    core.SchemaInfo
	openCalls int32
}

func (s *schemaSource) Name() string { return "schema-source" }
func (s *schemaSource) Open(_ context.Context, _ *core.Checkpoint) (core.RecordReader, error) {
	atomic.AddInt32(&s.openCalls, 1)
	return checkpointTestReader{}, nil
}
func (s *schemaSource) Describe(_ context.Context) (core.SchemaInfo, error) {
	return s.schema, nil
}

type schemaValidatingSink struct {
	validateErr error
	targetErr   error
	openCalls   int32
	closeCalls  int32
	targetCalls int32
}

func (s *schemaValidatingSink) Name() string { return "schema-validating-sink" }
func (s *schemaValidatingSink) Open(_ context.Context) error {
	atomic.AddInt32(&s.openCalls, 1)
	return nil
}
func (s *schemaValidatingSink) Write(_ context.Context, _ []core.Record) error { return nil }
func (s *schemaValidatingSink) Close() error {
	atomic.AddInt32(&s.closeCalls, 1)
	return nil
}
func (s *schemaValidatingSink) ValidateSchema(_ context.Context, _ core.SchemaInfo) error {
	return s.validateErr
}
func (s *schemaValidatingSink) ValidateTargetContract(_ context.Context) error {
	atomic.AddInt32(&s.targetCalls, 1)
	return s.targetErr
}

type checkpointTestReader struct{}

func (r checkpointTestReader) Read(_ context.Context) (core.Record, error) {
	return core.Record{}, io.EOF
}
func (r checkpointTestReader) ReadBatch(_ context.Context, _ int) ([]core.Record, error) {
	return nil, io.EOF
}
func (r checkpointTestReader) Snapshot(_ context.Context) (core.Checkpoint, error) {
	return core.Checkpoint{}, nil
}
func (r checkpointTestReader) Close() error { return nil }
func (r checkpointTestReader) CheckpointForRecord(_ context.Context, rec core.Record) (core.Checkpoint, error) {
	pos, _ := json.Marshal(map[string]any{"offset": rec.Metadata.Offset})
	return core.Checkpoint{Source: "checkpoint-test", Position: pos}, nil
}

type batchCheckpointReader struct {
	batchCalls int
	seen       []core.Record
	err        error
}

func (r *batchCheckpointReader) Read(_ context.Context) (core.Record, error) {
	return core.Record{}, io.EOF
}
func (r *batchCheckpointReader) ReadBatch(_ context.Context, _ int) ([]core.Record, error) {
	return nil, io.EOF
}
func (r *batchCheckpointReader) Snapshot(context.Context) (core.Checkpoint, error) {
	return core.Checkpoint{}, nil
}
func (r *batchCheckpointReader) Close() error { return nil }
func (r *batchCheckpointReader) CheckpointForRecord(context.Context, core.Record) (core.Checkpoint, error) {
	return core.Checkpoint{}, errors.New("single-record checkpoint path was used")
}
func (r *batchCheckpointReader) CheckpointForRecords(_ context.Context, records []core.Record) (core.Checkpoint, error) {
	r.batchCalls++
	r.seen = append([]core.Record(nil), records...)
	if r.err != nil {
		return core.Checkpoint{}, r.err
	}
	offsets := make([]int64, 0, len(records))
	for _, rec := range records {
		offsets = append(offsets, rec.Metadata.Offset)
	}
	pos, err := json.Marshal(map[string]any{"offsets": offsets})
	if err != nil {
		return core.Checkpoint{}, err
	}
	return core.Checkpoint{Source: "batch-checkpoint-test", Position: pos}, nil
}

func TestRunnerCheckpointUsesCompleteBatchCheckpointer(t *testing.T) {
	store := newMemoryCPStore()
	am := alert.NewManager()
	defer am.Close()
	reader := &batchCheckpointReader{}
	r := &Runner{
		spec:            &Spec{Name: "batch-checkpoint"},
		transforms:      nil,
		sink:            &recordingSink{},
		checkpointStore: store,
		alertManager:    am,
		reader:          reader,
		logBuf:          NewLogBuffer(20),
	}
	records := []core.Record{
		{Metadata: core.Metadata{Offset: 11}},
		{Metadata: core.Metadata{Offset: 22}},
	}
	if !r.saveCommittedCheckpoint(context.Background(), records, nil) {
		t.Fatal("saveCommittedCheckpoint returned false")
	}
	if reader.batchCalls != 1 || len(reader.seen) != 2 {
		t.Fatalf("batch checkpointer calls=%d records=%d, want 1/2", reader.batchCalls, len(reader.seen))
	}
	cp, err := store.Load(context.Background(), "batch-checkpoint")
	if err != nil {
		t.Fatalf("Load checkpoint: %v", err)
	}
	if cp == nil || !strings.Contains(string(cp.Position), "11") || !strings.Contains(string(cp.Position), "22") {
		t.Fatalf("checkpoint position = %s, want both offsets", cp.Position)
	}
}

func TestRunnerCheckpointThrottleRetainsAllPendingBatches(t *testing.T) {
	store := newMemoryCPStore()
	am := alert.NewManager()
	defer am.Close()
	reader := &batchCheckpointReader{}
	r := &Runner{
		spec:               &Spec{Name: "batch-checkpoint-throttle"},
		transforms:         nil,
		sink:               &recordingSink{},
		checkpointStore:    store,
		alertManager:       am,
		reader:             reader,
		logBuf:             NewLogBuffer(20),
		checkpointInterval: time.Hour,
		lastCheckpointSave: time.Now(),
		retryConfig:        retry.Config{MaxAttempts: 1},
	}
	r.writeBatch(context.Background(), []core.Record{{Metadata: core.Metadata{Offset: 11}}})
	r.writeBatch(context.Background(), []core.Record{{Metadata: core.Metadata{Offset: 22}}})
	if !r.flushPendingCheckpoint(context.Background(), true) {
		t.Fatal("flushPendingCheckpoint returned false")
	}
	if reader.batchCalls != 1 || len(reader.seen) != 2 {
		t.Fatalf("pending batch checkpoint calls=%d records=%d, want 1/2", reader.batchCalls, len(reader.seen))
	}
}

func TestRunnerCheckpointGenerationErrorFailsClosed(t *testing.T) {
	store := newMemoryCPStore()
	am := alert.NewManager()
	defer am.Close()
	r := &Runner{
		spec:            &Spec{Name: "checkpoint-generation-failure"},
		transforms:      nil,
		sink:            &recordingSink{},
		checkpointStore: store,
		alertManager:    am,
		reader:          &batchCheckpointReader{err: errors.New("cursor encoding failed")},
		logBuf:          NewLogBuffer(20),
	}
	if r.saveCommittedCheckpoint(context.Background(), []core.Record{{Metadata: core.Metadata{Offset: 11}}}, nil) {
		t.Fatal("checkpoint generation error reported success")
	}
	if r.Status() != StatusFailed {
		t.Fatalf("status = %s, want failed", r.Status())
	}
	r.mu.RLock()
	blocked := r.checkpointBlocked
	reason := r.checkpointBlockReason
	r.mu.RUnlock()
	if !blocked || !strings.Contains(reason, "cursor encoding failed") {
		t.Fatalf("checkpoint block = %v %q, want cursor error", blocked, reason)
	}
	if cp, err := store.Load(context.Background(), "checkpoint-generation-failure"); err != nil || cp != nil {
		t.Fatalf("checkpoint persisted after generation failure: cp=%#v err=%v", cp, err)
	}
}

type checkpointOrderProbe struct {
	mu     sync.Mutex
	events []string
	ackErr error
}

func (p *checkpointOrderProbe) record(event string) {
	p.mu.Lock()
	p.events = append(p.events, event)
	p.mu.Unlock()
}

func (p *checkpointOrderProbe) snapshot() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.events...)
}

type orderedCheckpointReader struct {
	probe *checkpointOrderProbe
}

func (r *orderedCheckpointReader) Read(context.Context) (core.Record, error) {
	return core.Record{}, io.EOF
}
func (r *orderedCheckpointReader) ReadBatch(context.Context, int) ([]core.Record, error) {
	return nil, io.EOF
}
func (r *orderedCheckpointReader) Snapshot(context.Context) (core.Checkpoint, error) {
	return core.Checkpoint{}, nil
}
func (r *orderedCheckpointReader) Close() error { return nil }
func (r *orderedCheckpointReader) CheckpointForRecord(_ context.Context, rec core.Record) (core.Checkpoint, error) {
	r.probe.record("checkpoint")
	pos, _ := json.Marshal(map[string]any{"offset": rec.Metadata.Offset})
	return core.Checkpoint{Source: "ordered-reader", Position: pos}, nil
}
func (r *orderedCheckpointReader) AckCheckpoint(_ context.Context, _ core.Checkpoint) error {
	r.probe.record("ack")
	return r.probe.ackErr
}

type orderedCheckpointStore struct {
	inner *memoryCPStore
	probe *checkpointOrderProbe
}

func (s *orderedCheckpointStore) Save(ctx context.Context, cp core.Checkpoint) error {
	s.probe.record("save")
	return s.inner.Save(ctx, cp)
}
func (s *orderedCheckpointStore) Load(ctx context.Context, job string) (*core.Checkpoint, error) {
	return s.inner.Load(ctx, job)
}
func (s *orderedCheckpointStore) Delete(ctx context.Context, job string) error {
	return s.inner.Delete(ctx, job)
}
func (s *orderedCheckpointStore) List(ctx context.Context) ([]core.Checkpoint, error) {
	return s.inner.List(ctx)
}

type fencedCheckpointStore struct{}

func (fencedCheckpointStore) Save(context.Context, core.Checkpoint) error {
	return fmt.Errorf("%w: write_generation=4 current_generation=5", core.ErrCheckpointFenced)
}
func (fencedCheckpointStore) Load(context.Context, string) (*core.Checkpoint, error) {
	return nil, nil
}
func (fencedCheckpointStore) Delete(context.Context, string) error { return nil }
func (fencedCheckpointStore) List(context.Context) ([]core.Checkpoint, error) {
	return nil, nil
}

func TestRunnerCheckpointFenceIsObservableAndNotRetried(t *testing.T) {
	am := alert.NewManager()
	defer am.Close()
	r := &Runner{
		spec:            &Spec{Name: "checkpoint-fenced"},
		transforms:      nil,
		sink:            &recordingSink{},
		checkpointStore: fencedCheckpointStore{},
		alertManager:    am,
		reader:          checkpointTestReader{},
		metricsHooks:    &MetricsHooks{},
		logBuf:          NewLogBuffer(20),
	}

	if r.saveCommittedCheckpoint(context.Background(), []core.Record{{Metadata: core.Metadata{Offset: 11}}}, nil) {
		t.Fatal("stale generation checkpoint unexpectedly succeeded")
	}
	if got := r.MetricsSnapshot().CheckpointFencedTotal; got != 1 {
		t.Fatalf("checkpoint_fenced_total=%d, want 1", got)
	}
	stats := r.Stats()
	if stats.LastErrorCode != "checkpoint_generation_fenced" || stats.LastErrorRemediation == "" {
		t.Fatalf("checkpoint stats=%#v", stats)
	}
	logs := r.LogBuffer().Snapshot(0)
	if len(logs) != 1 || !strings.Contains(logs[0].Message, "checkpoint write fenced") {
		t.Fatalf("checkpoint fence logs=%#v", logs)
	}
}

type batchCountingReader struct {
	mu         sync.Mutex
	batches    [][]core.Record
	readCalls  int32
	batchCalls int32
}

func (r *batchCountingReader) Read(context.Context) (core.Record, error) {
	atomic.AddInt32(&r.readCalls, 1)
	return core.Record{}, io.EOF
}
func (r *batchCountingReader) ReadBatch(_ context.Context, _ int) ([]core.Record, error) {
	atomic.AddInt32(&r.batchCalls, 1)
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.batches) == 0 {
		return nil, io.EOF
	}
	out := r.batches[0]
	r.batches = r.batches[1:]
	return out, nil
}
func (r *batchCountingReader) Snapshot(context.Context) (core.Checkpoint, error) {
	return core.Checkpoint{}, nil
}
func (r *batchCountingReader) Close() error { return nil }

type filterAllTransform struct{}

func (t filterAllTransform) Name() string { return "filter-all" }
func (t filterAllTransform) Apply(_ context.Context, rec core.Record) (core.Record, error) {
	return rec, core.ErrRecordFiltered
}

type failAllTransform struct{}

func (t failAllTransform) Name() string { return "fail-all" }
func (t failAllTransform) Apply(_ context.Context, rec core.Record) (core.Record, error) {
	return rec, errors.New("injected transform error")
}

type zeroBatchTransform struct{}

func (t zeroBatchTransform) Name() string { return "zero-batch" }
func (t zeroBatchTransform) Apply(_ context.Context, rec core.Record) (core.Record, error) {
	return rec, nil
}
func (t zeroBatchTransform) ApplyBatch(_ context.Context, _ []core.Record) ([]core.Record, error) {
	return nil, nil
}

type partialFailureTransform struct{}

func (t partialFailureTransform) Name() string { return "partial-failure" }
func (t partialFailureTransform) Apply(_ context.Context, rec core.Record) (core.Record, error) {
	return rec, nil
}
func (t partialFailureTransform) ApplyBatch(_ context.Context, recs []core.Record) ([]core.Record, error) {
	if len(recs) < 2 {
		return recs, nil
	}
	failures := []core.TransformRecordFailure{{
		Record: recs[1],
		Err:    core.ClassifiedError{Class: core.ErrorClassData, Err: errors.New("record 2 parse failed")},
	}}
	return []core.Record{recs[0]}, core.NewPartialTransformError("partial transform failed", failures)
}

type stateSnapshotTransform struct {
	node    string
	version string
}

func (t stateSnapshotTransform) Name() string { return "state-snapshot" }
func (t stateSnapshotTransform) Apply(_ context.Context, rec core.Record) (core.Record, error) {
	return rec, nil
}
func (t stateSnapshotTransform) SnapshotState(context.Context) (string, string, bool, error) {
	return t.node, t.version, true, nil
}

type concurrencyProbeTransform struct {
	inFlight    int64
	maxInFlight int64
	delay       time.Duration
}

func (t *concurrencyProbeTransform) Name() string { return "concurrency-probe" }
func (t *concurrencyProbeTransform) Apply(ctx context.Context, rec core.Record) (core.Record, error) {
	cur := atomic.AddInt64(&t.inFlight, 1)
	for {
		max := atomic.LoadInt64(&t.maxInFlight)
		if cur <= max || atomic.CompareAndSwapInt64(&t.maxInFlight, max, cur) {
			break
		}
	}
	select {
	case <-time.After(t.delay):
	case <-ctx.Done():
		atomic.AddInt64(&t.inFlight, -1)
		return rec, ctx.Err()
	}
	atomic.AddInt64(&t.inFlight, -1)
	return rec, nil
}

type statefulConcurrencyProbeTransform struct {
	concurrencyProbeTransform
}

func (t *statefulConcurrencyProbeTransform) SnapshotState(context.Context) (string, string, bool, error) {
	return "stateful-probe", "v1", true, nil
}

type failingStateSnapshotTransform struct{}

func (t failingStateSnapshotTransform) Name() string { return "failing-state-snapshot" }
func (t failingStateSnapshotTransform) Apply(_ context.Context, rec core.Record) (core.Record, error) {
	return rec, nil
}
func (t failingStateSnapshotTransform) SnapshotState(context.Context) (string, string, bool, error) {
	return "window-0", "", false, errors.New("state store unavailable")
}

// captureDLQ records every DLQ write.
type captureDLQ struct {
	mu      sync.Mutex
	entries []DLQEntry
}

func (d *captureDLQ) WriteDLQ(_ context.Context, e DLQEntry) error {
	d.mu.Lock()
	d.entries = append(d.entries, e)
	d.mu.Unlock()
	return nil
}
func (d *captureDLQ) Close() error { return nil }

type failingDLQ struct{ err error }

func (d failingDLQ) WriteDLQ(context.Context, DLQEntry) error { return d.err }

// flakyDLQ fails while failing is true and records entries otherwise. It models
// a metadata store that is temporarily unavailable and later recovers.
type flakyDLQ struct {
	mu      sync.Mutex
	failing bool
	entries []DLQEntry
}

func (d *flakyDLQ) setFailing(failing bool) {
	d.mu.Lock()
	d.failing = failing
	d.mu.Unlock()
}

func (d *flakyDLQ) WriteDLQ(_ context.Context, e DLQEntry) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.failing {
		return errors.New("metadata store unavailable")
	}
	d.entries = append(d.entries, e)
	return nil
}

type commitMetadataFailSink struct{ recordingSink }

func (s *commitMetadataFailSink) SinkCommitMetadata(context.Context) (map[string]any, error) {
	return nil, errors.New("commit metadata unavailable")
}

type checkpointLoadErrorStore struct{ err error }

func (s checkpointLoadErrorStore) Save(context.Context, core.Checkpoint) error { return nil }
func (s checkpointLoadErrorStore) Load(context.Context, string) (*core.Checkpoint, error) {
	return nil, s.err
}
func (s checkpointLoadErrorStore) Delete(context.Context, string) error { return nil }
func (s checkpointLoadErrorStore) List(context.Context) ([]core.Checkpoint, error) {
	return nil, nil
}

func makeRunnerSpec(t *testing.T, batchSize int) (*Spec, string) {
	t.Helper()
	tmpDir := t.TempDir()
	outPath := filepath.Join(tmpDir, "out.jsonl")
	return &Spec{
		Name:                  "test-runner",
		Source:                SourceSpec{Type: "demo", Config: map[string]any{"interval_ms": 1, "count": 5, "fields": []map[string]any{{"name": "v", "type": "counter"}}}},
		Sink:                  SinkSpec{Type: "file_sink", Config: map[string]any{"path": outPath, "format": "json"}},
		BatchSize:             batchSize,
		CheckpointIntervalSec: 1,
	}, outPath
}

func newCheckpointWriteBatchRunner(t *testing.T, transforms core.TransformChain, store core.CheckpointStore, dlq DLQWriter) *Runner {
	t.Helper()
	am := alert.NewManager()
	t.Cleanup(am.Close)
	return &Runner{
		spec:            &Spec{Name: "checkpoint-zero-survivor"},
		retryConfig:     retry.Config{MaxAttempts: 1},
		transforms:      transforms,
		sink:            &recordingSink{},
		checkpointStore: store,
		dlqWriter:       dlq,
		alertManager:    am,
		reader:          checkpointTestReader{},
		logBuf:          NewLogBuffer(20),
	}
}

func checkpointSaved(t *testing.T, store *memoryCPStore, jobName string) bool {
	t.Helper()
	cp, err := store.Load(context.Background(), jobName)
	if err != nil {
		t.Fatalf("Load checkpoint: %v", err)
	}
	return cp != nil
}

func checkpointTestBatch() []core.Record {
	return []core.Record{
		{Data: map[string]any{"id": 1}, Metadata: core.Metadata{Offset: 1}},
		{Data: map[string]any{"id": 2}, Metadata: core.Metadata{Offset: 2}},
	}
}

func TestRunnerFailsStartupOnSchemaValidationError(t *testing.T) {
	src := &schemaSource{schema: core.SchemaInfo{Columns: []core.ColumnInfo{{Name: "id", DataType: "bigint"}}}}
	snk := &schemaValidatingSink{validateErr: errors.New("missing target columns [id]")}
	r := &Runner{
		spec:   &Spec{Name: "schema-startup"},
		source: src,
		sink:   snk,
	}

	err := r.Start(context.Background())
	if err == nil {
		t.Fatal("Start() = nil, want schema validation error")
	}
	if !strings.Contains(err.Error(), "schema validation") {
		t.Fatalf("Start() error = %v, want schema validation", err)
	}
	if atomic.LoadInt32(&snk.openCalls) != 1 || atomic.LoadInt32(&snk.closeCalls) != 1 {
		t.Fatalf("sink open/close = %d/%d, want 1/1", atomic.LoadInt32(&snk.openCalls), atomic.LoadInt32(&snk.closeCalls))
	}
	if atomic.LoadInt32(&src.openCalls) != 0 {
		t.Fatalf("source Open calls = %d, want 0 before schema-compatible startup", atomic.LoadInt32(&src.openCalls))
	}
	if r.Status() != StatusFailed {
		t.Fatalf("status = %s, want failed", r.Status())
	}
}

func TestRunnerFailsStartupWhenCheckpointLoadFails(t *testing.T) {
	src := &schemaSource{}
	snk := &schemaValidatingSink{}
	r := &Runner{
		spec:            &Spec{Name: "checkpoint-load-failure"},
		source:          src,
		sink:            snk,
		checkpointStore: checkpointLoadErrorStore{err: errors.New("checkpoint backend unavailable")},
	}

	err := r.Start(context.Background())
	if err == nil || !strings.Contains(err.Error(), "load checkpoint") {
		t.Fatalf("Start() error = %v, want checkpoint load failure", err)
	}
	if r.Status() != StatusFailed {
		t.Fatalf("status = %s, want failed", r.Status())
	}
	if atomic.LoadInt32(&src.openCalls) != 0 {
		t.Fatalf("source Open calls = %d, want 0", atomic.LoadInt32(&src.openCalls))
	}
	if atomic.LoadInt32(&snk.closeCalls) != 1 {
		t.Fatalf("sink Close calls = %d, want 1", atomic.LoadInt32(&snk.closeCalls))
	}
}

func TestRunnerFailsStartupWhenCheckpointEnvelopeIsCorrupt(t *testing.T) {
	store := newMemoryCPStore()
	store.cps["checkpoint-envelope-failure"] = core.Checkpoint{
		JobName:  "checkpoint-envelope-failure",
		Source:   "schema-source",
		Position: []byte(`{"version":99,"source":{"offset":1}}`),
	}
	src := &schemaSource{}
	snk := &schemaValidatingSink{}
	r := &Runner{
		spec:            &Spec{Name: "checkpoint-envelope-failure"},
		source:          src,
		sink:            snk,
		checkpointStore: store,
	}

	err := r.Start(context.Background())
	if err == nil || !strings.Contains(err.Error(), "validate checkpoint") {
		t.Fatalf("Start() error = %v, want checkpoint validation failure", err)
	}
	if r.Status() != StatusFailed {
		t.Fatalf("status = %s, want failed", r.Status())
	}
	if atomic.LoadInt32(&src.openCalls) != 0 {
		t.Fatalf("source Open calls = %d, want 0", atomic.LoadInt32(&src.openCalls))
	}
}

func TestSchemaValidatorForSinkUnwrapsSinkWriteHook(t *testing.T) {
	snk := &schemaValidatingSink{}
	validator, ok := schemaValidatorForSink(&SinkWriteHook{Hooks: &MetricsHooks{}, Sink: snk})
	if !ok {
		t.Fatal("schemaValidatorForSink() ok = false, want true")
	}
	if validator != snk {
		t.Fatalf("schemaValidatorForSink() = %T, want wrapped sink", validator)
	}
}

func TestRunnerValidatesTargetContractBeforeSourceOpen(t *testing.T) {
	src := &schemaSource{}
	snk := &schemaValidatingSink{targetErr: errors.New("legacy Int64 version table")}
	r := &Runner{
		spec:   &Spec{Name: "target-contract-failure"},
		source: src,
		sink:   &SinkWriteHook{Hooks: &MetricsHooks{}, Sink: snk},
	}

	err := r.Start(context.Background())
	if err == nil || !strings.Contains(err.Error(), "validate target contract") {
		t.Fatalf("Start() error = %v, want target-contract failure", err)
	}
	if atomic.LoadInt32(&snk.targetCalls) != 1 {
		t.Fatalf("target validation calls = %d, want 1", atomic.LoadInt32(&snk.targetCalls))
	}
	if atomic.LoadInt32(&src.openCalls) != 0 {
		t.Fatalf("source Open calls = %d, want 0", atomic.LoadInt32(&src.openCalls))
	}
	if atomic.LoadInt32(&snk.closeCalls) != 1 {
		t.Fatalf("sink Close calls = %d, want 1", atomic.LoadInt32(&snk.closeCalls))
	}
}

func TestRunnerCheckpointAdvancesWhenAllRecordsFiltered(t *testing.T) {
	store := newMemoryCPStore()
	r := newCheckpointWriteBatchRunner(t, core.TransformChain{filterAllTransform{}}, store, noopDLQ{})

	r.writeBatch(context.Background(), checkpointTestBatch())

	if !checkpointSaved(t, store, r.spec.Name) {
		t.Fatal("expected checkpoint to advance when every record was intentionally filtered")
	}
}

func TestRunnerDoesNotCheckpointZeroSurvivorTransformFailures(t *testing.T) {
	store := newMemoryCPStore()
	dlq := &captureDLQ{}
	r := newCheckpointWriteBatchRunner(t, core.TransformChain{failAllTransform{}}, store, dlq)

	r.writeBatch(context.Background(), checkpointTestBatch())

	if checkpointSaved(t, store, r.spec.Name) {
		t.Fatal("checkpoint advanced for zero-survivor transform failures")
	}
	dlq.mu.Lock()
	defer dlq.mu.Unlock()
	if len(dlq.entries) != len(checkpointTestBatch()) {
		t.Fatalf("DLQ entries = %d, want %d", len(dlq.entries), len(checkpointTestBatch()))
	}
}

func TestRunnerUsesPartialBatchErrorForDLQAttribution(t *testing.T) {
	dlq := &captureDLQ{}
	sink := &partialBatchSink{}
	r := newCheckpointWriteBatchRunner(t, nil, newMemoryCPStore(), dlq)
	r.sink = sink
	r.retryConfig.MaxAttempts = 1

	r.writeBatch(context.Background(), checkpointTestBatch())

	if atomic.LoadInt32(&sink.batchCalls) != 1 {
		t.Fatalf("batch calls = %d, want 1", atomic.LoadInt32(&sink.batchCalls))
	}
	if atomic.LoadInt32(&sink.singleCalls) != 0 {
		t.Fatalf("single-row isolation calls = %d, want 0 for partial batch error", atomic.LoadInt32(&sink.singleCalls))
	}
	dlq.mu.Lock()
	defer dlq.mu.Unlock()
	if len(dlq.entries) != 1 {
		t.Fatalf("DLQ entries = %d, want 1", len(dlq.entries))
	}
	if got := dlq.entries[0].Record.Data["id"]; got != 2 {
		t.Fatalf("DLQ record id = %v, want 2", got)
	}
	if dlq.entries[0].ErrorClass != string(core.ErrorClassSchema) {
		t.Fatalf("DLQ error class = %q, want %q", dlq.entries[0].ErrorClass, core.ErrorClassSchema)
	}
	stats := r.Stats()
	if stats.RecordsWritten != 1 || stats.RecordsFailed != 1 || stats.RecordsDLQ != 1 {
		t.Fatalf("stats written/failed/dlq = %d/%d/%d, want 1/1/1", stats.RecordsWritten, stats.RecordsFailed, stats.RecordsDLQ)
	}
}

func TestRunnerRetriesTransientSinkFailureWithoutDLQ(t *testing.T) {
	store := newMemoryCPStore()
	dlq := &captureDLQ{}
	sink := &transientThenSuccessSink{failures: 1}
	r := newCheckpointWriteBatchRunner(t, nil, store, dlq)
	r.sink = sink
	r.retryConfig.MaxAttempts = 3
	r.retryConfig.InitialInterval = time.Millisecond
	r.retryConfig.MaxInterval = time.Millisecond
	r.retryConfig.Multiplier = 1

	r.writeBatch(context.Background(), checkpointTestBatch())

	if got := atomic.LoadInt32(&sink.calls); got != 2 {
		t.Fatalf("sink calls = %d, want 2", got)
	}
	dlq.mu.Lock()
	defer dlq.mu.Unlock()
	if len(dlq.entries) != 0 {
		t.Fatalf("DLQ entries = %d, want 0", len(dlq.entries))
	}
	stats := r.Stats()
	if stats.RecordsWritten != int64(len(checkpointTestBatch())) || stats.RecordsFailed != 0 || stats.RecordsDLQ != 0 {
		t.Fatalf("stats written/failed/dlq = %d/%d/%d, want %d/0/0", stats.RecordsWritten, stats.RecordsFailed, stats.RecordsDLQ, len(checkpointTestBatch()))
	}
	if !checkpointSaved(t, store, r.spec.Name) {
		t.Fatal("checkpoint did not advance after transient sink retry succeeded")
	}
}

func TestRunnerWritesDLQAfterSinkContextDeadline(t *testing.T) {
	store := newMemoryCPStore()
	dlq := &captureDLQ{}
	sink := &contextDeadlineSink{}
	r := newCheckpointWriteBatchRunner(t, nil, store, dlq)
	r.sink = sink
	r.retryConfig.MaxAttempts = 1

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	r.writeBatch(ctx, checkpointTestBatch())

	if got := atomic.LoadInt32(&sink.calls); got < 1 {
		t.Fatalf("sink calls = %d, want >= 1", got)
	}
	dlq.mu.Lock()
	defer dlq.mu.Unlock()
	if len(dlq.entries) != len(checkpointTestBatch()) {
		t.Fatalf("DLQ entries = %d, want %d", len(dlq.entries), len(checkpointTestBatch()))
	}
	stats := r.Stats()
	if stats.RecordsFailed != int64(len(checkpointTestBatch())) || stats.RecordsDLQ != int64(len(checkpointTestBatch())) {
		t.Fatalf("stats failed/dlq = %d/%d, want %d/%d", stats.RecordsFailed, stats.RecordsDLQ, len(checkpointTestBatch()), len(checkpointTestBatch()))
	}
	// Every record is durably in the DLQ, so its source position may advance:
	// replay would only re-capture the same rows. Before PR-DLQ-3 this path
	// refused to checkpoint, which let one poison record hold the position
	// forever and re-DLQ the same records on every restart.
	if !checkpointSaved(t, store, r.spec.Name) {
		t.Fatal("checkpoint did not advance although every failed record is durably in the DLQ")
	}
}

func TestRunnerUsesPartialTransformErrorForDLQAttribution(t *testing.T) {
	store := newMemoryCPStore()
	dlq := &captureDLQ{}
	r := newCheckpointWriteBatchRunner(t, core.TransformChain{partialFailureTransform{}}, store, dlq)

	r.writeBatch(context.Background(), checkpointTestBatch())

	dlq.mu.Lock()
	defer dlq.mu.Unlock()
	if len(dlq.entries) != 1 {
		t.Fatalf("DLQ entries = %d, want 1", len(dlq.entries))
	}
	if got := dlq.entries[0].Record.Data["id"]; got != 2 {
		t.Fatalf("DLQ record id = %v, want 2", got)
	}
	if dlq.entries[0].ErrorClass != string(core.ErrorClassData) {
		t.Fatalf("DLQ error class = %q, want %q", dlq.entries[0].ErrorClass, core.ErrorClassData)
	}
	stats := r.Stats()
	if stats.RecordsWritten != 1 || stats.RecordsFailed != 1 || stats.RecordsDLQ != 1 {
		t.Fatalf("stats written/failed/dlq = %d/%d/%d, want 1/1/1", stats.RecordsWritten, stats.RecordsFailed, stats.RecordsDLQ)
	}
	if !checkpointSaved(t, store, r.spec.Name) {
		t.Fatal("checkpoint did not advance after survivor write and failed record DLQ")
	}
}

func TestRunnerDoesNotCheckpointPastFailedDLQPersistence(t *testing.T) {
	store := newMemoryCPStore()
	r := newCheckpointWriteBatchRunner(t, core.TransformChain{partialFailureTransform{}}, store, failingDLQ{err: errors.New("DLQ store unavailable")})

	r.writeBatch(context.Background(), checkpointTestBatch())

	if checkpointSaved(t, store, r.spec.Name) {
		t.Fatal("checkpoint advanced after a failed record could not be persisted to DLQ")
	}
	if !r.checkpointBlocked {
		t.Fatal("checkpoint boundary was not persistently blocked")
	}

	// A later all-success batch must not jump past the unsafe source range.
	r.transforms = nil
	r.writeBatch(context.Background(), []core.Record{{Data: map[string]any{"id": 3}, Metadata: core.Metadata{Offset: 3}}})
	if checkpointSaved(t, store, r.spec.Name) {
		t.Fatal("later successful batch advanced checkpoint past failed DLQ persistence")
	}
}

func TestRunnerTransformWorkersParallelizeStatelessRecordsInOrder(t *testing.T) {
	probe := &concurrencyProbeTransform{delay: 30 * time.Millisecond}
	r := &Runner{
		transforms:       core.TransformChain{probe},
		transformWorkers: 4,
	}
	batch := []core.Record{
		{Data: map[string]any{"id": 1}},
		{Data: map[string]any{"id": 2}},
		{Data: map[string]any{"id": 3}},
		{Data: map[string]any{"id": 4}},
	}

	got, filtered, failed, checkpointSafe := r.applyRecordTransforms(context.Background(), batch)

	if filtered != 0 || failed != 0 || !checkpointSafe {
		t.Fatalf("filtered=%d failed=%d checkpointSafe=%v, want 0/0/true", filtered, failed, checkpointSafe)
	}
	if max := atomic.LoadInt64(&probe.maxInFlight); max < 2 {
		t.Fatalf("transform_workers did not parallelize stateless transform: max in-flight=%d", max)
	}
	if len(got) != len(batch) {
		t.Fatalf("got %d records, want %d", len(got), len(batch))
	}
	for i := range got {
		if got[i].Data["id"] != batch[i].Data["id"] {
			t.Fatalf("record order changed at %d: got %v want %v", i, got[i].Data["id"], batch[i].Data["id"])
		}
	}
}

func TestRunnerTransformWorkersKeepStatefulTransformsSerial(t *testing.T) {
	probe := &statefulConcurrencyProbeTransform{
		concurrencyProbeTransform: concurrencyProbeTransform{delay: 10 * time.Millisecond},
	}
	r := &Runner{
		transforms:       core.TransformChain{probe},
		transformWorkers: 4,
	}
	batch := []core.Record{
		{Data: map[string]any{"id": 1}},
		{Data: map[string]any{"id": 2}},
		{Data: map[string]any{"id": 3}},
	}

	got, filtered, failed, checkpointSafe := r.applyRecordTransforms(context.Background(), batch)

	if filtered != 0 || failed != 0 || !checkpointSafe || len(got) != len(batch) {
		t.Fatalf("got len=%d filtered=%d failed=%d checkpointSafe=%v, want len=%d filtered=0 failed=0 checkpointSafe=true", len(got), filtered, failed, checkpointSafe, len(batch))
	}
	if max := atomic.LoadInt64(&probe.maxInFlight); max != 1 {
		t.Fatalf("stateful transform ran concurrently: max in-flight=%d, want 1", max)
	}
}

func TestRunnerDoesNotCheckpointZeroSurvivorBatchTransform(t *testing.T) {
	store := newMemoryCPStore()
	r := newCheckpointWriteBatchRunner(t, core.TransformChain{zeroBatchTransform{}}, store, noopDLQ{})

	r.writeBatch(context.Background(), checkpointTestBatch())

	if checkpointSaved(t, store, r.spec.Name) {
		t.Fatal("checkpoint advanced after batch transform produced no sink records")
	}
}

// TestRunnerCheckpointAfterCommit verifies saveCommittedCheckpoint is invoked
// after the sink Write returns, persisting a checkpoint with the right job name.
func TestRunnerCheckpointAfterCommit(t *testing.T) {
	spec, _ := makeRunnerSpec(t, 5)
	store := newMemoryCPStore()
	r, err := NewRunner(spec, store, noopDLQ{}, alert.NewManager())
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := r.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	r.Wait()

	cp, err := store.Load(context.Background(), spec.Name)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cp == nil {
		t.Fatal("expected checkpoint after pipeline completion, got nil")
	}
	if cp.JobName != spec.Name {
		t.Errorf("checkpoint JobName = %q, want %q", cp.JobName, spec.Name)
	}
}

func TestRunnerCheckpointBoundaryOrdersDurableSaveBeforeExternalAck(t *testing.T) {
	probe := &checkpointOrderProbe{}
	store := &orderedCheckpointStore{inner: newMemoryCPStore(), probe: probe}
	am := alert.NewManager()
	defer am.Close()
	r := &Runner{
		spec:            &Spec{Name: "checkpoint-order"},
		transforms:      nil,
		sink:            &recordingSink{},
		checkpointStore: store,
		alertManager:    am,
		reader:          &orderedCheckpointReader{probe: probe},
		logBuf:          NewLogBuffer(20),
	}

	if !r.saveCommittedCheckpoint(context.Background(), []core.Record{{Metadata: core.Metadata{Offset: 7}}}, nil) {
		t.Fatal("saveCommittedCheckpoint returned false")
	}
	got := probe.snapshot()
	want := []string{"checkpoint", "save", "ack"}
	if len(got) != len(want) {
		t.Fatalf("boundary events = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("boundary events = %v, want %v", got, want)
		}
	}
}

func TestRunnerExternalAckFailureBlocksAndFailsAfterDurableSave(t *testing.T) {
	probe := &checkpointOrderProbe{ackErr: errors.New("broker unavailable")}
	store := &orderedCheckpointStore{inner: newMemoryCPStore(), probe: probe}
	am := alert.NewManager()
	defer am.Close()
	r := &Runner{
		spec:            &Spec{Name: "checkpoint-ack-failure"},
		transforms:      nil,
		sink:            &recordingSink{},
		checkpointStore: store,
		alertManager:    am,
		reader:          &orderedCheckpointReader{probe: probe},
		logBuf:          NewLogBuffer(20),
	}

	if r.saveCommittedCheckpoint(context.Background(), []core.Record{{Metadata: core.Metadata{Offset: 7}}}, nil) {
		t.Fatal("saveCommittedCheckpoint succeeded despite external ack failure")
	}
	if r.Status() != StatusFailed {
		t.Fatalf("status = %s, want failed", r.Status())
	}
	r.mu.RLock()
	blocked := r.checkpointBlocked
	r.mu.RUnlock()
	if !blocked {
		t.Fatal("checkpoint boundary was not blocked after external ack failure")
	}
	if got := probe.snapshot(); len(got) != 3 || got[1] != "save" || got[2] != "ack" {
		t.Fatalf("boundary events = %v, want checkpoint/save/ack", got)
	}
	if cp, err := store.Load(context.Background(), "checkpoint-ack-failure"); err != nil || cp == nil {
		t.Fatalf("durable checkpoint missing after ack failure: cp=%#v err=%v", cp, err)
	}
}

func TestRunnerStopStartRebuildsRateLimiterRuntime(t *testing.T) {
	const (
		sourceName = "restart-rate-limiter-source"
		sinkName   = "restart-rate-limiter-sink"
	)

	var opens atomic.Int32
	var writes atomic.Int32
	registry.RegisterSource(sourceName, func(map[string]any) (core.Source, error) {
		return &restartRateLimiterSource{opens: &opens}, nil
	})
	registry.RegisterSink(sinkName, func(map[string]any) (core.Sink, error) {
		return &restartRateLimiterSink{writes: &writes}, nil
	})

	spec := &Spec{
		Name:   "restart-rate-limiter",
		Source: SourceSpec{Type: sourceName, Config: map[string]any{}},
		Transforms: []TransformSpec{{
			Type: "rate_limiter", Config: map[string]any{"rps": 5000, "burst": 2},
		}},
		Sink:                  SinkSpec{Type: sinkName, Config: map[string]any{}},
		BatchSize:             1,
		FlushIntervalMs:       1,
		CheckpointIntervalSec: 1,
		BackpressureBuffer:    8,
	}
	store := newMemoryCPStore()
	am := alert.NewManager()
	t.Cleanup(am.Close)
	runner, err := NewRunner(spec, store, noopDLQ{}, am)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	if err := runner.Start(context.Background()); err != nil {
		t.Fatalf("first Start: %v", err)
	}
	deadline := time.Now().Add(time.Second)
	for writes.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if err := runner.Stop(); err != nil {
		t.Fatalf("first Stop: %v", err)
	}
	runner.Wait()
	if cp, err := store.Load(context.Background(), spec.Name); err != nil || cp == nil {
		t.Fatalf("first checkpoint = %#v, err=%v; want durable checkpoint", cp, err)
	}

	beforeRestart := writes.Load()
	if err := runner.Start(context.Background()); err != nil {
		t.Fatalf("second Start: %v", err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for writes.Load() < beforeRestart+5 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if err := runner.Stop(); err != nil {
		t.Fatalf("second Stop: %v", err)
	}
	runner.Wait()

	if got := writes.Load() - beforeRestart; got < 5 {
		t.Fatalf("records written after restart = %d, want >= 5 (must exceed burst=2)", got)
	}
	if got := opens.Load(); got != 2 {
		t.Fatalf("source instances opened = %d, want 2 fresh generations", got)
	}
	if stats := runner.Stats(); stats.RecordsFailed != 0 || stats.RecordsDLQ != 0 {
		t.Fatalf("second-run failures/dlq = %d/%d, want 0/0", stats.RecordsFailed, stats.RecordsDLQ)
	}
}

type restartRateLimiterSource struct {
	opens *atomic.Int32
}

func (*restartRateLimiterSource) Name() string { return "restart-rate-limiter-source" }
func (s *restartRateLimiterSource) Open(_ context.Context, cp *core.Checkpoint) (core.RecordReader, error) {
	s.opens.Add(1)
	var offset int64
	if cp != nil && len(cp.Position) > 0 {
		if _, err := fmt.Sscan(string(cp.Position), &offset); err != nil {
			return nil, err
		}
	}
	return &restartRateLimiterReader{offset: offset}, nil
}

type restartRateLimiterReader struct{ offset int64 }

func (r *restartRateLimiterReader) Read(ctx context.Context) (core.Record, error) {
	select {
	case <-ctx.Done():
		return core.Record{}, ctx.Err()
	default:
	}
	r.offset++
	return core.Record{Data: map[string]any{"id": r.offset}, Metadata: core.Metadata{Offset: r.offset}}, nil
}
func (r *restartRateLimiterReader) ReadBatch(ctx context.Context, n int) ([]core.Record, error) {
	out := make([]core.Record, 0, n)
	for i := 0; i < n; i++ {
		rec, err := r.Read(ctx)
		if err != nil {
			return out, err
		}
		out = append(out, rec)
	}
	return out, nil
}
func (r *restartRateLimiterReader) Snapshot(context.Context) (core.Checkpoint, error) {
	return core.Checkpoint{Source: "restart-rate-limiter-source", Position: []byte(fmt.Sprint(r.offset))}, nil
}
func (r *restartRateLimiterReader) CheckpointForRecord(_ context.Context, rec core.Record) (core.Checkpoint, error) {
	return core.Checkpoint{Source: "restart-rate-limiter-source", Position: []byte(fmt.Sprint(rec.Metadata.Offset))}, nil
}
func (*restartRateLimiterReader) Close() error { return nil }

type restartRateLimiterSink struct{ writes *atomic.Int32 }

func (*restartRateLimiterSink) Name() string               { return "restart-rate-limiter-sink" }
func (*restartRateLimiterSink) Open(context.Context) error { return nil }
func (s *restartRateLimiterSink) Write(_ context.Context, records []core.Record) error {
	s.writes.Add(int32(len(records)))
	return nil
}
func (*restartRateLimiterSink) Close() error { return nil }

func TestRunnerCanRestartAfterCompletedCheckpointReset(t *testing.T) {
	spec, _ := makeRunnerSpec(t, 5)
	spec.CheckpointIntervalSec = 3600
	store := newMemoryCPStore()
	am := alert.NewManager()
	t.Cleanup(am.Close)
	r, err := NewRunner(spec, store, noopDLQ{}, am)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := r.Start(ctx); err != nil {
		t.Fatalf("first Start: %v", err)
	}
	r.Wait()
	if r.Status() != StatusCompleted {
		t.Fatalf("first status = %s, want completed (stats=%#v)", r.Status(), r.Stats())
	}
	if got := r.Stats().RecordsWritten; got != 5 {
		t.Fatalf("first RecordsWritten = %d, want 5", got)
	}

	if err := store.Delete(context.Background(), spec.Name); err != nil {
		t.Fatalf("Delete checkpoint: %v", err)
	}
	if err := r.Start(ctx); err != nil {
		t.Fatalf("second Start: %v", err)
	}
	r.Wait()
	if r.Status() != StatusCompleted {
		t.Fatalf("second status = %s, want completed (stats=%#v)", r.Status(), r.Stats())
	}
	stats := r.Stats()
	if stats.RecordsWritten != 5 {
		t.Fatalf("second RecordsWritten = %d, want 5", stats.RecordsWritten)
	}
	if stats.LastCheckpoint.IsZero() {
		t.Fatal("second LastCheckpoint is zero, want checkpoint after replay")
	}
	cp, err := store.Load(context.Background(), spec.Name)
	if err != nil {
		t.Fatalf("Load second checkpoint: %v", err)
	}
	if cp == nil {
		t.Fatal("second checkpoint was not persisted after replay")
	}
	if strings.Contains(stats.LastError, "close of closed channel") {
		t.Fatalf("second LastError = %q", stats.LastError)
	}
}

func TestRunnerCheckpointIncludesStateSnapshotVersions(t *testing.T) {
	store := newMemoryCPStore()
	r := newCheckpointWriteBatchRunner(t, core.TransformChain{
		stateSnapshotTransform{node: "window-0", version: "state-v1"},
	}, store, noopDLQ{})

	r.writeBatch(context.Background(), checkpointTestBatch())

	cp, err := store.Load(context.Background(), r.spec.Name)
	if err != nil {
		t.Fatalf("Load checkpoint: %v", err)
	}
	if cp == nil {
		t.Fatal("checkpoint not saved")
	}
	env, ok, err := checkpoint.ParseEnvelope(cp.Position)
	if err != nil {
		t.Fatalf("ParseEnvelope: %v", err)
	}
	if !ok {
		t.Fatalf("checkpoint position not wrapped in envelope: %s", cp.Position)
	}
	if env.State["window-0"] != "state-v1" {
		t.Fatalf("state versions = %#v", env.State)
	}
	if string(env.Source) != `{"offset":2}` {
		t.Fatalf("source position = %s, want offset 2", env.Source)
	}
	if env.SinkCommit["acknowledged"] != true || env.SinkCommit["sink"] != "recording" {
		t.Fatalf("sink commit metadata = %#v", env.SinkCommit)
	}
	if env.SinkCommit["last_batch_sha256"] == "" {
		t.Fatalf("sink commit batch digest missing: %#v", env.SinkCommit)
	}
}

func TestRunnerFlushesThrottledCheckpointWhenStreamBecomesIdle(t *testing.T) {
	store := newMemoryCPStore()
	r := newCheckpointWriteBatchRunner(t, nil, store, noopDLQ{})
	r.checkpointInterval = 20 * time.Millisecond
	r.lastCheckpointSave = time.Now()

	r.writeBatch(context.Background(), checkpointTestBatch())
	if checkpointSaved(t, store, r.spec.Name) {
		t.Fatal("checkpoint saved before checkpoint interval elapsed")
	}
	if len(r.pendingCheckpointProcessed) == 0 {
		t.Fatal("latest sink-acknowledged boundary was not retained while checkpoint was throttled")
	}

	time.Sleep(30 * time.Millisecond)
	if ok := r.flushPendingCheckpoint(context.Background(), false); !ok {
		t.Fatal("flushPendingCheckpoint() = false")
	}
	cp, err := store.Load(context.Background(), r.spec.Name)
	if err != nil {
		t.Fatalf("Load checkpoint: %v", err)
	}
	if cp == nil {
		t.Fatal("idle stream did not persist pending checkpoint after interval")
	}
	env, ok, err := checkpoint.ParseEnvelope(cp.Position)
	if err != nil || !ok {
		t.Fatalf("ParseEnvelope() ok=%v err=%v position=%s", ok, err, cp.Position)
	}
	if string(env.Source) != `{"offset":2}` {
		t.Fatalf("source position = %s, want latest offset 2", env.Source)
	}
	if len(r.pendingCheckpointProcessed) != 0 || len(r.pendingCheckpointCommitted) != 0 {
		t.Fatal("pending checkpoint boundary was not cleared after durable save")
	}
}

func TestRunnerDoesNotCheckpointWhenStateSnapshotFails(t *testing.T) {
	store := newMemoryCPStore()
	r := newCheckpointWriteBatchRunner(t, core.TransformChain{
		failingStateSnapshotTransform{},
	}, store, noopDLQ{})

	r.writeBatch(context.Background(), checkpointTestBatch())

	if checkpointSaved(t, store, r.spec.Name) {
		t.Fatal("checkpoint advanced after state snapshot failed")
	}
}

func TestRunnerDoesNotCheckpointWhenSinkCommitMetadataFails(t *testing.T) {
	store := newMemoryCPStore()
	r := newCheckpointWriteBatchRunner(t, nil, store, noopDLQ{})
	r.sink = &commitMetadataFailSink{}

	r.writeBatch(context.Background(), checkpointTestBatch())

	if checkpointSaved(t, store, r.spec.Name) {
		t.Fatal("checkpoint advanced after sink commit metadata collection failed")
	}
}

func TestUnwrapCheckpointForSourceExtractsEnvelopeSource(t *testing.T) {
	raw, err := checkpoint.BuildEnvelope(json.RawMessage(`{"offset":42}`), map[string]string{"window-0": "v1"}, nil)
	if err != nil {
		t.Fatalf("BuildEnvelope: %v", err)
	}
	cp := &core.Checkpoint{JobName: "p", Position: raw}

	got, err := checkpoint.UnwrapForSource(cp)
	if err != nil {
		t.Fatalf("UnwrapForSource: %v", err)
	}

	if string(got.Position) != `{"offset":42}` {
		t.Fatalf("unwrapped position = %s", got.Position)
	}
	if string(cp.Position) != string(raw) {
		t.Fatalf("unwrap mutated original checkpoint: %s", cp.Position)
	}
}

// TestRunnerDLQOnSinkFailure verifies that when the sink fails, the records
// are routed to DLQ.
func TestRunnerDLQOnSinkFailure(t *testing.T) {
	tmpDir := t.TempDir()
	spec := &Spec{
		Name:                  "dlq-test",
		Source:                SourceSpec{Type: "demo", Config: map[string]any{"interval_ms": 1, "count": 3, "fields": []map[string]any{{"name": "v", "type": "counter"}}}},
		Sink:                  SinkSpec{Type: "file_sink", Config: map[string]any{"path": filepath.Join(tmpDir, "out.jsonl"), "format": "json"}},
		BatchSize:             2,
		CheckpointIntervalSec: 1,
		Retry:                 &RetrySpec{MaxAttempts: 1, InitialIntervalMs: 1, MaxIntervalMs: 1},
	}
	dlq := &captureDLQ{}
	store := newMemoryCPStore()

	r, err := NewRunner(spec, store, dlq, alert.NewManager())
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	// Replace sink with an always-failing one.
	failingSink := &recordingSink{alwaysFail: true}
	r.sink = failingSink

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := r.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	r.Wait()

	dlq.mu.Lock()
	defer dlq.mu.Unlock()
	if len(dlq.entries) == 0 {
		t.Errorf("expected DLQ entries on sink failure, got 0 (sink calls=%d)", atomic.LoadInt32(&failingSink.calls))
	}
}

// TestRunnerPanicRecovery verifies a panic in sink Write is recovered
// and recorded as LastError.
func TestRunnerPanicRecovery(t *testing.T) {
	tmpDir := t.TempDir()
	spec := &Spec{
		Name:                  "panic-test",
		Source:                SourceSpec{Type: "demo", Config: map[string]any{"interval_ms": 1, "count": 5, "fields": []map[string]any{{"name": "v", "type": "counter"}}}},
		Sink:                  SinkSpec{Type: "file_sink", Config: map[string]any{"path": filepath.Join(tmpDir, "out.jsonl"), "format": "json"}},
		BatchSize:             2,
		CheckpointIntervalSec: 1,
	}
	r, err := NewRunner(spec, newMemoryCPStore(), noopDLQ{}, alert.NewManager())
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	r.sink = &panicSink{}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := r.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	r.Wait()

	stats := r.Stats()
	if stats.LastError == "" {
		t.Errorf("expected LastError to be set after panic, got empty")
	}
	// Status should be a terminal state (completed/stopped/failed), not running.
	if r.Status() == StatusRunning {
		t.Errorf("Status = running, want terminal after panic")
	}
}

type panicSink struct{}

func (s *panicSink) Name() string                                   { return "panic" }
func (s *panicSink) Open(_ context.Context) error                   { return nil }
func (s *panicSink) Write(_ context.Context, _ []core.Record) error { panic("injected panic") }
func (s *panicSink) Close() error                                   { return nil }

// TestRunnerStatsAreConsistent verifies Stats() returns a consistent snapshot
// (no race between Stats() and concurrent writes).
func TestRunnerStatsAreConsistent(t *testing.T) {
	spec, _ := makeRunnerSpec(t, 5)
	store := newMemoryCPStore()
	r, err := NewRunner(spec, store, noopDLQ{}, alert.NewManager())
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	_ = r.Start(ctx)

	done := make(chan struct{})
	go func() {
		for {
			select {
			case <-done:
				return
			default:
				_ = r.Stats()
			}
		}
	}()
	time.Sleep(200 * time.Millisecond)
	close(done)
	r.Stop()
}

// TestRunnerStatsCounters verifies that after completion, the stats reflect
// the records processed.
func TestRunnerStatsCounters(t *testing.T) {
	spec, _ := makeRunnerSpec(t, 3)
	store := newMemoryCPStore()
	r, err := NewRunner(spec, store, noopDLQ{}, alert.NewManager())
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := r.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	r.Wait()

	stats := r.Stats()
	if stats.RecordsRead == 0 {
		t.Error("expected RecordsRead > 0, got 0")
	}
	if stats.RecordsWritten == 0 {
		t.Error("expected RecordsWritten > 0, got 0")
	}
	if stats.RecordsRead != stats.RecordsWritten {
		t.Errorf("read/written mismatch: read=%d written=%d", stats.RecordsRead, stats.RecordsWritten)
	}
}

// TestRunnerStopIsIdempotent verifies Stop can be called multiple times safely.
func TestRunnerStopIsIdempotent(t *testing.T) {
	spec, _ := makeRunnerSpec(t, 100)
	r, _ := NewRunner(spec, newMemoryCPStore(), noopDLQ{}, alert.NewManager())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = r.Start(ctx)
	_ = r.Stop()
	_ = r.Stop()
	_ = r.Stop()
}

func TestRunnerUsesSourceReadBatchForMySQLBatch(t *testing.T) {
	reader := &batchCountingReader{batches: [][]core.Record{{
		{Data: map[string]any{"id": 1}, Metadata: core.Metadata{Offset: 1}},
		{Data: map[string]any{"id": 2}, Metadata: core.Metadata{Offset: 2}},
		{Data: map[string]any{"id": 3}, Metadata: core.Metadata{Offset: 3}},
		{Data: map[string]any{"id": 4}, Metadata: core.Metadata{Offset: 4}},
		{Data: map[string]any{"id": 5}, Metadata: core.Metadata{Offset: 5}},
	}}}
	sink := &recordingSink{}
	am := alert.NewManager()
	t.Cleanup(am.Close)
	done := make(chan struct{})
	r := &Runner{
		spec:               &Spec{Name: "batch-read", Source: SourceSpec{Type: "mysql_batch"}},
		reader:             reader,
		sink:               sink,
		transforms:         core.TransformChain{},
		batchSize:          3,
		flushInterval:      time.Hour,
		backpressureBuffer: 10,
		alertManager:       am,
		logBuf:             NewLogBuffer(20),
		done:               done,
		inflightBatch:      newInflightBatchTracker(),
	}
	r.retryConfig.MaxAttempts = 1

	r.runLoop(context.Background(), done)

	if got := atomic.LoadInt32(&reader.readCalls); got != 0 {
		t.Fatalf("Read() calls = %d, want 0", got)
	}
	if got := atomic.LoadInt32(&reader.batchCalls); got == 0 {
		t.Fatal("ReadBatch() was not called")
	}
	if got := atomic.LoadInt32(&sink.calls); got != 2 {
		t.Fatalf("sink Write calls = %d, want 2 batches (3 + final 2)", got)
	}
}

// slowSink blocks each Write call until releaseCh is closed or receives a
// value, then records the observed ctx error (if any). It is used to verify
// that Stop() during an in-flight writeBatch does not cancel the commit ctx
// passed to sink.Write / dlqWriter.WriteDLQ / checkpointStore.Save.
type slowSink struct {
	entered  chan struct{}
	release  chan struct{}
	writeErr atomic.Value // string — observed ctx.Err() string ("nil" if nil)
}

func newSlowSink() *slowSink {
	return &slowSink{
		entered: make(chan struct{}, 16),
		release: make(chan struct{}),
	}
}
func (s *slowSink) Name() string               { return "slow" }
func (s *slowSink) Open(context.Context) error { return nil }
func (s *slowSink) Close() error               { return nil }
func (s *slowSink) Write(ctx context.Context, _ []core.Record) error {
	s.entered <- struct{}{}
	<-s.release
	err := ctx.Err()
	if err == nil {
		s.writeErr.Store("nil")
	} else {
		s.writeErr.Store(err.Error())
	}
	return nil
}

// TestRunnerStopDuringWriteBatchDoesNotCancelCommit verifies that calling
// Stop() while a writeBatch is in progress does not cancel the context
// observed by the in-flight sink write. This is the regression test for the
// shutdown race that surfaced as spurious "context canceled" errors from
// sink.Write / dlqWriter.WriteDLQ / checkpointStore.Save during pipeline stop.
func TestRunnerStopDuringWriteBatchDoesNotCancelCommit(t *testing.T) {
	spec, _ := makeRunnerSpec(t, 2)
	store := newMemoryCPStore()
	r, err := NewRunner(spec, store, noopDLQ{}, alert.NewManager())
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	slow := newSlowSink()
	r.sink = slow

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Wait until the sink is mid-Write, then Stop() while it is still
	// blocked. The commit ctx passed to Write must NOT be cancelled.
	select {
	case <-slow.entered:
	case <-time.After(3 * time.Second):
		_ = r.Stop()
		t.Fatal("sink.Write was never called within timeout")
	}

	stopDone := make(chan struct{})
	go func() {
		_ = r.Stop()
		close(stopDone)
	}()

	// Give Stop() a moment to observe the inflight batch, then release the
	// sink and confirm the write observed a non-cancelled ctx.
	time.Sleep(100 * time.Millisecond)
	close(slow.release)

	select {
	case <-stopDone:
	case <-time.After(40 * time.Second):
		t.Fatal("Stop() did not return within 40s")
	}

	got, _ := slow.writeErr.Load().(string)
	if got != "nil" {
		t.Fatalf("sink.Write observed ctx.Err() = %q, want nil — Stop() must not cancel the in-flight commit ctx", got)
	}
}

// TestRunnerStopDuringDLQWriteDoesNotCancelCommit verifies the same guarantee
// for the DLQ writer path: an in-flight DLQ write during Stop() must observe
// an uncancelled commit ctx, so the at-least-once DLQ delivery is preserved.
func TestRunnerStopDuringDLQWriteDoesNotCancelCommit(t *testing.T) {
	store := newMemoryCPStore()
	// Construct a runner that routes every record through a failing sink
	// straight into the DLQ. We avoid Start() and instead invoke writeBatch
	// directly to deterministically exercise the DLQ path while "stopping".
	r := newCheckpointWriteBatchRunner(t, nil, store, nil)
	// Replace the DLQ writer with a capture+slow variant.
	slow := &slowCaptureDLQ{entered: make(chan struct{}, 8), release: make(chan struct{})}
	r.dlqWriter = slow
	// Make the sink always fail so records go to DLQ.
	r.sink = &recordingSink{alwaysFail: true}
	// retry.Config zero-value would make retry.Do attempt 0 times and return
	// nil; configure a single attempt so the sink error surfaces to the DLQ
	// routing path.
	r.retryConfig.MaxAttempts = 1

	ctx, cancel := context.WithCancel(context.Background())
	stopDone := make(chan error, 1)
	go func() {
		r.writeBatch(ctx, checkpointTestBatch())
		stopDone <- nil
	}()

	select {
	case <-slow.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("DLQ write was never entered")
	}
	// Simulate Stop()'s cancellation of the loop ctx while the DLQ write
	// is blocked. writeBatch's commit ctx is derived from Background() so
	// the DLQ writer must not observe a cancellation.
	cancel()
	close(slow.release)
	<-stopDone

	if got := slow.observedErr.Load(); got != nil && got != "nil" {
		t.Fatalf("DLQ WriteDLQ observed ctx.Err() = %v, want nil", got)
	}
}

type slowCaptureDLQ struct {
	entered     chan struct{}
	release     chan struct{}
	observedErr atomic.Value // string
}

func (d *slowCaptureDLQ) WriteDLQ(ctx context.Context, _ DLQEntry) error {
	d.entered <- struct{}{}
	<-d.release
	err := ctx.Err()
	if err == nil {
		d.observedErr.Store("nil")
	} else {
		d.observedErr.Store(err.Error())
	}
	return nil
}
func (d *slowCaptureDLQ) Close() error { return nil }

// batchDeadlineSink fails BATCH writes by draining the supplied context
// (simulating a slow batch that exhausts the 30s commitCtx budget, BUG-5)
// but succeeds on single-record writes, modelling a transient batch timeout
// where individual records are actually writable.
type batchDeadlineSink struct {
	batchCalls int32
	singleOK   int32
}

func (s *batchDeadlineSink) Name() string               { return "batch-deadline" }
func (s *batchDeadlineSink) Open(context.Context) error { return nil }
func (s *batchDeadlineSink) Write(ctx context.Context, recs []core.Record) error {
	if len(recs) > 1 {
		atomic.AddInt32(&s.batchCalls, 1)
		<-ctx.Done() // drain the commit budget like a hung/slow sink
		return ctx.Err()
	}
	atomic.AddInt32(&s.singleOK, 1)
	return nil
}
func (s *batchDeadlineSink) Close() error { return nil }

// TestRunnerIsolationUsesFreshContextAfterCommitBudgetExhausted is the BUG-5
// regression: when the batch write exhausts the commitCtx budget while the
// runner itself is still running (runCtx has no deadline), single-row
// isolation must derive a FRESH deadline and recover the writable records
// instead of failing every record against the expired commitCtx and flooding
// the DLQ.
func TestRunnerIsolationUsesFreshContextAfterCommitBudgetExhausted(t *testing.T) {
	store := newMemoryCPStore()
	dlq := &captureDLQ{}
	sink := &batchDeadlineSink{}
	r := newCheckpointWriteBatchRunner(t, nil, store, dlq)
	r.sink = sink
	r.retryConfig.MaxAttempts = 1

	// No deadline on the runner context: the pipeline is alive; only the
	// per-batch commit budget should expire inside writeBatch.
	r.writeBatch(context.Background(), checkpointTestBatch())

	if got := atomic.LoadInt32(&sink.batchCalls); got < 1 {
		t.Fatalf("batch sink calls = %d, want >= 1", got)
	}
	if int(atomic.LoadInt32(&sink.singleOK)) != len(checkpointTestBatch()) {
		t.Fatalf("single-record writes = %d, want %d (isolation must recover records with a fresh deadline)", atomic.LoadInt32(&sink.singleOK), len(checkpointTestBatch()))
	}
	stats := r.Stats()
	if stats.RecordsWritten != int64(len(checkpointTestBatch())) || stats.RecordsFailed != 0 || stats.RecordsDLQ != 0 {
		t.Fatalf("stats written/failed/dlq = %d/%d/%d, want %d/0/0", stats.RecordsWritten, stats.RecordsFailed, stats.RecordsDLQ, len(checkpointTestBatch()))
	}
	dlq.mu.Lock()
	defer dlq.mu.Unlock()
	if len(dlq.entries) != 0 {
		t.Fatalf("DLQ entries = %d, want 0 (transient batch timeout must not flood the DLQ)", len(dlq.entries))
	}
	// Isolation recovered every record into the sink, so the batch boundary is
	// fully durable and may advance. This is the invariant shared with the
	// source/transform/identity paths: a boundary advances only after every
	// record in it reached a durable destination.
	if !checkpointSaved(t, store, r.spec.Name) {
		t.Fatal("checkpoint did not advance after isolation recovered every record (fully durable batch)")
	}
}

// TestRunnerIsolationCheckpointFollowsDLQDurability pins the two halves of the
// sink-failure boundary contract:
//
//   - every failed record is durably in the DLQ  -> checkpoint advances, so a
//     poison record cannot hold the source position forever (previously it did,
//     producing an unbounded replay window and duplicate DLQ rows per restart);
//   - the DLQ write failed -> checkpoint stays blocked and the entry is queued
//     for retry, so the record can never be silently acknowledged.
func TestRunnerIsolationCheckpointFollowsDLQDurability(t *testing.T) {
	t.Run("durable dlq advances checkpoint", func(t *testing.T) {
		store := newMemoryCPStore()
		dlq := &captureDLQ{}
		r := newCheckpointWriteBatchRunner(t, nil, store, dlq)
		r.sink = &recordingSink{alwaysFail: true}
		r.retryConfig.MaxAttempts = 1

		r.writeBatch(context.Background(), checkpointTestBatch())

		dlq.mu.Lock()
		gotEntries := len(dlq.entries)
		attempt := 0
		if gotEntries > 0 {
			attempt = dlq.entries[0].Attempt
		}
		dlq.mu.Unlock()
		if gotEntries != len(checkpointTestBatch()) {
			t.Fatalf("DLQ entries = %d, want %d", gotEntries, len(checkpointTestBatch()))
		}
		if attempt != 1 {
			t.Fatalf("DLQ entry attempt = %d, want 1 (first capture must not be zero)", attempt)
		}
		if !checkpointSaved(t, store, r.spec.Name) {
			t.Fatal("checkpoint did not advance although every failed record is durably in the DLQ")
		}
	})

	t.Run("dlq write failure blocks checkpoint and queues retry", func(t *testing.T) {
		store := newMemoryCPStore()
		dlq := failingDLQ{err: errors.New("metadata store unavailable")}
		r := newCheckpointWriteBatchRunner(t, nil, store, dlq)
		r.sink = &recordingSink{alwaysFail: true}
		r.retryConfig.MaxAttempts = 1

		r.writeBatch(context.Background(), checkpointTestBatch())

		if checkpointSaved(t, store, r.spec.Name) {
			t.Fatal("checkpoint advanced although DLQ persistence failed (record would be lost)")
		}
		r.mu.RLock()
		queued := len(r.pendingDLQ)
		blocked := r.checkpointBlocked
		r.mu.RUnlock()
		if queued == 0 {
			t.Fatal("failed DLQ write was not queued for retry")
		}
		if !blocked {
			t.Fatal("checkpoint block was not recorded after DLQ persistence failure")
		}
	})
}

// TestRunnerDLQRetryRecoversCheckpointBlock verifies the block is recoverable
// without a restart: a later successful flush persists the queued entries and
// clears the block, after which a new batch may checkpoint.
func TestRunnerDLQRetryRecoversCheckpointBlock(t *testing.T) {
	store := newMemoryCPStore()
	dlq := &flakyDLQ{failing: true}
	r := newCheckpointWriteBatchRunner(t, nil, store, dlq)
	r.sink = &recordingSink{alwaysFail: true}
	r.retryConfig.MaxAttempts = 1

	r.writeBatch(context.Background(), checkpointTestBatch())
	if checkpointSaved(t, store, r.spec.Name) {
		t.Fatal("checkpoint advanced while the DLQ was failing")
	}
	r.mu.RLock()
	blockedBefore := r.checkpointBlocked
	r.mu.RUnlock()
	if !blockedBefore {
		t.Fatal("checkpoint block missing after DLQ failure")
	}

	// The DLQ recovers; a sink that now accepts records lets the next batch
	// advance the boundary after the queued entries are flushed.
	dlq.setFailing(false)
	r.sink = &recordingSink{}
	r.writeBatch(context.Background(), checkpointTestBatch())

	r.mu.RLock()
	queued := len(r.pendingDLQ)
	blockedAfter := r.checkpointBlocked
	r.mu.RUnlock()
	if queued != 0 {
		t.Fatalf("pending DLQ queue = %d, want 0 after the DLQ recovered", queued)
	}
	if blockedAfter {
		t.Fatal("checkpoint block was not cleared after the queued DLQ entries became durable")
	}
	if !checkpointSaved(t, store, r.spec.Name) {
		t.Fatal("checkpoint did not advance after DLQ recovery")
	}
}

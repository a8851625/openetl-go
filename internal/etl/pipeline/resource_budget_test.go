package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/alert"
	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/resourcebudget"
)

type budgetProbeSink struct {
	mu      sync.Mutex
	entered chan struct{}
	unblock chan struct{}
	once    sync.Once
	written int
	batches []int
	keys    map[string]bool
}

func (*budgetProbeSink) Name() string               { return "budget-probe" }
func (*budgetProbeSink) Open(context.Context) error { return nil }
func (*budgetProbeSink) Close() error               { return nil }
func (s *budgetProbeSink) Write(ctx context.Context, records []core.Record) error {
	if s.entered != nil {
		s.once.Do(func() { close(s.entered) })
	}
	if s.unblock != nil {
		select {
		case <-s.unblock:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s.mu.Lock()
	s.written += len(records)
	if s.keys == nil {
		s.keys = map[string]bool{}
	}
	for _, record := range records {
		s.keys[fmt.Sprint(record.Data["id"])] = true
	}
	s.batches = append(s.batches, len(records))
	s.mu.Unlock()
	return nil
}

func budgetFileSpec(t *testing.T, rows, size int) *Spec {
	t.Helper()
	dir := t.TempDir()
	var data strings.Builder
	for i := 0; i < rows; i++ {
		fmt.Fprintf(&data, "{\"id\":%d,\"value\":%q}\n", i, strings.Repeat("x", size))
	}
	input := filepath.Join(dir, "input.jsonl")
	if err := os.WriteFile(input, []byte(data.String()), 0600); err != nil {
		t.Fatal(err)
	}
	return &Spec{Name: "budget-file", Source: SourceSpec{Type: "file", Config: map[string]any{"path": input, "format": "json"}}, Sink: SinkSpec{Type: "file_sink", Config: map[string]any{"output_dir": filepath.Join(dir, "out"), "format": "jsonl"}}, BatchSize: 1, BackpressureBuffer: 10, CheckpointIntervalSec: 1, ResourceBudget: &resourcebudget.Limits{MaxInFlightRecords: 2, MaxInFlightBytes: 8192, MaxBatchRecords: 1, MaxBatchBytes: 4096, MaxParallelism: 1}}
}
func awaitBudgetRunner(t *testing.T, r RunnerInterface) {
	t.Helper()
	select {
	case <-r.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("budget run did not terminate")
	}
}

func TestResourceBudgetSlowSinkBackpressureAndRestart(t *testing.T) {
	spec := budgetFileSpec(t, 10, 64)
	am := alert.NewManager()
	defer am.Close()
	store := newMemoryCPStore()
	r, err := NewRunner(spec, store, noopDLQ{}, am)
	if err != nil {
		t.Fatal(err)
	}
	probe := &budgetProbeSink{entered: make(chan struct{}), unblock: make(chan struct{})}
	r.sink = probe
	if err = r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	<-probe.entered
	deadline := time.Now().Add(time.Second)
	for r.MetricsSnapshot().ResourceBudget.Waiters == 0 {
		if time.Now().After(deadline) {
			t.Fatal("slow sink caused no visible backpressure")
		}
		time.Sleep(time.Millisecond)
	}
	snapshot := r.MetricsSnapshot().ResourceBudget
	if snapshot.InFlightRecords > 2 || snapshot.InFlightBytes > 8192 || snapshot.HighWaterRecords != 2 {
		t.Fatalf("in-flight exceeded configured limit: %+v", snapshot)
	}
	close(probe.unblock)
	awaitBudgetRunner(t, r)
	if r.Stats().RecordsWritten != 10 || r.MetricsSnapshot().ResourceBudget.InFlightRecords != 0 || r.MetricsSnapshot().ResourceBudget.InFlightBytes != 0 {
		t.Fatalf("records lost or leases retained: %+v %+v", r.Stats(), r.MetricsSnapshot().ResourceBudget)
	}
	// Rebuild actual source/sink on restart; committed file position remains usable.
	if err = r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	awaitBudgetRunner(t, r)
	if r.MetricsSnapshot().ResourceBudget.InFlightRecords != 0 || r.Status() == StatusFailed {
		t.Fatalf("budget restart leaked or failed: %+v", r.Stats())
	}
}
func TestResourceBudgetOversizedInputLeavesCheckpoint(t *testing.T) {
	spec := budgetFileSpec(t, 1, 5000)
	am := alert.NewManager()
	defer am.Close()
	store := newMemoryCPStore()
	r, err := NewRunner(spec, store, noopDLQ{}, am)
	if err != nil {
		t.Fatal(err)
	}
	if err = r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	awaitBudgetRunner(t, r)
	cp, err := store.Load(context.Background(), spec.Name)
	if err != nil || cp != nil || r.Status() != StatusFailed || r.Stats().LastErrorCode != "resource_budget_exceeded" || r.Stats().RecordsWritten != 0 {
		t.Fatalf("oversize acknowledged: cp=%+v stats=%+v err=%v", cp, r.Stats(), err)
	}
	if snapshot := r.MetricsSnapshot().ResourceBudget; snapshot.InFlightBytes != 0 || snapshot.InFlightRecords != 0 {
		t.Fatalf("rejected record lease retained: %+v", snapshot)
	}
}

type budgetExpandTransform struct{}

func (budgetExpandTransform) Name() string { return "budget-expand" }
func (budgetExpandTransform) Apply(_ context.Context, rec core.Record) (core.Record, error) {
	return rec, nil
}
func (budgetExpandTransform) ApplyBatch(_ context.Context, recs []core.Record) ([]core.Record, error) {
	return append(recs, recs...), nil
}
func TestResourceBudgetRejectsTransformExpansionBeforeSink(t *testing.T) {
	spec := budgetFileSpec(t, 1, 20)
	am := alert.NewManager()
	defer am.Close()
	store := newMemoryCPStore()
	r, err := NewRunner(spec, store, noopDLQ{}, am)
	if err != nil {
		t.Fatal(err)
	}
	probe := &budgetProbeSink{}
	r.sink = probe
	r.transforms = core.TransformChain{budgetExpandTransform{}}
	if err = r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	awaitBudgetRunner(t, r)
	cp, err := store.Load(context.Background(), spec.Name)
	if err != nil || cp != nil || probe.written != 0 || r.Stats().LastErrorCode != "resource_budget_exceeded" {
		t.Fatalf("expansion escaped budget: cp=%+v written=%d stats=%+v", cp, probe.written, r.Stats())
	}
}
func TestResourceBudgetSpecRoundTripAndBounds(t *testing.T) {
	spec := budgetFileSpec(t, 1, 20)
	encoded, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	var restored Spec
	if err = json.Unmarshal(encoded, &restored); err != nil || restored.ResourceBudget == nil || *restored.ResourceBudget != *spec.ResourceBudget {
		t.Fatalf("budget round trip: %+v err=%v", restored.ResourceBudget, err)
	}
	restored.BatchSize = 2
	if err = ValidateResourceBudget(&restored); err == nil {
		t.Fatal("configured batch above hard cap accepted")
	}
	if err = json.Unmarshal([]byte(`{"max_in_flight_records":2}`), &resourcebudget.Limits{}); err == nil {
		t.Fatal("misspelled hard limit ignored")
	}
}

func TestResourceBudgetParallelSharesOnePool(t *testing.T) {
	spec := budgetFileSpec(t, 8, 20)
	spec.Parallelism = &ParallelismConfig{Count: 2}
	spec.ResourceBudget.MaxParallelism = 2
	am := alert.NewManager()
	defer am.Close()
	runner, err := NewParallelRunner(spec, newMemoryCPStore(), noopDLQ{}, am)
	if err != nil {
		t.Fatal(err)
	}
	if err = runner.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	awaitBudgetRunner(t, runner)
	if runner.Instance(0).resourcePool != runner.Instance(1).resourcePool {
		t.Fatal("shards did not share pipeline budget")
	}
	snapshot := runner.MetricsSnapshot().ResourceBudget
	if snapshot == nil || snapshot.InFlightRecords != 0 || snapshot.InFlightBytes != 0 || snapshot.HighWaterRecords > 2 || runner.Stats().RecordsWritten != 8 {
		t.Fatalf("shared budget or shard delivery: %+v stats=%+v", snapshot, runner.Stats())
	}
}
func TestResourceBudgetCancelBlockedProducerNoLeaseLeak(t *testing.T) {
	spec := budgetFileSpec(t, 10, 20)
	am := alert.NewManager()
	defer am.Close()
	store := newMemoryCPStore()
	r, err := NewRunner(spec, store, noopDLQ{}, am)
	if err != nil {
		t.Fatal(err)
	}
	probe := &budgetProbeSink{entered: make(chan struct{}), unblock: make(chan struct{})}
	r.sink = probe
	if err = r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	<-probe.entered
	deadline := time.Now().Add(time.Second)
	for r.MetricsSnapshot().ResourceBudget.Waiters == 0 {
		if time.Now().After(deadline) {
			t.Fatal("producer did not block")
		}
		time.Sleep(time.Millisecond)
	}
	stopped := make(chan error, 1)
	go func() { stopped <- r.Stop() }()
	close(probe.unblock)
	select {
	case err = <-stopped:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("stop deadlocked with budget waiter")
	}
	awaitBudgetRunner(t, r)
	snapshot := r.MetricsSnapshot().ResourceBudget
	if snapshot.InFlightRecords != 0 || snapshot.InFlightBytes != 0 || snapshot.Waiters != 0 {
		t.Fatalf("cancellation leaked retained records: %+v", snapshot)
	}
	// Start a fresh runtime on the committed cursor. Business-key union proves
	// canceled read-ahead remains replayable instead of being silently skipped.
	resumed, err := NewRunner(spec, store, noopDLQ{}, am)
	if err != nil {
		t.Fatal(err)
	}
	resumed.sink = probe
	if err = resumed.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	awaitBudgetRunner(t, resumed)
	if len(probe.keys) != 10 {
		t.Fatalf("cancel/restart lost business keys: %d", len(probe.keys))
	}
	if err = store.Delete(context.Background(), spec.Name); err != nil {
		t.Fatal(err)
	}
	reset, err := NewRunner(spec, store, noopDLQ{}, am)
	if err != nil {
		t.Fatal(err)
	}
	reset.sink = probe
	if err = reset.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	awaitBudgetRunner(t, reset)
	if reset.Stats().RecordsWritten != 10 || reset.MetricsSnapshot().ResourceBudget.InFlightRecords != 0 {
		t.Fatalf("reset replay incomplete: %+v", reset.Stats())
	}

}

func TestResourceBudgetSplitsInputBatchByBytes(t *testing.T) {
	spec := budgetFileSpec(t, 6, 350)
	spec.BatchSize = 2
	spec.ResourceBudget.MaxBatchRecords = 2
	spec.ResourceBudget.MaxInFlightRecords = 4
	spec.ResourceBudget.MaxBatchBytes = 1000
	am := alert.NewManager()
	defer am.Close()
	runner, err := NewRunner(spec, newMemoryCPStore(), noopDLQ{}, am)
	if err != nil {
		t.Fatal(err)
	}
	probe := &budgetProbeSink{}
	runner.sink = probe
	if err = runner.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	awaitBudgetRunner(t, runner)
	if probe.written != 6 || len(probe.batches) != 6 {
		t.Fatalf("byte limit did not form six acknowledged batches: rows=%d batches=%v", probe.written, probe.batches)
	}
	for _, count := range probe.batches {
		if count != 1 {
			t.Fatalf("batch crossed configured byte cap: %v", probe.batches)
		}
	}
}

package orchestrator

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
	_ "github.com/a8851625/openetl-go/internal/etl/sink"
	_ "github.com/a8851625/openetl-go/internal/etl/source"
	"github.com/a8851625/openetl-go/internal/etl/storage"
	"github.com/a8851625/openetl-go/internal/etl/storage/sqlite"
)

type dagBudgetSink struct {
	mu             sync.Mutex
	entered, allow chan struct{}
	once           sync.Once
	rows           int
	fail           bool
}

func (*dagBudgetSink) Name() string               { return "dag-budget-probe" }
func (*dagBudgetSink) Open(context.Context) error { return nil }
func (*dagBudgetSink) Close() error               { return nil }
func (s *dagBudgetSink) Write(ctx context.Context, records []core.Record) error {
	if s.entered != nil {
		s.once.Do(func() { close(s.entered) })
	}
	if s.allow != nil {
		select {
		case <-s.allow:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if s.fail {
		return fmt.Errorf("target unavailable")
	}
	s.mu.Lock()
	s.rows += len(records)
	s.mu.Unlock()
	return nil
}
func budgetDAGFixture(t *testing.T, rows, workers, sinks int) (*DAGExecutor, *sqlite.Store) {
	t.Helper()
	dir := t.TempDir()
	input := filepath.Join(dir, "input.jsonl")
	var lines strings.Builder
	for i := 0; i < rows; i++ {
		fmt.Fprintf(&lines, "{\"id\":%d,\"value\":\"small\"}\n", i)
	}
	if err := os.WriteFile(input, []byte(lines.String()), 0600); err != nil {
		t.Fatal(err)
	}
	raw, err := sqlite.New(filepath.Join(dir, "metadata.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { raw.Close() })
	nodes := []*Node{{ID: "src", Kind: KindSource, Plugin: "file", Config: map[string]any{"path": input, "format": "json"}}}
	var edges []*Edge
	for i := 0; i < sinks; i++ {
		id := fmt.Sprintf("sink%d", i)
		nodes = append(nodes, &Node{ID: id, Kind: KindSink, Plugin: "file_sink", Config: map[string]any{"output_dir": filepath.Join(dir, id), "format": "jsonl"}})
		edges = append(edges, &Edge{From: "src", To: id})
	}
	spec := &PipelineSpec{Name: "dag-budget", AllowUnsafe: true, DAG: DAG{Nodes: nodes, Edges: edges}, Execution: &ExecutionConfig{BatchSize: 1, BackpressureBuf: 16, Workers: workers}, ResourceBudget: &resourcebudget.Limits{MaxInFlightRecords: 4, MaxInFlightBytes: 16384, MaxBatchRecords: 4, MaxBatchBytes: 8192, MaxParallelism: 8}}
	am := alert.NewManager()
	t.Cleanup(am.Close)
	exec, err := NewDAGExecutor(spec, storage.NewCheckpointStoreAdapter(raw), nil, am)
	if err != nil {
		t.Fatal(err)
	}
	return exec, raw
}
func waitBudgetDAG(t *testing.T, e *DAGExecutor) {
	t.Helper()
	select {
	case <-e.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("DAG budget deadlock")
	}
}

func TestDAGBudgetFanoutWaitsForAllTargetsBeforeCheckpoint(t *testing.T) {
	e, store := budgetDAGFixture(t, 1, 1, 2)
	first := &dagBudgetSink{}
	second := &dagBudgetSink{entered: make(chan struct{}), allow: make(chan struct{})}
	e.sinks["sink0"] = first
	e.sinks["sink1"] = second
	if err := e.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	<-second.entered
	cp, err := store.LoadCheckpoint(context.Background(), "dag-budget-src")
	if err != nil || cp != nil {
		t.Fatalf("checkpoint advanced before both targets: %+v err=%v", cp, err)
	}
	close(second.allow)
	waitBudgetDAG(t, e)
	cp, err = store.LoadCheckpoint(context.Background(), "dag-budget-src")
	if err != nil || cp == nil || first.rows != 1 || second.rows != 1 {
		t.Fatalf("fanout incomplete: %+v err=%v", cp, err)
	}
	if snapshot := e.ResourceMetrics().ResourceBudget; snapshot.InFlightRecords != 0 || snapshot.InFlightBytes != 0 {
		t.Fatalf("fanout lease leaked: %+v", snapshot)
	}
}
func TestDAGBudgetParallelSlowSinkAndRestart(t *testing.T) {
	e, _ := budgetDAGFixture(t, 20, 2, 1)
	slow := &dagBudgetSink{entered: make(chan struct{}), allow: make(chan struct{})}
	e.sinks["sink0"] = slow
	if err := e.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	<-slow.entered
	deadline := time.Now().Add(time.Second)
	for e.ResourceMetrics().ResourceBudget.Waiters == 0 {
		if time.Now().After(deadline) {
			t.Fatal("DAG source did not backpressure")
		}
		time.Sleep(time.Millisecond)
	}
	snapshot := e.ResourceMetrics().ResourceBudget
	if snapshot.HighWaterRecords > 4 || snapshot.HighWaterBytes > 16384 {
		t.Fatalf("DAG budget exceeded: %+v", snapshot)
	}
	close(slow.allow)
	waitBudgetDAG(t, e)
	if slow.rows != 20 || e.ResourceMetrics().ResourceBudget.InFlightRecords != 0 {
		t.Fatalf("DAG delivery/lease: rows=%d %+v", slow.rows, e.ResourceMetrics())
	}
	if err := e.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitBudgetDAG(t, e)
	if e.ResourceMetrics().ResourceBudget.InFlightRecords != 0 {
		t.Fatal("DAG restart retained old leases")
	}
}
func TestDAGBudgetTargetFailureDoesNotAdvanceSource(t *testing.T) {
	e, store := budgetDAGFixture(t, 3, 1, 2)
	e.sinks["sink0"] = &dagBudgetSink{}
	e.sinks["sink1"] = &dagBudgetSink{fail: true}
	e.retryConfig.MaxAttempts = 1
	if err := e.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitBudgetDAG(t, e)
	cp, err := store.LoadCheckpoint(context.Background(), "dag-budget-src")
	if err != nil || cp != nil || e.Status() != "failed" {
		t.Fatalf("failure advanced source: %+v status=%s err=%v", cp, e.Status(), err)
	}
	if e.ResourceMetrics().ResourceBudget.InFlightRecords != 0 {
		t.Fatal("failure leaked lease")
	}
}
func TestDAGBudgetValidationAndByteCap(t *testing.T) {
	e, _ := budgetDAGFixture(t, 1, 1, 1)
	e.spec.ResourceBudget.MaxParallelism = 1
	if ValidateResourceBudget(e.spec) == nil {
		t.Fatal("DAG stage cap ignored")
	}
	e.spec.ResourceBudget.MaxParallelism = 8
	e.spec.ResourceBudget.MaxBatchBytes = 10
	e.resourcePool = nil
	if err := e.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitBudgetDAG(t, e)
	if e.Stats().LastErrorCode != "resource_budget_exceeded" {
		data, _ := json.Marshal(e.Stats())
		t.Fatalf("oversize not visible: %s", data)
	}
}

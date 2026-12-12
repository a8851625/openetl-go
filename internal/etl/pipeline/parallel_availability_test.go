package pipeline

import (
	"context"
	"errors"
	"io"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/alert"
	"github.com/a8851625/openetl-go/internal/etl/core"
)

type availabilitySource struct {
	openFailure atomic.Bool
	batch       atomic.Bool
	opens       atomic.Int64
	panicRead   chan struct{}
	closeGate   chan struct{}
}

func (*availabilitySource) Name() string { return "availability-source" }
func (s *availabilitySource) Open(context.Context, *core.Checkpoint) (core.RecordReader, error) {
	s.opens.Add(1)
	if s.openFailure.Load() {
		return nil, errors.New("controlled shard startup failure")
	}
	return &availabilityReader{source: s}, nil
}

type availabilityReader struct {
	source *availabilitySource
	offset int64
}

func (r *availabilityReader) Read(ctx context.Context) (core.Record, error) {
	// Framework round_robin filtering starts at line 1; four rows give each
	// of the four independent shards one owned record.
	if r.offset < 4 {
		r.offset++
		return core.Record{Data: map[string]any{"id": r.offset}}, nil
	}
	if r.source.batch.Load() {
		return core.Record{}, io.EOF
	}
	select {
	case <-ctx.Done():
		return core.Record{}, ctx.Err()
	case <-r.source.panicRead:
		panic("controlled source failure")
	}
}
func (r *availabilityReader) ReadBatch(ctx context.Context, n int) ([]core.Record, error) {
	rec, err := r.Read(ctx)
	if err != nil {
		return nil, err
	}
	return []core.Record{rec}, nil
}
func (r *availabilityReader) Snapshot(context.Context) (core.Checkpoint, error) {
	return core.Checkpoint{Source: "availability-source", Position: []byte(`{"offset":1}`), Timestamp: time.Now().UTC()}, nil
}
func (r *availabilityReader) CheckpointForRecord(context.Context, core.Record) (core.Checkpoint, error) {
	return r.Snapshot(context.Background())
}
func (r *availabilityReader) Close() error {
	if r.source.closeGate != nil {
		<-r.source.closeGate
	}
	return nil
}

type availabilitySink struct{ written atomic.Int64 }

func (*availabilitySink) Name() string               { return "availability-sink" }
func (*availabilitySink) Open(context.Context) error { return nil }
func (s *availabilitySink) Write(_ context.Context, recs []core.Record) error {
	s.written.Add(int64(len(recs)))
	return nil
}
func (*availabilitySink) Close() error { return nil }

type availabilityAlertChannel struct{ events chan alert.Event }

func (*availabilityAlertChannel) Name() string { return "availability-probe" }
func (c *availabilityAlertChannel) Send(_ context.Context, e alert.Event) error {
	c.events <- e
	return nil
}

func newAvailabilityFixture(t *testing.T, ratio float64, maxActive int) (*ParallelRunner, []*availabilitySource, *memoryCPStore, *availabilityAlertChannel) {
	t.Helper()
	spec, _ := makeRunnerSpec(t, 1)
	spec.Parallelism = &ParallelismConfig{MaxUnavailableShardRatio: ratio, Sharding: &ShardingConfig{LogicalShards: 4, Strategy: "round_robin"}, Execution: &ParallelExecutionConfig{MaxActiveShards: maxActive}}
	store := newMemoryCPStore()
	manager := alert.NewManager()
	channel := &availabilityAlertChannel{events: make(chan alert.Event, 64)}
	manager.Register(channel)
	pr, err := NewParallelRunner(spec, store, noopDLQ{}, manager)
	if err != nil {
		t.Fatal(err)
	}
	sources := make([]*availabilitySource, 4)
	for index, runner := range pr.instances {
		sources[index] = &availabilitySource{panicRead: make(chan struct{})}
		runner.source = sources[index]
		runner.sink = &availabilitySink{}
		runner.managedRuntime = false
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = pr.StopContext(ctx)
		if pr.ActiveRun() {
			t.Error("availability fixture did not drain")
		}
		manager.Close()
	})
	return pr, sources, store, channel
}
func waitAvailability(t *testing.T, pr *ParallelRunner, count int, exceeded bool) ShardAvailability {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		state := pr.ShardAvailability()
		if state.Unavailable == count && state.ThresholdExceeded == exceeded {
			return state
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("availability=%+v want count=%d exceeded=%v", pr.ShardAvailability(), count, exceeded)
	return ShardAvailability{}
}
func waitAvailabilityDone(t *testing.T, pr *ParallelRunner) {
	t.Helper()
	select {
	case <-pr.Done():
	case <-time.After(4 * time.Second):
		t.Fatal("availability run did not close Done")
	}
}

func TestShardAvailabilityEqualThresholdContinuesThenOverDrains(t *testing.T) {
	pr, sources, store, channel := newAvailabilityFixture(t, .5, 4)
	sources[0].openFailure.Store(true)
	sources[1].openFailure.Store(true)
	pr.SetRunGeneration(7)
	if err := pr.Start(context.Background()); err != nil {
		t.Fatal("equal threshold rejected", err)
	}
	state := waitAvailability(t, pr, 2, false)
	if state.Ratio != .5 || state.Generation != 7 || pr.Status() != StatusRunning {
		t.Fatal("equal threshold did not continue", state, pr.Status())
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if checkpointSaved(t, store, "test-runner.shard-3") {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if !checkpointSaved(t, store, "test-runner.shard-3") {
		t.Fatal("healthy shard did not write/commit within threshold")
	}
	close(sources[2].panicRead)
	state = waitAvailability(t, pr, 3, true)
	if state.Ratio != .75 {
		t.Fatal(state)
	}
	waitAvailabilityDone(t, pr)
	if pr.Status() != StatusFailed || pr.Stats().LastErrorCode != "shard_unavailable_threshold_exceeded" {
		t.Fatal("threshold run falsely completed", pr.Status(), pr.Stats())
	}
	select {
	case e := <-channel.events:
		if e.Level != alert.LevelWarning || e.Labels["generation"] != "7" {
			t.Fatal("below-threshold alert", e)
		}
	case <-time.After(time.Second):
		t.Fatal("missing degraded alert")
	}
	select {
	case e := <-channel.events:
		if e.Level != alert.LevelError || e.Labels["code"] != "shard_unavailable_threshold_exceeded" {
			t.Fatal("threshold alert", e)
		}
	case <-time.After(time.Second):
		t.Fatal("missing threshold alert")
	}
}

func TestShardAvailabilityDefaultZeroStopsQueuedWork(t *testing.T) {
	for _, active := range []int{1, 4} {
		t.Run(string(rune('0'+active)), func(t *testing.T) {
			pr, sources, _, _ := newAvailabilityFixture(t, 0, active)
			sources[0].openFailure.Store(true)
			err := pr.Start(context.Background())
			if active == 4 && !errors.Is(err, ErrShardUnavailableThreshold) {
				t.Fatal("startup threshold not returned", err)
			}
			waitAvailabilityDone(t, pr)
			waitAvailability(t, pr, 1, true)
			if pr.Status() != StatusFailed {
				t.Fatal("startup failure falsely completed", pr.Status())
			}
			for i := 1; i < 4; i++ {
				if sources[i].opens.Load() != 0 || pr.Shards()[i].Status != StatusQueued || pr.Shards()[i].Unavailable {
					t.Fatal("new queued work after threshold", i, sources[i].opens.Load(), pr.Shards())
				}
			}
		})
	}
}

func TestShardAvailabilityPartialBatchNeverCompletesSuccessfully(t *testing.T) {
	for _, active := range []int{1, 4} {
		t.Run(string(rune('0'+active)), func(t *testing.T) {
			pr, sources, _, _ := newAvailabilityFixture(t, .75, active)
			for _, source := range sources {
				source.batch.Store(true)
			}
			sources[3].openFailure.Store(true)
			if err := pr.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			waitAvailabilityDone(t, pr)
			if pr.Status() != StatusFailed || pr.ShardAvailability().ThresholdExceeded || pr.ShardAvailability().Unavailable != 1 {
				t.Fatal("partial batch falsely completed", pr.Status(), pr.ShardAvailability())
			}
		})
	}
}

func TestShardAvailabilityRestartIgnoresQueuedOldFailureAndCallbacks(t *testing.T) {
	pr, sources, _, _ := newAvailabilityFixture(t, 0, 1)
	for _, source := range sources {
		source.batch.Store(true)
	}
	sources[3].openFailure.Store(true)
	pr.SetRunGeneration(1)
	if err := pr.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	pr.mu.RLock()
	oldDone := pr.done
	pr.mu.RUnlock()
	waitAvailabilityDone(t, pr)
	oldChild := pr.instances[0].Done()
	sources[0].batch.Store(false)
	pr.SetRunGeneration(2)
	if err := pr.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	pr.noteUnavailable(oldDone, 0)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if sources[0].opens.Load() >= 2 && pr.instances[0].Status() == StatusRunning {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if sources[0].opens.Load() < 2 || pr.instances[0].Status() != StatusRunning {
		t.Fatal("replacement child did not start")
	}
	if _, _, _, err := pr.instances[0].requestQuiesceGeneration(StatusStopped, oldChild); !errors.Is(err, ErrRunnerStopping) {
		t.Fatal("old child callback accepted", err)
	}
	if state := pr.ShardAvailability(); state.Unavailable != 0 || state.Generation != 2 {
		t.Fatal("old run polluted availability", state)
	}
	if shard := pr.Shards()[3]; shard.Status != StatusQueued || shard.Unavailable || shard.Stats.LastError != "" {
		t.Fatal("queued old failure counted", shard)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := pr.PauseContext(ctx); err != nil {
		t.Fatal("normal pause counted unavailable", err)
	}
	if pr.ShardAvailability().Unavailable != 0 || pr.Status() != StatusPaused {
		t.Fatal("pause availability", pr.Status(), pr.ShardAvailability())
	}
}

func TestShardAvailabilityThresholdWaitsForHealthyAckAndCheckpoint(t *testing.T) {
	pr, sources, store, _ := newAvailabilityFixture(t, 0, 4)
	blocked := newSlowSink()
	pr.instances[0].sink = blocked
	t.Cleanup(func() { releaseDrainSink(blocked) })
	if err := pr.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-blocked.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("healthy sink not entered")
	}
	close(sources[1].panicRead)
	waitAvailability(t, pr, 1, true)
	select {
	case <-pr.Done():
		t.Fatal("threshold closed before ACK/checkpoint")
	default:
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := pr.StopContext(ctx); err == nil {
		t.Fatal("pending drain returned success")
	}
	if checkpointSaved(t, store, "test-runner.shard-0") {
		t.Fatal("unacknowledged healthy batch checkpointed")
	}
	releaseDrainSink(blocked)
	waitAvailabilityDone(t, pr)
	if !checkpointSaved(t, store, "test-runner.shard-0") || pr.Status() != StatusFailed {
		t.Fatal("healthy ACK lost or false completed", pr.Status())
	}
}

func TestShardAvailabilityDrainBudgetRetainsActiveRuntime(t *testing.T) {
	pr, sources, _, _ := newAvailabilityFixture(t, 0, 4)
	gate := make(chan struct{})
	sources[0].closeGate = gate
	t.Cleanup(func() {
		select {
		case <-gate:
		default:
			close(gate)
		}
	})
	if err := pr.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	close(sources[0].panicRead)
	waitAvailability(t, pr, 1, true)
	deadline := time.Now().Add(DefaultDrainTimeout + 2*time.Second)
	for time.Now().Before(deadline) {
		if pr.ShardAvailability().DrainTimedOut {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !pr.ShardAvailability().DrainTimedOut || !pr.ActiveRun() || pr.IsQuiescent() || pr.Status() != StatusDraining {
		t.Fatal("timeout falsely completed drain", pr.Status(), pr.ShardAvailability())
	}
	select {
	case <-pr.Done():
		t.Fatal("closed active runtime after drain budget")
	default:
	}
	close(gate)
	waitAvailabilityDone(t, pr)
	if pr.Status() != StatusFailed {
		t.Fatal("timed-out failed generation falsely completed", pr.Status())
	}
}

func TestShardAvailabilityConfigBounds(t *testing.T) {
	for _, ratio := range []float64{-1, 1, math.Inf(1), math.NaN()} {
		spec, _ := makeRunnerSpec(t, 1)
		spec.Parallelism = &ParallelismConfig{Count: 2, MaxUnavailableShardRatio: ratio}
		if _, err := NewParallelRunner(spec, newMemoryCPStore(), noopDLQ{}, nil); err == nil {
			t.Fatal("invalid ratio accepted", ratio)
		}
	}
	for _, ratio := range []float64{0, .5, .999} {
		spec, _ := makeRunnerSpec(t, 1)
		spec.Parallelism = &ParallelismConfig{Count: 2, MaxUnavailableShardRatio: ratio}
		if _, err := NewParallelRunner(spec, newMemoryCPStore(), noopDLQ{}, nil); err != nil {
			t.Fatal("valid ratio rejected", ratio, err)
		}
	}
}

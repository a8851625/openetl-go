package pipeline

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/alert"
)

func parallelDrainFixture(t *testing.T, failClose bool) (*ParallelRunner, []*slowSink) {
	t.Helper()
	spec, _ := makeRunnerSpec(t, 1)
	spec.Parallelism = &ParallelismConfig{Count: 2}
	am := alert.NewManager()
	t.Cleanup(am.Close)
	runner, err := NewParallelRunner(spec, newMemoryCPStore(), noopDLQ{}, am)
	if err != nil {
		t.Fatal(err)
	}
	sinks := []*slowSink{newSlowSink(), newSlowSink()}
	for index, instance := range runner.instances {
		instance.sink = sinks[index]
		if failClose && index == 1 {
			instance.sink = &drainFailCloseSink{sinks[index]}
		}
	}
	t.Cleanup(func() {
		for _, sink := range sinks {
			releaseDrainSink(sink)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = runner.StopContext(ctx)
	})
	if err := runner.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, sink := range sinks {
		select {
		case <-sink.entered:
		case <-time.After(2 * time.Second):
			t.Fatal("shard did not enter sink write")
		}
	}
	return runner, sinks
}

func TestParallelPauseStopsAllReadersBeforeWaiting(t *testing.T) {
	runner, sinks := parallelDrainFixture(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	paused := make(chan error, 1)
	go func() { paused <- runner.PauseContext(ctx) }()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if runner.instances[0].Status() == StatusDraining && runner.instances[1].Status() == StatusDraining {
			break
		}
		time.Sleep(time.Millisecond)
	}
	for index, instance := range runner.instances {
		if instance.Status() != StatusDraining {
			t.Fatalf("shard %d continued while another drained: %s", index, instance.Status())
		}
	}
	select {
	case err := <-paused:
		t.Fatalf("parent pause returned before shards committed: %v", err)
	default:
	}
	for _, sink := range sinks {
		releaseDrainSink(sink)
	}
	if err := <-paused; err != nil {
		t.Fatal(err)
	}
	if runner.Status() != StatusPaused || !runner.IsQuiescent() {
		t.Fatalf("status=%s quiescent=%v", runner.Status(), runner.IsQuiescent())
	}
}

func TestParallelPauseKeepsLateResourceFailureVisible(t *testing.T) {
	runner, sinks := parallelDrainFixture(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	paused := make(chan error, 1)
	go func() { paused <- runner.PauseContext(ctx) }()
	time.Sleep(20 * time.Millisecond)
	for _, sink := range sinks {
		releaseDrainSink(sink)
	}
	if err := <-paused; !errors.Is(err, ErrDrainFailed) {
		t.Fatalf("late failure was hidden: %v", err)
	}
	if runner.Status() != StatusFailed || runner.IsQuiescent() {
		t.Fatalf("late failure status=%s quiescent=%v", runner.Status(), runner.IsQuiescent())
	}
	if err := runner.Start(context.Background()); !errors.Is(err, ErrRunnerStopping) {
		t.Fatalf("replacement admitted before resource release: %v", err)
	}
}

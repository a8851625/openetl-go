package pipeline

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/alert"
	"github.com/a8851625/openetl-go/internal/etl/checkpoint"
	"github.com/a8851625/openetl-go/internal/etl/core"
)

type drainCheckpointScopeKey struct{}

type cancellationAwareCPStore struct{ *memoryCPStore }

func (s *cancellationAwareCPStore) Save(ctx context.Context, cp core.Checkpoint) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if ctx.Value(drainCheckpointScopeKey{}) != "captured-generation" {
		return errors.New("checkpoint lost captured context scope")
	}
	if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > batchCommitTimeout {
		return errors.New("checkpoint has no bounded commit deadline")
	}
	return s.memoryCPStore.Save(ctx, cp)
}

func TestPeriodicCheckpointSurvivesPauseCancellationWithoutExtendingDeadline(t *testing.T) {
	for _, expired := range []bool{false, true} {
		t.Run(map[bool]string{false: "pause cancellation", true: "expired explicit budget"}[expired], func(t *testing.T) {
			store := &cancellationAwareCPStore{newMemoryCPStore()}
			r := newCheckpointWriteBatchRunner(t, nil, store, noopDLQ{})
			r.checkpointInterval = time.Hour
			r.lastCheckpointSave = time.Now()
			r.writeBatch(context.Background(), checkpointTestBatch())
			if len(r.pendingCheckpointProcessed) == 0 || checkpointSaved(t, store.memoryCPStore, r.spec.Name) {
				t.Fatal("no throttled acknowledged boundary to flush")
			}
			r.checkpointInterval = time.Millisecond
			r.lastCheckpointSave = time.Now().Add(-time.Second)
			ctx := context.WithValue(context.Background(), drainCheckpointScopeKey{}, "captured-generation")
			if expired {
				var cancel context.CancelFunc
				ctx, cancel = context.WithDeadline(ctx, time.Now().Add(-time.Second))
				defer cancel()
			} else {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			if flushed := r.flushPendingCheckpoint(ctx, false); flushed == expired {
				t.Fatalf("flushed=%v expired=%v", flushed, expired)
			}
			cp, err := store.Load(context.Background(), r.spec.Name)
			if expired {
				if err != nil || cp != nil || !r.checkpointBlocked || len(r.pendingCheckpointProcessed) == 0 {
					t.Fatal("expired budget advanced or discarded checkpoint", cp, err)
				}
				return
			}
			if err != nil || cp == nil || r.checkpointBlocked || len(r.pendingCheckpointProcessed) != 0 {
				t.Fatal("pause cancellation lost acknowledged boundary", cp, err)
			}
			envelope, ok, err := checkpoint.ParseEnvelope(cp.Position)
			if err != nil || !ok || string(envelope.Source) != `{"offset":2}` {
				t.Fatal("latest durable source position changed", envelope, err)
			}
		})
	}
}

func drainTestRunner(t *testing.T) (*Runner, *slowSink, *memoryCPStore) {
	t.Helper()
	spec, _ := makeRunnerSpec(t, 2)
	store := newMemoryCPStore()
	am := alert.NewManager()
	t.Cleanup(am.Close)
	runner, err := NewRunner(spec, store, noopDLQ{}, am)
	if err != nil {
		t.Fatal(err)
	}
	sink := newSlowSink()
	runner.sink = sink
	var release sync.Once
	t.Cleanup(func() {
		release.Do(func() { releaseDrainSink(sink) })
		if runner.cancel != nil {
			runner.cancel()
		}
		select {
		case <-runner.Done():
		case <-time.After(3 * time.Second):
			t.Error("test runner did not finish")
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	if err := runner.Start(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-sink.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("sink write did not start")
	}
	return runner, sink, store
}

func releaseDrainSink(sink *slowSink) {
	select {
	case <-sink.release:
	default:
		close(sink.release)
	}
}

func TestRunnerPauseWaitsForWriteAndCheckpoint(t *testing.T) {
	runner, sink, store := drainTestRunner(t)
	paused := make(chan error, 1)
	go func() { paused <- runner.Pause() }()
	select {
	case err := <-paused:
		t.Fatalf("pause returned before sink ACK/checkpoint: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	if got := runner.Status(); got != Status("draining") {
		t.Fatalf("in-flight status=%s, want draining", got)
	}
	if checkpointSaved(t, store, runner.spec.Name) {
		t.Fatal("unacknowledged batch was checkpointed")
	}
	releaseDrainSink(sink)
	if err := <-paused; err != nil {
		t.Fatal(err)
	}
	select {
	case <-runner.Done():
	default:
		t.Fatal("pause succeeded while runtime remained active")
	}
	if runner.Status() != StatusPaused || !checkpointSaved(t, store, runner.spec.Name) {
		t.Fatalf("pause status=%s checkpoint missing=%v", runner.Status(), !checkpointSaved(t, store, runner.spec.Name))
	}
	if got, _ := sink.writeErr.Load().(string); got != "nil" {
		t.Fatalf("pause canceled sink durability context: %s", got)
	}
}

func TestRunnerPauseDeadlinePreservesPendingGeneration(t *testing.T) {
	runner, sink, _ := drainTestRunner(t)
	aware, ok := any(runner).(interface{ PauseContext(context.Context) error })
	if !ok {
		t.Fatal("runner lacks context-aware pause")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := aware.PauseContext(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("pause deadline err=%v", err)
	}
	if runner.Status() != Status("draining") {
		t.Fatalf("deadline prematurely published %s", runner.Status())
	}
	if err := runner.Start(context.Background()); !errors.Is(err, ErrRunnerStopping) {
		t.Fatalf("replacement admitted before drain: %v", err)
	}
	releaseDrainSink(sink)
	runner.Wait()
	if err := runner.Pause(); err != nil || runner.Status() != StatusPaused {
		t.Fatalf("same pause could not recover: status=%s err=%v", runner.Status(), err)
	}
}

type drainCloseSource struct {
	core.Source
	entered chan struct{}
	release chan struct{}
}

func (s *drainCloseSource) Open(ctx context.Context, cp *core.Checkpoint) (core.RecordReader, error) {
	r, err := s.Source.Open(ctx, cp)
	if err != nil {
		return nil, err
	}
	return &drainCloseReader{RecordReader: r, source: s}, nil
}

type drainCloseReader struct {
	core.RecordReader
	source *drainCloseSource
}

func (r *drainCloseReader) Close() error {
	close(r.source.entered)
	<-r.source.release
	return r.RecordReader.Close()
}

func TestRunnerPauseWaitsForReaderResourceClose(t *testing.T) {
	spec, _ := makeRunnerSpec(t, 2)
	am := alert.NewManager()
	defer am.Close()
	runner, err := NewRunner(spec, newMemoryCPStore(), noopDLQ{}, am)
	if err != nil {
		t.Fatal(err)
	}
	source := &drainCloseSource{Source: runner.source, entered: make(chan struct{}), release: make(chan struct{})}
	runner.source = source
	defer close(source.release)
	if err := runner.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-source.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("reader close was not reached")
	}
	paused := make(chan error, 1)
	go func() { paused <- runner.Pause() }()
	select {
	case err := <-paused:
		t.Fatalf("pause returned while reader Close was blocked: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
}

type drainFailCloseSink struct{ *slowSink }

func (s *drainFailCloseSink) Close() error { return errors.New("private-close-credential") }

func TestRunnerPauseReportsResourceCloseFailureSafely(t *testing.T) {
	spec, _ := makeRunnerSpec(t, 2)
	am := alert.NewManager()
	defer am.Close()
	runner, err := NewRunner(spec, newMemoryCPStore(), noopDLQ{}, am)
	if err != nil {
		t.Fatal(err)
	}
	sink := &drainFailCloseSink{newSlowSink()}
	runner.sink = sink
	defer releaseDrainSink(sink.slowSink)
	if err := runner.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	<-sink.entered
	paused := make(chan error, 1)
	go func() { paused <- runner.Pause() }()
	time.Sleep(10 * time.Millisecond)
	releaseDrainSink(sink.slowSink)
	err = <-paused
	if err == nil || runner.Status() != StatusFailed {
		t.Fatalf("resource close failure hidden: status=%s err=%v", runner.Status(), err)
	}
	if strings.Contains(err.Error(), "private-close-credential") || strings.Contains(runner.Stats().LastError, "private-close-credential") {
		t.Fatal("resource close credential leaked")
	}
	if runner.IsQuiescent() {
		t.Fatal("unclosed runtime was treated as safe to replace")
	}
	if err := runner.Start(context.Background()); !errors.Is(err, ErrDrainFailed) {
		t.Fatalf("unclosed runtime allowed a replacement: %v", err)
	}
}

type drainFailCheckpointStore struct{ *memoryCPStore }

func (s *drainFailCheckpointStore) Save(context.Context, core.Checkpoint) error {
	return errors.New("injected checkpoint failure")
}

func TestRunnerPauseCannotHideCheckpointFailure(t *testing.T) {
	spec, _ := makeRunnerSpec(t, 2)
	am := alert.NewManager()
	defer am.Close()
	store := &drainFailCheckpointStore{newMemoryCPStore()}
	runner, err := NewRunner(spec, store, noopDLQ{}, am)
	if err != nil {
		t.Fatal(err)
	}
	sink := newSlowSink()
	runner.sink = sink
	defer releaseDrainSink(sink)
	if err := runner.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	<-sink.entered
	paused := make(chan error, 1)
	go func() { paused <- runner.Pause() }()
	time.Sleep(10 * time.Millisecond)
	releaseDrainSink(sink)
	if err := <-paused; !errors.Is(err, ErrDrainFailed) || runner.Status() != StatusFailed {
		t.Fatalf("checkpoint failure hidden: status=%s err=%v", runner.Status(), err)
	}
	if checkpointSaved(t, store.memoryCPStore, spec.Name) {
		t.Fatal("failed checkpoint was published")
	}
}

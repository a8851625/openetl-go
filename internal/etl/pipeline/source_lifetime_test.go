package pipeline

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/alert"
	"github.com/a8851625/openetl-go/internal/etl/core"
)

// Streaming readers retain their Open context for a consumer session or WAL
// connection. Canceling Read must not close that connection before the final
// durable checkpoint is externally acknowledged.
type lifetimeDrainSource struct{ reader *lifetimeDrainReader }

func (s *lifetimeDrainSource) Name() string { return "lifetime-drain" }
func (s *lifetimeDrainSource) Open(ctx context.Context, _ *core.Checkpoint) (core.RecordReader, error) {
	s.reader.openContext = ctx
	return s.reader, nil
}

type lifetimeDrainReader struct {
	checkpointTestReader
	openContext  context.Context
	store        *memoryCPStore
	readCanceled chan struct{}
	closed       chan struct{}
	delivered    int
	acked        bool
}

func (r *lifetimeDrainReader) Read(ctx context.Context) (core.Record, error) {
	if r.delivered < 2 {
		r.delivered++
		return core.Record{Data: map[string]any{"id": r.delivered}, Metadata: core.Metadata{Offset: int64(r.delivered)}}, nil
	}
	<-ctx.Done()
	close(r.readCanceled)
	return core.Record{}, ctx.Err()
}

func (r *lifetimeDrainReader) AckCheckpoint(ctx context.Context, cp core.Checkpoint) error {
	if err := r.openContext.Err(); err != nil {
		return errors.New("stream connection closed before durable acknowledgement")
	}
	if r.openContext.Value(drainCheckpointScopeKey{}) != "captured-generation" {
		return errors.New("source lifetime lost generation scope")
	}
	if saved, err := r.store.Load(ctx, cp.JobName); err != nil || saved == nil {
		return errors.New("external acknowledgement preceded checkpoint persistence")
	}
	r.acked = true
	return nil
}

func (r *lifetimeDrainReader) Close() error {
	close(r.closed)
	return nil
}

func TestRunnerSourceLifetimeSurvivesReadCancellationUntilDurableAck(t *testing.T) {
	for _, action := range []string{"pause", "stop", "parent cancellation"} {
		t.Run(action, func(t *testing.T) {
			spec, _ := makeRunnerSpec(t, 2)
			store := newMemoryCPStore()
			am := alert.NewManager()
			defer am.Close()
			runner, err := NewRunner(spec, store, noopDLQ{}, am)
			if err != nil {
				t.Fatal(err)
			}
			reader := &lifetimeDrainReader{store: store, readCanceled: make(chan struct{}), closed: make(chan struct{})}
			sink := newSlowSink()
			runner.source, runner.sink = &lifetimeDrainSource{reader}, sink
			ctx, cancel := context.WithCancel(context.WithValue(t.Context(), drainCheckpointScopeKey{}, "captured-generation"))
			defer func() {
				releaseDrainSink(sink)
				cancel()
				drainCtx, drainCancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer drainCancel()
				_ = WaitForDrain(drainCtx, runner.Done())
			}()
			if err := runner.Start(ctx); err != nil {
				t.Fatal(err)
			}
			select {
			case <-sink.entered:
			case <-time.After(2 * time.Second):
				t.Fatal("sink never received the in-flight batch")
			}
			result := make(chan error, 1)
			go func() {
				switch action {
				case "pause":
					result <- runner.Pause()
				case "stop":
					result <- runner.Stop()
				default:
					cancel()
					result <- WaitForDrain(t.Context(), runner.Done())
				}
			}()
			select {
			case <-reader.readCanceled:
			case <-time.After(2 * time.Second):
				t.Fatal("quiesce did not stop new reads")
			}
			if reader.openContext.Err() != nil {
				t.Fatal("quiesce closed the streaming session before sink ACK")
			}
			releaseDrainSink(sink)
			if err := <-result; err != nil {
				t.Fatal(err)
			}
			if !reader.acked || runner.Status() == StatusFailed || runner.completion.err != nil {
				t.Fatalf("durable external acknowledgement failed: ack=%v stats=%+v", reader.acked, runner.Stats())
			}
			select {
			case <-reader.closed:
			default:
				t.Fatal("completed drain did not close its reader")
			}
			if reader.openContext.Err() == nil {
				t.Fatal("completed drain leaked the source lifetime context")
			}
		})
	}
}

type lifetimeOpeningSource struct{ entered chan struct{} }

func (s *lifetimeOpeningSource) Name() string { return "lifetime-opening" }
func (s *lifetimeOpeningSource) Open(ctx context.Context, _ *core.Checkpoint) (core.RecordReader, error) {
	close(s.entered)
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestRunnerSourceOpenStillHonorsStartupCancellation(t *testing.T) {
	spec, _ := makeRunnerSpec(t, 2)
	am := alert.NewManager()
	defer am.Close()
	runner, err := NewRunner(spec, newMemoryCPStore(), noopDLQ{}, am)
	if err != nil {
		t.Fatal(err)
	}
	source := &lifetimeOpeningSource{make(chan struct{})}
	runner.source, runner.sink = source, &recordingSink{}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	started := make(chan error, 1)
	go func() { started <- runner.Start(ctx) }()
	<-source.entered
	cancel()
	select {
	case err := <-started:
		if !errors.Is(err, context.Canceled) || runner.ActiveRun() {
			t.Fatalf("startup cancellation did not tear down: %v active=%v", err, runner.ActiveRun())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("source Open ignored startup cancellation")
	}
}

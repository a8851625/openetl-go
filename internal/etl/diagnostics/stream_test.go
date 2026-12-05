package diagnostics

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

type testStore struct {
	mu     sync.Mutex
	events []Event
	gate   chan struct{}
	fail   bool
}

func (s *testStore) WriteDiagnosticEvent(ctx context.Context, e *Event, _ time.Duration, _ int) error {
	if s.gate != nil {
		select {
		case <-s.gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail {
		return errors.New("postgres://secret:password@private/business-payload")
	}
	s.events = append(s.events, *e)
	return nil
}
func (s *testStore) ListDiagnosticEvents(context.Context, string, int64, int, time.Time) ([]*Event, error) {
	return nil, nil
}
func (s *testStore) PurgeDiagnosticEvents(context.Context, time.Time, int) (int64, error) {
	return 0, nil
}
func (s *testStore) WriteDiagnosticEventFidelity(context.Context, *Event) error { return nil }
func waitStream(t *testing.T, p func() bool) {
	t.Helper()
	end := time.Now().Add(3 * time.Second)
	for time.Now().Before(end) {
		if p() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("diagnostic worker did not settle")
}
func closeStream(t *testing.T, s *Stream) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestSamplingCorrelatesWholeBatchAndNeverSamplesFailuresLifecycle(t *testing.T) {
	store := &testStore{}
	s, _ := New(store, DefaultConfig())
	b := s.Bind(uuid.NewString(), 7)
	for i := 0; i < 20; i++ {
		ctx := WithBatch(context.Background(), b.NewBatch())
		b.Emit(ctx, "sink_ack", "success", "", 2, 1, "", "", "")
		b.Emit(ctx, "checkpoint", "success", "", 2, 0, Digest([]byte("sensitive position")), "", "")
		b.Emit(ctx, "retry", "failure", "sink_write_failed", 2, 2, "", "", "")
		b.Emit(ctx, "pause", "success", "paused", 0, 0, "", "", "")
	}
	closeStream(t, s)
	snap := s.Snapshot()
	if snap.Sampled != 36 || snap.Saved != 44 || snap.Dropped != 0 {
		t.Fatalf("sampling=%+v", snap)
	}
	groups := map[string]map[string]bool{}
	for _, e := range store.events {
		if e.RunHistoryID != 7 || e.RunID != b.RunID || e.PipelineID != b.PipelineID {
			t.Fatal("lost identity")
		}
		if e.Kind == "sink_ack" || e.Kind == "checkpoint" {
			if groups[e.BatchID] == nil {
				groups[e.BatchID] = map[string]bool{}
			}
			groups[e.BatchID][e.Kind] = true
		}
	}
	if len(groups) != 2 {
		t.Fatalf("groups=%v", groups)
	}
	for _, g := range groups {
		if !g["checkpoint"] || !g["sink_ack"] {
			t.Fatal("partial batch sampling")
		}
	}
}

func TestBoundedExporterNonblockingFailureVisibleAndRecovery(t *testing.T) {
	store := &testStore{gate: make(chan struct{})}
	cfg := DefaultConfig()
	cfg.QueueSize = 1
	s, _ := New(store, cfg)
	b := s.Bind(uuid.NewString(), 0)
	b.Emit(context.Background(), "start", "success", "", 0, 0, "", "", "")
	waitStream(t, func() bool { return s.Snapshot().Queue == 0 })
	started := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			b.Emit(context.Background(), "dlq", "failure", "dlq_persistence_failed", 1, 0, "", "", "")
		}()
	}
	wg.Wait()
	if time.Since(started) > time.Second || s.Snapshot().Queue > 1 || s.Snapshot().Dropped != 99 || !s.Snapshot().Degraded {
		t.Fatalf("unbounded/blocking exporter: %+v", s.Snapshot())
	}
	store.mu.Lock()
	store.fail = true
	store.mu.Unlock()
	close(store.gate)
	waitStream(t, func() bool { return s.Snapshot().SaveFailed == 2 })
	store.mu.Lock()
	store.fail = false
	store.mu.Unlock()
	b.Emit(context.Background(), "end", "success", "completed", 0, 0, "", "", "")
	waitStream(t, func() bool { return s.Snapshot().Saved == 1 })
	closeStream(t, s)
	if s.Snapshot().SaveFailed != 2 || !s.Snapshot().Degraded {
		t.Fatal("failure/drop history hidden")
	}
}

func TestTypedAllowlistRejectsSecretsAndUnboundedInput(t *testing.T) {
	s, _ := New(&testStore{}, DefaultConfig())
	b := s.Bind(uuid.NewString(), 0)
	base := Event{PipelineID: b.PipelineID, RunID: b.RunID, Kind: "start", Outcome: "success", CreatedAt: time.Now()}
	for _, field := range []string{"pipeline", "run", "batch", "kind", "code", "linked", "position", "target", "outcome"} {
		e := base
		secret := "postgres://alice:secret@private/" + strings.Repeat("payload", 10000)
		switch field {
		case "pipeline":
			e.PipelineID = secret
		case "run":
			e.RunID = secret
		case "batch":
			e.BatchID = secret
		case "kind":
			e.Kind = secret
		case "code":
			e.Code = secret
		case "linked":
			e.LinkedID = secret
		case "position":
			e.PositionSHA256 = secret
		case "target":
			e.TargetSHA256 = secret
		case "outcome":
			e.Outcome = secret
		}
		s.Emit(e)
	}
	closeStream(t, s)
	if snap := s.Snapshot(); snap.Invalid != 9 || snap.Enqueued != 0 || !snap.Degraded {
		t.Fatalf("unsafe values accepted: %+v", snap)
	}
}

func TestShutdownTimeoutCancelsStorageAndReportsMissingEvents(t *testing.T) {
	store := &testStore{gate: make(chan struct{})}
	s, _ := New(store, DefaultConfig())
	b := s.Bind(uuid.NewString(), 0)
	b.Emit(context.Background(), "start", "success", "", 0, 0, "", "", "")
	waitStream(t, func() bool { return s.Snapshot().Queue == 0 })
	for i := 0; i < 5; i++ {
		b.Emit(context.Background(), "end", "success", "completed", 0, 0, "", "", "")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if s.Close(ctx) == nil {
		t.Fatal("unbounded drain passed")
	}
	waitStream(t, func() bool {
		select {
		case <-s.done:
			return true
		default:
			return false
		}
	})
	if s.Snapshot().Saved != 0 || s.Snapshot().SaveFailed == 0 {
		t.Fatal("failed save was invisible")
	}
}

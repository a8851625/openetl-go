package orchestrator

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/storage"
	"github.com/a8851625/openetl-go/internal/etl/storage/sqlite"
)

func TestFallbackRunHistoryRetainsErrorsAndRetries(t *testing.T) {
	raw, err := sqlite.New(filepath.Join(t.TempDir(), "history.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	ctx := context.Background()
	if err = raw.SavePipeline(ctx, &storage.PipelineRow{ID: "fallback", Name: "fallback", Status: "stopped"}); err != nil {
		t.Fatal(err)
	}
	s := NewScheduler(raw)
	failed := &schedulerTestRunner{startErr: errors.New("target unavailable token=private")}
	raw.SetFailureInjector(func(op string) error {
		if op == "run_history.end" {
			return errors.New("metadata unavailable")
		}
		return nil
	})
	if err = s.startFallbackRunner("fallback", failed); err == nil || !s.HistoryPersistenceFailed() {
		t.Fatal("failed startup completion invisible")
	}
	successful := &schedulerTestRunner{}
	if err = s.startFallbackRunner("fallback", successful); err == nil || successful.starts.Load() != 0 {
		t.Fatal("restart overwrote pending failure")
	}
	raw.SetFailureInjector(nil)
	if err = s.startFallbackRunner("fallback", successful); err != nil {
		t.Fatal(err)
	}
	value, _ := s.fallbackHistory.Load("fallback")
	state := value.(*schedulerRunHistory)
	deadline := time.Now().Add(time.Second)
	for {
		state.mu.Lock()
		active := state.active
		state.mu.Unlock()
		if !active {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("fallback did not settle")
		}
		time.Sleep(time.Millisecond)
	}
	runs, err := raw.ListRunHistory(ctx, "fallback", 20)
	if err != nil || len(runs) != 2 || runs[1].LastErrorCode != "startup_failed" || runs[1].LastError != "target unavailable [redacted]" || runs[0].LastError != "" || s.HistoryPersistenceFailed() {
		t.Fatalf("fallback errors=%+v err=%v", runs, err)
	}
}

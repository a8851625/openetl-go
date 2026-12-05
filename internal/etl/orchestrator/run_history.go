package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/pipeline"
	"github.com/a8851625/openetl-go/internal/etl/storage"
	"github.com/gogf/gf/v2/frame/g"
)

type schedulerRunHistory struct {
	mu      sync.Mutex
	active  bool
	pending *storage.RunRecord
	failed  bool
}

// HistoryPersistenceFailed exposes fallback scheduler persistence failures.
// Managed runners use the server's stronger generation-aware boundary.
func (s *Scheduler) HistoryPersistenceFailed() bool {
	failed := false
	s.fallbackHistory.Range(func(_, value any) bool {
		state := value.(*schedulerRunHistory)
		state.mu.Lock()
		failed = state.failed
		state.mu.Unlock()
		return !failed
	})
	return failed
}

func (s *Scheduler) saveFallbackHistory(state *schedulerRunHistory) error {
	if state.pending == nil {
		return nil
	}
	row := state.pending
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	row.RunError.CompletedAt = row.FinishedAt
	err := s.store.RecordRunEnd(ctx, row.ID, row.Status, row.RecordsRead, row.RecordsWritten, row.RecordsFailed, row.RecordsDLQ, row.DurationMs, row.RunError)
	state.failed = err != nil
	if err == nil {
		state.pending = nil
	}
	return err
}

func schedulerHistoryRecord(id int64, runner pipeline.RunnerInterface, status string, startErr error) *storage.RunRecord {
	stats := runner.Stats()
	detail := storage.RunError{LastError: stats.LastError, LastErrorCode: stats.LastErrorCode, LastErrorRemediation: stats.LastErrorRemediation}
	if startErr != nil && status == "failed" {
		if detail.LastError == "" {
			detail.LastError = startErr.Error()
		}
		if detail.LastErrorCode == "" {
			detail.LastErrorCode = "startup_failed"
		}
		if detail.LastErrorRemediation == "" {
			detail.LastErrorRemediation = "Correct the startup error, then retry."
		}
	}
	finished := time.Now().UTC()
	return &storage.RunRecord{ID: id, Status: status, FinishedAt: &finished, DurationMs: runner.Duration().Milliseconds(), RecordsRead: stats.RecordsRead, RecordsWritten: stats.RecordsWritten, RecordsFailed: stats.RecordsFailed, RecordsDLQ: stats.RecordsDLQ, RunError: storage.SafeRunError(detail)}
}

func (s *Scheduler) startFallbackRunner(name string, runner pipeline.RunnerInterface) error {
	// A nil-store scheduler is the in-memory registration/test mode.
	if s.store == nil {
		return runner.Start(s.ctx)
	}
	value, _ := s.fallbackHistory.LoadOrStore(name, &schedulerRunHistory{})
	state := value.(*schedulerRunHistory)
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.active {
		return pipeline.ErrRunnerStopping
	}
	if err := s.saveFallbackHistory(state); err != nil {
		return fmt.Errorf("persist previous run history: %w", err)
	}
	id, err := s.store.RecordRunStart(s.ctx, name)
	if err != nil {
		state.failed = true
		return fmt.Errorf("persist run-history start: %w", err)
	}
	state.failed = false
	if err = runner.Start(s.ctx); err != nil {
		status := "failed"
		if errors.Is(err, pipeline.ErrRunnerStopping) || errors.Is(err, storage.ErrPipelineNotRunnable) {
			status = "skipped"
		}
		state.pending = schedulerHistoryRecord(id, runner, status, err)
		return errors.Join(err, s.saveFallbackHistory(state))
	}

	if err = s.store.UpdatePipelineStatus(s.ctx, name, "running"); err != nil {
		stopErr := runner.Stop()
		state.pending = schedulerHistoryRecord(id, runner, "failed", err)
		return errors.Join(fmt.Errorf("persist running pipeline status: %w", err), stopErr, s.saveFallbackHistory(state))
	}
	state.active = true
	go func() {
		runner.Wait()
		state.mu.Lock()
		status := string(runner.Status())
		if status == "" || status == "running" {
			status = "completed"
		}
		state.pending = schedulerHistoryRecord(id, runner, status, nil)
		statusErr := s.store.UpdatePipelineStatus(context.Background(), name, status)
		historyErr := s.saveFallbackHistory(state)
		state.active = false
		state.mu.Unlock()
		if statusErr != nil || historyErr != nil {
			g.Log().Warningf(context.Background(), "Pipeline %s terminal persistence failed; history failure is exposed and pending snapshot retained", name)
		}
		s.notifyDependents(name)
	}()
	return nil
}

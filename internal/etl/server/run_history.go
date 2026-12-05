package server

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/pipeline"
	"github.com/a8851625/openetl-go/internal/etl/storage"
	"github.com/a8851625/openetl-go/internal/etl/telemetry"
)

// settled protects the final stats snapshot from being reset by a subsequent
// Start. pending retains that immutable snapshot until SQL accepts it.
type managedRunHistory struct {
	settled chan struct{}
	mu      sync.Mutex
	pending *storage.RunRecord
	failed  bool
}

func (s *Server) settleRunHistory(id string, state *managedRunHistory, record *storage.RunRecord) error {
	state.mu.Lock()
	defer state.mu.Unlock()
	state.pending = record
	return s.savePendingRunHistoryLocked(state)
}

func (s *Server) savePendingRunHistoryLocked(state *managedRunHistory) error {
	if state.pending == nil {
		state.failed = false
		return nil
	}
	record := state.pending
	record.RunError.CompletedAt = record.FinishedAt
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := s.store.RecordRunEnd(ctx, record.ID, record.Status, record.RecordsRead, record.RecordsWritten, record.RecordsFailed, record.RecordsDLQ, record.DurationMs, record.RunError)
	state.failed = err != nil
	if err == nil {
		state.pending = nil
	}
	return err
}

func (s *Server) prepareRunHistory(ctx context.Context, id string) error {
	value, ok := s.managedRunHistory.Load(id)
	if !ok {
		return nil
	}
	state := value.(*managedRunHistory)
	select {
	case <-state.settled:
	case <-ctx.Done():
		return ctx.Err()
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if err := s.savePendingRunHistoryLocked(state); err != nil {
		return fmt.Errorf("persist previous run history before restart: %w", err)
	}
	return nil
}

func (s *Server) runHistoryPending(id string) bool {
	value, ok := s.managedRunHistory.Load(id)
	if !ok {
		return false
	}
	state := value.(*managedRunHistory)
	state.mu.Lock()
	defer state.mu.Unlock()
	return state.failed
}

func (s *Server) runHistoryHealth() telemetry.ComponentHealth {
	failed := s.scheduler != nil && s.scheduler.HistoryPersistenceFailed()
	s.managedRunHistory.Range(func(_, value any) bool {
		state := value.(*managedRunHistory)
		state.mu.Lock()
		failed = failed || state.failed
		state.mu.Unlock()
		return !failed
	})
	if failed {
		return telemetry.ComponentHealth{Name: "run_history", Status: telemetry.HealthDegraded, Level: telemetry.HealthDegraded, Detail: "Run history persistence failed; retry pipeline start after restoring metadata storage. Pending completion is held in this process."}
	}
	return telemetry.ComponentHealth{Name: "run_history", Status: telemetry.HealthOK, Level: telemetry.HealthOK}
}

func (s *Server) runHistorySecrets(id string) []string {
	s.mu.RLock()
	spec, dag := s.specs[id], s.dagSpecs[id]
	s.mu.RUnlock()
	var secrets []string
	var collect func(map[string]any, func(string) bool)
	collect = func(config map[string]any, isSecret func(string) bool) {
		for key, value := range config {
			if isSecret(key) {
				if text, ok := value.(string); ok && text != "" {
					secrets = append(secrets, text)
				}
			}
			switch child := value.(type) {
			case map[string]any:
				collect(child, isSecret)
			case []any:
				for _, item := range child {
					if m, ok := item.(map[string]any); ok {
						collect(m, isSecret)
					}
				}
			}
		}
	}
	if spec != nil {
		collect(spec.Source.Config, connectorSecretPredicate("source", spec.Source.Type))
		collect(spec.Sink.Config, connectorSecretPredicate("sink", spec.Sink.Type))
		for _, transform := range spec.Transforms {
			collect(transform.Config, connectorSecretPredicate("transform", transform.Type))
		}
	}
	if dag != nil {
		for _, node := range dag.DAG.Nodes {
			collect(node.Config, nodeSecretPredicate(node))
		}
	}
	return secrets
}

func runHistoryRecord(runID int64, status string, stats pipeline.Stats, duration time.Duration, secrets []string) *storage.RunRecord {
	finished := time.Now().UTC()
	return &storage.RunRecord{FinishedAt: &finished, ID: runID, Status: status, DurationMs: duration.Milliseconds(), RecordsRead: stats.RecordsRead, RecordsWritten: stats.RecordsWritten, RecordsFailed: stats.RecordsFailed, RecordsDLQ: stats.RecordsDLQ,
		RunError: storage.SafeRunError(storage.RunError{LastError: stats.LastError, LastErrorCode: stats.LastErrorCode, LastErrorRemediation: stats.LastErrorRemediation}, secrets...)}
}

// flushRunHistories is a shutdown barrier: runner.Done alone does not prove
// that its asynchronous terminal row has reached SQL.
func (s *Server) flushRunHistories(ctx context.Context) error {
	var failures []error
	s.managedRunHistory.Range(func(key, value any) bool {
		if err := s.prepareRunHistory(ctx, key.(string)); err != nil {
			failures = append(failures, fmt.Errorf("run history %s: %w", key, err))
		}
		return ctx.Err() == nil
	})
	return errors.Join(append(failures, ctx.Err())...)
}

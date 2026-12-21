package server

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/gogf/gf/v2/frame/g"

	"github.com/a8851625/openetl-go/internal/etl/diagnostics"
	"github.com/a8851625/openetl-go/internal/etl/orchestrator"
	"github.com/a8851625/openetl-go/internal/etl/pipeline"
	"github.com/a8851625/openetl-go/internal/etl/storage"
)

func (s *Server) lifecycleLock(id string) *sync.Mutex {
	s.lifecycleLocksMu.Lock()
	defer s.lifecycleLocksMu.Unlock()
	lock := s.lifecycleLocks[id]
	if lock == nil {
		lock = &sync.Mutex{}
		s.lifecycleLocks[id] = lock
	}
	return lock
}

// startManagedPipeline is the only production boundary that starts a runner.
// It allocates one durable generation first and binds that immutable token to
// the run context, so a later reset can fence any in-flight checkpoint from
// this generation. Callers must persist desired_state=running before entry.
func (s *Server) startManagedPipeline(ctx context.Context, id string, runner pipeline.RunnerInterface) error {
	if runner == nil {
		return fmt.Errorf("pipeline %s has no runner", id)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	lock := s.lifecycleLock(id)
	lock.Lock()
	defer lock.Unlock()
	return s.startManagedPipelineLocked(ctx, id, runner)
}

func (s *Server) startManagedPipelineLocked(ctx context.Context, id string, runner pipeline.RunnerInterface) error {
	if err := s.checkCurrentRuntime(id, runner); err != nil {
		return err
	}
	if runner.Status() == pipeline.StatusRunning {
		return fmt.Errorf("pipeline %s is already running", id)
	}
	if !runtimeIsQuiescent(runner) {
		return fmt.Errorf("pipeline %s: %w", id, pipeline.ErrRunnerStopping)
	}
	if err := s.validateManagedPlugins(id, false); err != nil {
		return err
	}
	if err := s.prepareRunHistory(ctx, id); err != nil {
		return err
	}
	release, err := s.admissions.Acquire(id)
	if err != nil {
		return err
	}
	started := false
	defer func() {
		if !started {
			release()
		}
	}()
	generation, err := s.lifecycleStore.BeginPipelineGeneration(ctx, id)
	if err != nil {
		return fmt.Errorf("allocate pipeline generation: %w", err)
	}

	runID, err := s.store.RecordRunStart(ctx, id)
	if err != nil {
		state := &managedRunHistory{settled: make(chan struct{}), failed: true}
		close(state.settled)
		s.managedRunHistory.Store(id, state)
		return fmt.Errorf("persist run-history start: %w", err)
	}
	state := &managedRunHistory{settled: make(chan struct{})}
	s.managedRunHistory.Store(id, state)
	secrets := s.runHistorySecrets(id)
	binding := s.diagnostics.Bind(id, runID)
	if binding != nil {
		s.diagnosticRuns.Store(id, binding)
	}
	if observer, ok := runner.(interface{ SetDiagnostics(*diagnostics.Binding) }); ok {
		observer.SetDiagnostics(binding)
	}
	resumed := runner.Status() == pipeline.StatusPaused
	binding.Emit(ctx, "start", "success", "", 0, 0, "", "", "")
	if observer, ok := runner.(interface{ SetRunGeneration(int64) }); ok {
		observer.SetRunGeneration(generation)
	}
	runCtx := storage.WithCheckpointFence(ctx, id, generation)
	if err := runner.Start(runCtx); err != nil {

		if active, ok := runner.(interface{ ActiveRun() bool }); ok && active.ActiveRun() && !errors.Is(err, pipeline.ErrRunnerStopping) {
			started = true
			go s.observeManagedPipeline(id, generation, runID, runner, runner.Done(), state, secrets, release, err)
			return err
		}
		binding.Emit(ctx, "end", "failure", "startup_failed", 0, 0, "", "", "")
		stats := runner.Stats()
		status := "failed"
		if errors.Is(err, pipeline.ErrRunnerStopping) {
			status = "skipped"
		} else {
			if stats.LastError == "" {
				stats.LastError = err.Error()
			}
			if stats.LastErrorCode == "" {
				stats.LastErrorCode = "startup_failed"
			}
			if stats.LastErrorRemediation == "" {
				stats.LastErrorRemediation = "Correct the startup error, then retry."
			}
			if persistErr := s.lifecycleStore.UpdatePipelineObservedState(context.Background(), id, generation, "failed"); persistErr != nil && !errors.Is(persistErr, storage.ErrPipelineGenerationFenced) {
				err = errors.Join(err, fmt.Errorf("persist failed observed state: %w", persistErr))
			}
		}
		saveErr := s.settleRunHistory(id, state, runHistoryRecord(runID, status, stats, runner.Duration(), secrets))
		close(state.settled)
		return errors.Join(err, saveErr)
	}
	if err := s.lifecycleStore.UpdatePipelineObservedState(ctx, id, generation, "running"); err != nil {
		stopErr := runner.Stop()
		// Even a failed Stop may leave a live runner; retain the observer and
		// settle only at Done rather than recording a premature completion.
		started = true
		go s.observeManagedPipeline(id, generation, runID, runner, runner.Done(), state, secrets, release)
		return errors.Join(fmt.Errorf("persist running observed state: %w", err), stopErr)
	}
	if resumed {
		binding.Emit(ctx, "resume", "success", "running", 0, 0, "", "", "")
	}
	started = true
	go s.observeManagedPipeline(id, generation, runID, runner, runner.Done(), state, secrets, release)
	return nil
}

func (s *Server) observeManagedPipeline(id string, generation, runID int64, runner pipeline.RunnerInterface, done <-chan struct{}, state *managedRunHistory, secrets []string, release func(), startupErr ...error) {
	<-done
	release()
	stats := runner.Stats()
	duration := runner.Duration()
	observed := string(runner.Status())
	if observed == "" || observed == "running" {
		observed = "completed"
	}
	if len(startupErr) > 0 {
		observed = "failed"
		if stats.LastError == "" {
			stats.LastError = startupErr[0].Error()
		}
		if stats.LastErrorCode == "" {
			stats.LastErrorCode = "startup_failed"
		}
		if stats.LastErrorRemediation == "" {
			stats.LastErrorRemediation = "Repair the shard startup failure and retry after cleanup finishes."
		}
	}
	ctx := context.Background()
	if err := s.lifecycleStore.UpdatePipelineObservedState(ctx, id, generation, observed); err != nil {
		if errors.Is(err, storage.ErrPipelineGenerationFenced) {
			g.Log().Warningf(ctx, "Pipeline %s generation %d terminal state %s fenced by newer generation", id, generation, observed)
		} else {
			g.Log().Errorf(ctx, "Pipeline %s generation %d terminal observed-state persistence failed: %v", id, generation, err)
		}
	}
	if err := s.settleRunHistory(id, state, runHistoryRecord(runID, observed, stats, duration, secrets)); err != nil {
		g.Log().Warningf(ctx, "Pipeline %s run-history completion persistence failed; pending snapshot retained", id)
	}
	outcome := "success"
	code := observed
	if observed == "failed" {
		outcome = "failure"
	}
	switch code {
	case "failed", "completed", "stopped", "paused":
	default:
		code = ""
	}
	s.diagnosticBinding(id).Emit(ctx, "end", outcome, code, stats.RecordsWritten, 0, "", "", "")
	close(state.settled)
	if s.scheduler != nil {
		s.scheduler.NotifyDependents(id)
	}
}

func (s *Server) pipelineLifecycle(ctx context.Context, id string) (*storage.PipelineRow, error) {
	row, err := s.store.GetPipeline(ctx, id)
	if err != nil {
		return nil, err
	}
	if row == nil {
		return nil, fmt.Errorf("pipeline %q not found", id)
	}
	storage.NormalizePipelineLifecycle(row)
	return row, nil
}

func (s *Server) requestPipelineStart(ctx context.Context, id string, runner pipeline.RunnerInterface) error {
	if ctx == nil {
		ctx = context.Background()
	}
	lock := s.lifecycleLock(id)
	lock.Lock()
	defer lock.Unlock()
	if err := s.checkCurrentRuntime(id, runner); err != nil {
		return err
	}
	if runner.Status() != pipeline.StatusRunning && !runtimeIsQuiescent(runner) {
		return fmt.Errorf("pipeline %s: %w", id, pipeline.ErrRunnerStopping)
	}
	if err := s.lifecycleStore.UpdatePipelineDesiredState(ctx, id, storage.PipelineDesiredRunning); err != nil {
		return fmt.Errorf("persist desired_state=running: %w", err)
	}
	return s.startManagedPipelineLocked(ctx, id, runner)
}

func (s *Server) requestPipelineQuiesce(ctx context.Context, id, desired string, runner pipeline.RunnerInterface) error {
	_, err := s.quiescePipeline(ctx, id, desired, runner)
	return err
}

func (s *Server) quiescePipeline(ctx context.Context, id, desired string, runner pipeline.RunnerInterface) (*pipelineQuiesceResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if desired != storage.PipelineDesiredStopped && desired != storage.PipelineDesiredPaused {
		return nil, fmt.Errorf("invalid quiescent desired state %q", desired)
	}
	lock := s.lifecycleLock(id)
	lock.Lock()
	defer lock.Unlock()
	if err := s.checkCurrentRuntime(id, runner); err != nil {
		return nil, err
	}
	row, err := s.pipelineLifecycle(ctx, id)
	if err != nil {
		return nil, err
	}
	result := &pipelineQuiesceResult{ID: id, Status: desired, DesiredState: desired, ObservedState: desired}
	if row != nil {
		result.Name, result.Generation = row.Name, row.Generation
	}
	if err := s.lifecycleStore.UpdatePipelineDesiredState(ctx, id, desired); err != nil {
		return nil, fmt.Errorf("persist desired_state=%s: %w", desired, err)
	}
	if err := quiesceRuntime(ctx, desired, runner); err != nil {
		return nil, err
	}
	if err := s.lifecycleStore.UpdatePipelineObservedState(ctx, id, result.Generation, desired); err != nil {
		return nil, fmt.Errorf("persist observed_state=%s: %w", desired, err)
	}
	kind := "stop"
	if desired == storage.PipelineDesiredPaused {
		kind = "pause"
	}
	s.diagnosticBinding(id).Emit(ctx, kind, "success", desired, 0, 0, "", "", "")
	result.Drained = true
	return result, nil
}

func (s *Server) resetManagedCheckpoint(ctx context.Context, id string, runner pipeline.RunnerInterface) (int64, error) {
	lock := s.lifecycleLock(id)
	lock.Lock()
	defer lock.Unlock()
	if err := s.checkCurrentRuntime(id, runner); err != nil {
		return 0, err
	}
	if !runtimeIsQuiescent(runner) {
		return 0, fmt.Errorf("%w: pipeline %s observed_state=running", storage.ErrPipelineNotQuiescent, id)
	}
	if err := s.validateManagedPlugins(id, true); err != nil {
		return 0, err
	}
	generation, err := s.lifecycleStore.ResetPipelineCheckpoint(ctx, id)
	if err == nil {
		s.diagnosticBinding(id).Emit(ctx, "checkpoint_reset", "success", "", 0, 0, "", "", "")
	}
	return generation, err
}

func (s *Server) setManagedCheckpoint(ctx context.Context, id string, runner pipeline.RunnerInterface, cp *storage.CheckpointRecord) (int64, error) {
	lock := s.lifecycleLock(id)
	lock.Lock()
	defer lock.Unlock()
	if err := s.checkCurrentRuntime(id, runner); err != nil {
		return 0, err
	}
	if !runtimeIsQuiescent(runner) {
		return 0, fmt.Errorf("%w: pipeline %s observed_state=running", storage.ErrPipelineNotQuiescent, id)
	}
	if err := s.validateManagedPlugins(id, true); err != nil {
		return 0, err
	}
	return s.lifecycleStore.SetPipelineCheckpoint(ctx, id, cp)
}

func (s *Server) validateManagedPlugins(id string, replay bool) error {
	s.mu.RLock()
	spec, dag := s.specs[id], s.dagSpecs[id]
	s.mu.RUnlock()
	if dag != nil {
		return orchestrator.ValidatePluginAdmission(dag, replay)
	}
	return pipeline.ValidatePluginAdmission(spec, replay)
}

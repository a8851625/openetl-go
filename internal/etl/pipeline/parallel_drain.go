package pipeline

import (
	"context"
	"errors"
	"fmt"
)

var ErrRemoteDrainUnproven = errors.New("remote worker drain is not proven")

func (pr *ParallelRunner) PauseContext(ctx context.Context) error {
	return pr.quiesce(ctx, StatusPaused)
}
func (pr *ParallelRunner) StopContext(ctx context.Context) error {
	return pr.quiesce(ctx, StatusStopped)
}

func (pr *ParallelRunner) IsQuiescent() bool {
	pr.mu.RLock()
	active, distributed := pr.runActive, pr.distributed
	instances := append([]*Runner(nil), pr.instances...)
	started := pr.completion != nil
	pr.mu.RUnlock()
	if active || (distributed && started) {
		return false
	}
	for _, instance := range instances {
		if !instance.IsQuiescent() {
			return false
		}
	}
	return true
}

func (pr *ParallelRunner) quiesce(ctx context.Context, target Status) error {
	pr.mu.Lock()
	if target == StatusPaused && !pr.runActive && pr.status != StatusRunning && pr.status != StatusPaused && pr.status != StatusFailed {
		status := pr.status
		pr.mu.Unlock()
		return fmt.Errorf("pipeline %s is not running (status=%s)", pr.spec.Name, status)
	}
	instances := append([]*Runner(nil), pr.instances...)
	attempted := append([]bool(nil), pr.attemptedShards...)
	done, cancel, active, completion := pr.done, pr.cancel, pr.runActive, pr.completion
	distributed := pr.distributed && pr.dispatcher != nil
	if pr.status != StatusFailed {
		pr.freezeDurationLocked()
		pr.status = target
	}
	pr.mu.Unlock()

	// Reserve every child pause before waiting for one of them. Readers in
	// other shards must not continue while the first shard drains a slow sink.
	var failures []error
	for index, instance := range instances {
		if len(attempted) > index && !attempted[index] {
			continue
		}
		status := instance.Status()
		if target == StatusPaused && status != StatusRunning && status != StatusDraining && status != StatusFailed {
			continue
		}
		_, _, _, err := instance.requestQuiesce(target)
		if err != nil && instance.IsQuiescent() && instance.Status() != StatusFailed {
			continue // a batch shard finished before the pause reservation
		}
		if err != nil {
			failures = append(failures, err)
		}
		if instance.Status() == StatusFailed {
			failures = append(failures, &DrainError{Code: "shard_failed"})
		}
	}
	// Use the captured cancel even if an SDK callback has already started a
	// replacement generation; never re-read pr.cancel after child callbacks.
	if cancel != nil {
		cancel()
	}
	if len(failures) > 0 {
		pr.mu.Lock()
		if pr.done == done {
			pr.status = StatusFailed
		}
		pr.mu.Unlock()
		if completion == nil {
			return &DrainError{Code: "shard_failed", Cause: errors.Join(failures...)}
		}
	}
	if active {
		if err := WaitForDrain(ctx, done); err != nil {
			return errors.Join(err, errors.Join(failures...))
		}
	}
	if distributed {
		return &DrainError{Code: "remote_drain_unproven", Cause: ErrRemoteDrainUnproven}
	}
	if len(failures) > 0 {
		return &DrainError{Code: "shard_failed", Cause: errors.Join(failures...)}
	}
	if completion != nil {
		return completion.err
	}
	return nil
}

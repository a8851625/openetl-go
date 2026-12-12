package pipeline

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/alert"
)

var ErrShardUnavailableThreshold = errors.New("unavailable shard ratio exceeds configured threshold")

// ShardAvailability is the current generation's single availability fact used
// by admission, terminal outcome, API health, metrics and alerts. Completed,
// queued, stopped and paused shards do not enter Unavailable.
type ShardAvailability struct {
	Supported         bool    `json:"supported"`
	Generation        int64   `json:"generation"`
	LogicalShards     int     `json:"logical_shards"`
	Unavailable       int     `json:"unavailable_shards"`
	Ratio             float64 `json:"unavailable_shard_ratio"`
	MaxRatio          float64 `json:"max_unavailable_shard_ratio"`
	ThresholdExceeded bool    `json:"threshold_exceeded"`
	DrainTimedOut     bool    `json:"drain_timed_out"`
}

func (pr *ParallelRunner) ShardAvailability() ShardAvailability {
	pr.mu.RLock()
	defer pr.mu.RUnlock()
	return pr.availabilityLocked()
}

func (pr *ParallelRunner) availabilityLocked() ShardAvailability {
	state := ShardAvailability{Supported: !pr.distributed, Generation: pr.runGeneration, LogicalShards: pr.logicalShards,
		MaxRatio: pr.maxUnavailableRatio, ThresholdExceeded: pr.thresholdExceeded, DrainTimedOut: pr.thresholdDrainTimedOut}
	for _, failed := range pr.unavailableShards {
		if failed {
			state.Unavailable++
		}
	}
	if state.LogicalShards > 0 {
		state.Ratio = float64(state.Unavailable) / float64(state.LogicalShards)
	}
	return state
}

func (pr *ParallelRunner) reserveShard(done chan struct{}, index int) bool {
	pr.mu.Lock()
	defer pr.mu.Unlock()
	if pr.done != done || !pr.runActive || pr.status != StatusRunning || pr.thresholdExceeded {
		return false
	}
	pr.attemptedShards[index] = true
	return true
}

func (pr *ParallelRunner) noteUnavailable(done chan struct{}, index int) {
	pr.mu.Lock()
	if pr.done != done || !pr.runActive || pr.availabilitySettling || index < 0 || index >= len(pr.unavailableShards) || !pr.attemptedShards[index] || pr.unavailableShards[index] {
		pr.mu.Unlock()
		return
	}
	pr.unavailableShards[index] = true
	wg := pr.availabilityWG
	wg.Add(1)
	defer wg.Done()
	state := pr.availabilityLocked()
	exceeded := state.Ratio > state.MaxRatio
	firstExceeded := exceeded && !pr.thresholdExceeded
	if firstExceeded {
		pr.thresholdExceeded = true
		pr.status = StatusFailed
		state.ThresholdExceeded = true
	}
	cancel := pr.cancel
	var captured []struct {
		runner *Runner
		done   <-chan struct{}
	}
	if firstExceeded {
		for _, runner := range pr.instances {
			captured = append(captured, struct {
				runner *Runner
				done   <-chan struct{}
			}{runner, runner.Done()})
		}
	}
	pr.mu.Unlock()
	pr.emitAvailability(state, firstExceeded)
	if firstExceeded {
		// The captured Done guards child callbacks if a newer SDK run starts
		// between this reservation and the actual cancellation.
		for _, child := range captured {
			_, _, _, _ = child.runner.requestQuiesceGeneration(StatusStopped, child.done)
		}
		if cancel != nil {
			cancel()
		}
		go pr.watchThresholdDrain(done)
	}
}

func (pr *ParallelRunner) emitAvailability(state ShardAvailability, exceeded bool) {
	if pr.alertMgr == nil {
		return
	}
	level, title, code := alert.LevelWarning, "Shard unavailable within threshold", "shard_unavailable"
	if exceeded {
		level, title, code = alert.LevelError, "Unavailable shard threshold exceeded", "shard_unavailable_threshold_exceeded"
	}
	pr.alertMgr.Send(context.Background(), alert.Event{Level: level, Title: title, JobName: pr.spec.Name,
		Message: fmt.Sprintf("generation=%d unavailable=%d/%d ratio=%g max=%g; retain checkpoint/DLQ and repair failed shards", state.Generation, state.Unavailable, state.LogicalShards, state.Ratio, state.MaxRatio),
		Labels:  map[string]string{"code": code, "generation": fmt.Sprint(state.Generation)}})
}

func (pr *ParallelRunner) watchThresholdDrain(done chan struct{}) {
	ctx, cancel := context.WithTimeout(context.Background(), DefaultDrainTimeout)
	defer cancel()
	if err := WaitForDrain(ctx, done); err == nil {
		return
	}
	pr.mu.Lock()
	if pr.done != done || !pr.runActive || pr.availabilitySettling {
		pr.mu.Unlock()
		return
	}
	pr.thresholdDrainTimedOut = true
	wg := pr.availabilityWG
	wg.Add(1)
	defer wg.Done()
	state := pr.availabilityLocked()
	pr.mu.Unlock()
	if pr.alertMgr != nil {
		pr.alertMgr.Send(context.Background(), alert.Event{Level: alert.LevelError, Title: "Shard threshold drain timed out", JobName: pr.spec.Name,
			Message: fmt.Sprintf("generation=%d drain is still active; retain checkpoint/DLQ and repair resources before restart", state.Generation), Labels: map[string]string{"code": "shard_threshold_drain_timeout", "generation": fmt.Sprint(state.Generation)}})
	}
}

func (pr *ParallelRunner) monitorAvailability(ctx context.Context, done chan struct{}) {
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
			pr.mu.RLock()
			if pr.done != done || !pr.runActive {
				pr.mu.RUnlock()
				return
			}
			attempted := append([]bool(nil), pr.attemptedShards...)
			pr.mu.RUnlock()
			for index, runner := range pr.instances {
				if attempted[index] && runner.Status() == StatusFailed {
					pr.noteUnavailable(done, index)
				}
			}
		}
	}
}

func (pr *ParallelRunner) watchShard(done chan struct{}, index int, runner *Runner, ignoreCanceled bool) {
	captured := runner.Done()
	go func() {
		<-captured
		status := runner.Status()
		if !ignoreCanceled && (status == StatusFailed || status == StatusRunning || status == StatusDraining) {
			pr.noteUnavailable(done, index)
		}
	}()
}

type localShardWait struct {
	index          int
	runner         *Runner
	done           <-chan struct{}
	ignoreCanceled bool
}

func (pr *ParallelRunner) waitForLocalShards(ctx context.Context, done chan struct{}, waits []localShardWait) {
	var wg sync.WaitGroup
	for _, wait := range waits {
		wg.Add(1)
		go func(w localShardWait) {
			defer wg.Done()
			<-w.done
			status := w.runner.Status()
			if !w.ignoreCanceled && (status == StatusFailed || status == StatusRunning || status == StatusDraining) {
				pr.noteUnavailable(done, w.index)
			}
		}(wait)
	}
	wg.Wait()
	pr.finishLocalShards(ctx, done)
}

func (pr *ParallelRunner) finishLocalShards(ctx context.Context, done chan struct{}) {
	pr.mu.Lock()
	if pr.done != done || !pr.runActive {
		pr.mu.Unlock()
		return
	}
	pr.availabilitySettling = true
	wg := pr.availabilityWG
	pr.mu.Unlock()
	wg.Wait()
	pr.mu.RLock()
	state, current := pr.availabilityLocked(), pr.status
	pr.mu.RUnlock()
	terminal := StatusCompleted
	if state.Unavailable > 0 {
		terminal = StatusFailed
	} else if current == StatusStopped || current == StatusPaused {
		terminal = current
	} else if ctx.Err() != nil {
		terminal = StatusStopped
	}
	pr.finishRun(done, terminal)
}

func (pr *ParallelRunner) noteCanceledShard(done chan struct{}, index int) {
	pr.mu.Lock()
	defer pr.mu.Unlock()
	if pr.done == done && pr.runActive {
		pr.canceledShards[index] = true
	}
}

func (pr *ParallelRunner) SetRunGeneration(generation int64) {
	pr.mu.Lock()
	pr.nextRunGeneration = generation
	pr.mu.Unlock()
	for _, runner := range pr.instances {
		runner.SetRunGeneration(generation)
	}
}

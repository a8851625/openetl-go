package pipeline

import (
	"context"
	"errors"
	"fmt"
	"time"
)

const DefaultDrainTimeout = 35 * time.Second

var ErrDrainTimeout = errors.New("pipeline drain is not complete")
var ErrDrainFailed = errors.New("pipeline could not finish its durable boundary")

// ContextQuiescer is optional so third-party RunnerInterface implementations
// remain source compatible. Success means the captured runtime has ended.
type ContextQuiescer interface {
	PauseContext(context.Context) error
	StopContext(context.Context) error
}

type DrainError struct {
	Code  string
	Cause error
}

// Error is safe for API/log surfaces; arbitrary driver Close errors can contain
// connection secrets. The original cause remains available to Go callers.
func (e *DrainError) Error() string   { return "pipeline drain failed (" + e.Code + ")" }
func (e *DrainError) Unwrap() []error { return []error{ErrDrainFailed, e.Cause} }

type runCompletion struct {
	done chan struct{}
	err  error // written before done is closed, immutable afterwards
}

func drainStatus(status Status, done <-chan struct{}, active bool) Status {
	if !active || status == StatusRunning || status == StatusFailed {
		return status
	}
	select {
	case <-done:
		return status
	default:
		return StatusDraining
	}
}

// WaitForDrain waits on one immutable Done channel, never a replacement run.
func WaitForDrain(ctx context.Context, done <-chan struct{}) error {
	if done == nil {
		return &DrainError{Code: "drain_unprovable"}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithTimeout(ctx, DefaultDrainTimeout)
	defer cancel()
	select {
	case <-done:
		return nil
	default:
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("%w: %w", ErrDrainTimeout, ctx.Err())
	}
}

func (r *Runner) PauseContext(ctx context.Context) error { return r.quiesce(ctx, StatusPaused) }
func (r *Runner) StopContext(ctx context.Context) error  { return r.quiesce(ctx, StatusStopped) }

// requestQuiesce reserves the intent and cancels only this execution. Parallel
// runners use it to stop all readers before waiting for any individual shard.
func (r *Runner) requestQuiesce(target Status) (*runCompletion, <-chan struct{}, bool, error) {
	return r.requestQuiesceGeneration(target, nil)
}

func (r *Runner) requestQuiesceGeneration(target Status, expected <-chan struct{}) (*runCompletion, <-chan struct{}, bool, error) {
	r.mu.Lock()
	if expected != nil && r.done != expected {
		r.mu.Unlock()
		return nil, expected, false, ErrRunnerStopping
	}
	active := r.runActive
	if target == StatusPaused && !active && r.status != StatusRunning && r.status != StatusPaused && r.status != StatusFailed {
		r.mu.Unlock()
		return nil, nil, false, fmt.Errorf("pipeline %s is not running (status=%s)", r.spec.Name, r.status)
	}
	if r.status != StatusFailed {
		r.freezeDurationLocked()
		r.status = target
	}
	if r.shutdownCommitDeadline.IsZero() {
		r.shutdownCommitDeadline = time.Now().Add(batchCommitTimeout)
	}
	completion, done, cancel := r.completion, r.done, r.cancel
	// Cancel is nonblocking for real contexts, but injected SDK callbacks can
	// inspect the runner. Release the lock before invoking it.
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return completion, done, active, nil
}

func (r *Runner) IsQuiescent() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	r.inflightBatch.mu.Lock()
	defer r.inflightBatch.mu.Unlock()
	return !r.runActive && r.inflightBatch.n == 0 && !r.closeFailedLocked()
}

func (r *Runner) closeFailedLocked() bool {
	if r.completion == nil {
		return false
	}
	var failure *DrainError
	return errors.As(r.completion.err, &failure) && failure.Code == "runtime_close_failed"
}

func (r *Runner) quiesce(ctx context.Context, target Status) error {
	completion, done, active, err := r.requestQuiesce(target)
	if err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithTimeout(ctx, DefaultDrainTimeout)
	defer cancel()
	if active {
		if err := WaitForDrain(ctx, done); err != nil {
			return err
		}
	} else if err := r.inflightBatch.waitContext(ctx); err != nil {
		return fmt.Errorf("%w: %w", ErrDrainTimeout, err)
	}
	if completion != nil && completion.done == done {
		return completion.err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.done != done {
		return nil // an already finished SDK run was replaced; leave it alone
	}
	return r.drainErrorLocked()
}

func (r *Runner) drainErrorLocked() error {
	if r.status != StatusFailed && !r.checkpointBlocked {
		return nil
	}
	code := r.stats.LastErrorCode
	if code == "" {
		code = "pipeline_failed"
	}
	return &DrainError{Code: code, Cause: errors.New(r.stats.LastError)}
}

func (t *inflightBatchTracker) waitContext(ctx context.Context) error {
	for {
		t.mu.Lock()
		count, zero := t.n, t.zero
		t.mu.Unlock()
		if count == 0 {
			return nil
		}
		select {
		case <-zero:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

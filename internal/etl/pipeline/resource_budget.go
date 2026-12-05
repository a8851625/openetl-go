package pipeline

import (
	"context"
	"fmt"

	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/resourcebudget"
)

type queuedRecord struct {
	record core.Record
	lease  *resourcebudget.Lease
	bytes  int64
}

func ValidateResourceBudget(spec *Spec) error {
	if spec.ResourceBudget == nil {
		return nil
	}
	batchSize := spec.BatchSize
	if batchSize == 0 {
		batchSize = 1000
	}
	shards, workers := 1, 1
	if spec.Parallelism != nil {
		shards = spec.Parallelism.MaxActiveShardCount()
		workers = spec.Parallelism.TransformWorkerCount()
	}
	if shards < 1 {
		shards = 1
	}
	if workers < 1 {
		workers = 1
	}
	limits := spec.ResourceBudget.Defaults()
	if workers > limits.MaxParallelism/shards {
		return fmt.Errorf("resource_budget.max_parallelism cannot fit active shards times transform workers")
	}
	return limits.Validate(batchSize, shards)
}

func (r *Runner) failResourceBudget(err error) {
	r.mu.Lock()
	r.stats.LastError = err.Error()
	r.stats.LastErrorCode = "resource_budget_exceeded"
	r.stats.LastErrorRemediation = "Reduce record/transform output or raise the explicit resource budget after checking capacity. Restart from the existing durable checkpoint; do not skip the rejected range."
	r.checkpointBlocked = true
	r.checkpointBlockReason = "resource budget rejected an unacknowledged source range"
	r.status = StatusFailed
	cancel := r.cancel
	r.mu.Unlock()
	r.logWarn("resource budget rejected an unacknowledged source range")
	if cancel != nil {
		cancel()
	}
}

func (r *Runner) budgetRecord(ctx context.Context, rec core.Record) (queuedRecord, error) {
	item := queuedRecord{record: rec}
	if r.resourcePool == nil {
		return item, nil
	}
	size, err := resourcebudget.EncodedSize(rec)
	if err != nil {
		r.resourcePool.Reject()
		return item, err
	}
	if err = r.resourcePool.CheckBatch(1, size); err != nil {
		return item, err
	}
	lease, err := r.resourcePool.Acquire(ctx, 1, size)
	item.lease, item.bytes = lease, size
	return item, err
}

func (r *Runner) checkOutputBudget(records []core.Record) error {
	if r.resourcePool == nil {
		return nil
	}
	if err := r.resourcePool.CheckBatch(len(records), 0); err != nil {
		return err
	}
	var bytes int64
	for _, rec := range records {
		size, err := resourcebudget.EncodedSize(rec)
		if err != nil {
			r.resourcePool.Reject()
			return err
		}
		bytes += size
		if err = r.resourcePool.CheckBatch(len(records), bytes); err != nil {
			return err
		}
	}
	return nil
}

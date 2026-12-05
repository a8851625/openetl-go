package orchestrator

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/checkpoint"
	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/diagnostics"
	"github.com/a8851625/openetl-go/internal/etl/pipeline"
	"github.com/a8851625/openetl-go/internal/etl/resourcebudget"
)

func ValidateResourceBudget(spec *PipelineSpec) error {
	if spec == nil || spec.ResourceBudget == nil {
		return nil
	}
	batch, workers := 1000, 1
	if spec.Execution != nil {
		if spec.Execution.BatchSize > 0 {
			batch = spec.Execution.BatchSize
		}
		if spec.Execution.Workers > 0 {
			workers = spec.Execution.Workers
		}
	}
	stages := workers
	for _, node := range spec.DAG.Nodes {
		if node != nil && (node.Kind == KindSource || node.Kind == KindSink) {
			stages++
		}
	}
	if stages > spec.ResourceBudget.Defaults().MaxParallelism {
		return fmt.Errorf("resource_budget.max_parallelism must fit DAG sources, sinks and route workers (%d stages)", stages)
	}
	return spec.ResourceBudget.Validate(batch, workers)
}

func (e *DAGExecutor) failBudget(source string, err error, codes ...string) {
	e.mu.Lock()
	e.stats.LastError = err.Error()
	e.stats.LastErrorCode = "resource_budget_exceeded"
	if len(codes) > 0 {
		e.stats.LastErrorCode = codes[0]
	}
	e.stats.LastErrorRemediation = "Repair delivery or reduce output/parallelism; raise explicit limits only after capacity checks. Restart from the existing durable checkpoint."
	e.status = "failed"
	for _, node := range e.spec.DAG.Nodes {
		if node != nil && node.Kind == KindSource {
			e.checkpointBlocks[node.ID] = "resource/delivery boundary rejected before complete target acknowledgement"
		}
	}
	e.mu.Unlock()
	e.cancelExecution()
}
func (e *DAGExecutor) reserveInput(ctx context.Context, rec core.Record) (*resourcebudget.Lease, error) {
	if e.resourcePool == nil {
		return nil, nil
	}
	size, err := resourcebudget.EncodedSize(rec)
	if err != nil {
		return nil, err
	}
	if err = e.resourcePool.CheckBatch(1, size); err != nil {
		return nil, err
	}
	lease, err := e.resourcePool.Acquire(ctx, 1, size)
	if err == nil {
		e.budgetMu.Lock()
		e.budgetLeases[lease] = true
		e.budgetMu.Unlock()
	}
	return lease, err
}
func (e *DAGExecutor) releaseInput(lease *resourcebudget.Lease) {
	if lease == nil {
		return
	}
	lease.Release()
	e.budgetMu.Lock()
	delete(e.budgetLeases, lease)
	e.budgetMu.Unlock()
}
func (e *DAGExecutor) releaseBudget() {
	e.budgetMu.Lock()
	defer e.budgetMu.Unlock()
	for lease := range e.budgetLeases {
		lease.Release()
		delete(e.budgetLeases, lease)
	}
}
func (e *DAGExecutor) ResourceMetrics() pipeline.MetricsSnapshot {
	e.mu.RLock()
	pool, queue := e.resourcePool, e.recordsCh
	e.mu.RUnlock()
	snapshot := pipeline.MetricsSnapshot{}
	if queue != nil {
		snapshot.BackpressureDepth = len(queue)
		snapshot.BackpressureCapacity = cap(queue)
	}
	if pool != nil {
		resources := pool.Snapshot()
		snapshot.ResourceBudget = &resources
	}
	return snapshot
}

type budgetDelivery struct {
	diagnosticBatch diagnostics.Batch
	msg             recordMsg
	remaining       int
	safe            bool
	receipts        map[string]any
}
type budgetSinkBuffer struct {
	records    []core.Record
	bytes      int64
	deliveries []*budgetDelivery
	bySource   map[string][]core.Record
}

// Budgeted routing retains accepted inputs through transform reordering and
// every target acknowledgement. Source checkpoints advance only over the
// contiguous prefix for which all targets confirmed delivery.
func (e *DAGExecutor) routeBudgeted(ctx context.Context, records <-chan recordMsg) {
	jobs := make(chan recordMsg, e.backpressure)
	results := make(chan routeResult, e.backpressure)
	var workers sync.WaitGroup
	for i := 0; i < e.workers; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for msg := range jobs {
				results <- e.routeRecordSafely(ctx, msg)
			}
		}()
	}
	go func() {
		defer close(jobs)
		for {
			select {
			case msg, ok := <-records:
				if !ok {
					return
				}
				select {
				case jobs <- msg:
				case <-ctx.Done():
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}()
	go func() { workers.Wait(); close(results) }()
	buffers := map[string]*budgetSinkBuffer{}
	pending := map[string]map[int64]routeResult{}
	next := map[string]int64{}
	deliveries := map[string][]*budgetDelivery{}

	commitReady := func(commitCtx context.Context) {
		for source, queue := range deliveries {
			if _, blocked := e.sourceCheckpointBlocked(source); blocked {
				continue
			}
			ready := 0
			receipts := map[string]any{}
			for _, item := range queue {
				if item.remaining != 0 || !item.safe {
					break
				}
				ready++
				for sink, receipt := range item.receipts {
					receipts[sink] = receipt
				}
			}
			if ready == 0 {
				continue
			}
			prefix := make([]core.Record, ready)
			for i := 0; i < ready; i++ {
				prefix[i] = queue[i].msg.rec
			}
			diagnosticCtx := diagnostics.WithBatch(commitCtx, queue[ready-1].diagnosticBatch)
			reader := e.readerForSource(source)
			cp, err := checkpointForReaders(commitCtx, reader, source, prefix)
			if err == nil {
				versions, versionErr := e.stateSnapshotVersions(commitCtx)
				err = versionErr
				if err == nil && (len(versions) > 0 || len(receipts) > 0) {
					cp.Position, err = checkpoint.BuildEnvelope(cp.Position, versions, map[string]any{"sinks": receipts})
				}
			}
			if err == nil && e.cpAdapter != nil {
				cp.JobName = e.spec.Name + "-" + source
				cp.ID = fmt.Sprintf("%s-%d", cp.JobName, time.Now().UnixNano())
				err = e.cpAdapter.Save(commitCtx, cp)
				if err != nil {
					e.emitDiagnostic(diagnosticCtx, "checkpoint", "failure", "checkpoint_save_failed", int64(ready), 0, diagnostics.Digest(cp.Position), diagnostics.Digest([]byte(source)))
				}
				if err == nil {
					e.emitDiagnostic(diagnosticCtx, "checkpoint", "success", "", int64(ready), 0, diagnostics.Digest(cp.Position), diagnostics.Digest([]byte(source)))
					err = acknowledgeExternalCheckpoint(commitCtx, reader, cp)
					if err != nil {
						e.emitDiagnostic(diagnosticCtx, "checkpoint", "failure", "checkpoint_ack_failed", int64(ready), 0, diagnostics.Digest(cp.Position), diagnostics.Digest([]byte(source)))
					}
				}
			}
			if err != nil {
				e.blockSourceCheckpoint(source, "budgeted DAG checkpoint failed")
				e.failBudget(source, fmt.Errorf("budgeted DAG checkpoint/ack failed: %w", err), "checkpoint_commit_failed")
				return
			}
			for _, item := range queue[:ready] {
				e.releaseInput(item.msg.lease)
			}
			deliveries[source] = queue[ready:]
		}
	}
	flush := func(sink string, flushCtx context.Context) {
		buffer := buffers[sink]
		if buffer == nil || len(buffer.records) == 0 {
			return
		}
		diagnosticBatch := e.diagnosticsBinding().NewBatch()
		flushCtx = diagnostics.WithBatch(flushCtx, diagnosticBatch)
		acknowledged := false
		e.writeToSink(flushCtx, sink, buffer.records, buffer.bySource, func(receipt map[string]any) {
			acknowledged = true
			for _, item := range buffer.deliveries {
				item.receipts[sink] = receipt
				item.diagnosticBatch = diagnosticBatch
			}
		})
		for _, item := range buffer.deliveries {
			item.remaining--
			item.safe = item.safe && acknowledged
		}
		delete(buffers, sink)
		if !acknowledged {
			e.failBudget("", fmt.Errorf("DAG target did not confirm complete delivery; retained source range will replay"), "sink_write_failed")
			return
		}
		commitReady(flushCtx)
	}
	flushAll := func() {
		flushCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		names := make([]string, 0, len(buffers))
		for sink := range buffers {
			names = append(names, sink)
		}
		sort.Strings(names)
		for _, sink := range names {
			flush(sink, flushCtx)
		}
	}
	apply := func(result routeResult) {
		if !result.checkpointSafe {
			e.failBudget(result.msg.sourceID, fmt.Errorf("DAG routing failure could not be persisted to DLQ"))
			return
		}
		totalCount := 0
		var totalBytes int64
		sizes := map[string]int64{}
		for sink, output := range result.batchBySink {
			for _, rec := range output {
				size, err := resourcebudget.EncodedSize(rec)
				if err != nil {
					e.failBudget(result.msg.sourceID, err)
					return
				}
				sizes[sink] += size
				totalBytes += size
			}
			totalCount += len(output)
		}
		if err := e.resourcePool.CheckBatch(totalCount, totalBytes); err != nil {
			e.failBudget(result.msg.sourceID, err)
			return
		}
		item := &budgetDelivery{msg: result.msg, safe: true, receipts: map[string]any{}}
		for _, output := range result.batchBySink {
			if len(output) > 0 {
				item.remaining++
			}
		}
		deliveries[result.msg.sourceID] = append(deliveries[result.msg.sourceID], item)
		limits := e.resourcePool.Snapshot().Limits
		for sink, output := range result.batchBySink {
			if len(output) == 0 {
				continue
			}
			buffer := buffers[sink]
			if buffer != nil && (len(buffer.records)+len(output) > limits.MaxBatchRecords || buffer.bytes+sizes[sink] > limits.MaxBatchBytes) {
				flush(sink, ctx)
				buffer = nil
			}
			if buffer == nil {
				buffer = &budgetSinkBuffer{bySource: map[string][]core.Record{}}
				buffers[sink] = buffer
			}
			buffer.records = append(buffer.records, output...)
			buffer.bytes += sizes[sink]
			buffer.deliveries = append(buffer.deliveries, item)
			buffer.bySource[result.msg.sourceID] = append(buffer.bySource[result.msg.sourceID], result.msg.rec)
			if len(buffer.records) >= e.batchSize {
				flush(sink, ctx)
			}
		}
		if item.remaining == 0 {
			commitReady(ctx)
		}
	}
	drain := func(source string) {
		for {
			result, ok := pending[source][next[source]]
			if !ok {
				return
			}
			delete(pending[source], next[source])
			next[source]++
			apply(result)
		}
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	done := ctx.Done()
	for {
		select {
		case result, ok := <-results:
			if !ok {
				for source := range pending {
					drain(source)
				}
				flushAll()
				return
			}
			if pending[result.msg.sourceID] == nil {
				pending[result.msg.sourceID] = map[int64]routeResult{}
			}
			pending[result.msg.sourceID][result.msg.seq] = result
			drain(result.msg.sourceID)
		case <-ticker.C:
			flushAll()
		case <-done:
			done = nil
		}
	}
}

func (e *DAGExecutor) Done() <-chan struct{} { e.mu.RLock(); defer e.mu.RUnlock(); return e.done }

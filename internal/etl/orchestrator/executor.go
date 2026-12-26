package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gogf/gf/v2/frame/g"

	"github.com/a8851625/openetl-go/internal/etl/alert"
	"github.com/a8851625/openetl-go/internal/etl/checkpoint"
	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/diagnostics"
	"github.com/a8851625/openetl-go/internal/etl/pipeline"
	"github.com/a8851625/openetl-go/internal/etl/registry"
	"github.com/a8851625/openetl-go/internal/etl/resourcebudget"
	"github.com/a8851625/openetl-go/internal/etl/retry"
	"github.com/a8851625/openetl-go/internal/etl/storage"
)

// ExecutionConfig controls how a DAG pipeline executes.
type ExecutionConfig struct {
	Workers          int `yaml:"workers,omitempty" json:"workers,omitempty"`
	BatchSize        int `yaml:"batch_size,omitempty" json:"batch_size,omitempty"`
	BackpressureBuf  int `yaml:"backpressure_buffer,omitempty" json:"backpressure_buffer,omitempty"`
	CheckpointEveryS int `yaml:"checkpoint_interval_sec,omitempty" json:"checkpoint_interval_sec,omitempty"`
}

// RetryConfig mirrors pipeline.RetrySpec but kept here to avoid cross-package coupling.
type RetryConfig struct {
	MaxAttempts       int `yaml:"max_attempts" json:"max_attempts"`
	InitialIntervalMs int `yaml:"initial_interval_ms" json:"initial_interval_ms"`
	MaxIntervalMs     int `yaml:"max_interval_ms" json:"max_interval_ms"`
}

// ScheduleType classifies trigger modes.
type ScheduleType string

const (
	ScheduleStreaming  ScheduleType = "streaming"
	ScheduleCron       ScheduleType = "cron"
	SchedulePeriodic   ScheduleType = "periodic"
	ScheduleOnce       ScheduleType = "once"
	ScheduleDependency ScheduleType = "dependency"
)

// ScheduleConfig defines when a pipeline runs.
type ScheduleConfig struct {
	Type      ScheduleType `yaml:"type" json:"type"`
	Cron      string       `yaml:"cron,omitempty" json:"cron,omitempty"`
	IntervalS int          `yaml:"interval_sec,omitempty" json:"interval_sec,omitempty"`
	DependsOn []string     `yaml:"depends_on,omitempty" json:"depends_on,omitempty"`
}

// PipelineSpec is the full DAG-based pipeline definition.
type PipelineSpec struct {
	ResourceBudget *resourcebudget.Limits   `yaml:"resource_budget,omitempty" json:"resource_budget,omitempty"`
	Name           string                   `yaml:"name" json:"name"`
	AllowUnsafe    bool                     `yaml:"allow_unsafe,omitempty" json:"allow_unsafe,omitempty"`
	DAG            DAG                      `yaml:"dag" json:"dag"`
	Schedule       *ScheduleConfig          `yaml:"schedule,omitempty" json:"schedule,omitempty"`
	Execution      *ExecutionConfig         `yaml:"execution,omitempty" json:"execution,omitempty"`
	Retry          *RetryConfig             `yaml:"retry,omitempty" json:"retry,omitempty"`
	DLQ            *DLQConfig               `yaml:"dlq,omitempty" json:"dlq,omitempty"`
	Tags           []string                 `yaml:"tags,omitempty" json:"tags,omitempty"`
	Hooks          *pipeline.HooksSpec      `yaml:"hooks,omitempty" json:"hooks,omitempty"`
	RestartPolicy  *pipeline.RestartPolicy  `yaml:"restart_policy,omitempty" json:"restart_policy,omitempty"`
	WorkerSelector *pipeline.WorkerSelector `yaml:"worker_selector,omitempty" json:"worker_selector,omitempty"`
}

// DLQConfig enables dead-letter queuing.
type DLQConfig struct {
	Enable bool `yaml:"enable" json:"enable"`
}

// DAGExecutor executes a DAG-based pipeline.
type DAGExecutor struct {
	diagnosticBinding *diagnostics.Binding
	resourcePool      *resourcebudget.Pool
	recordsCh         chan recordMsg
	budgetMu          sync.Mutex
	budgetLeases      map[*resourcebudget.Lease]bool
	spec              *PipelineSpec
	sources           map[string]core.Source
	readers           map[string]core.RecordReader
	transforms        map[string]core.Transform
	sinks             map[string]core.Sink
	cpAdapter         *storage.CheckpointStoreAdapter
	dlqWriter         pipeline.DLQWriter
	alertMgr          *alert.Manager
	retryConfig       retry.Config
	batchSize         int
	backpressure      int
	workers           int

	// Per-sink circuit breakers to prevent cascading failures
	breakers map[string]*pipeline.CircuitBreaker

	status string
	mu     sync.RWMutex
	// runtimeMu protects component maps for one execution generation. Lifecycle
	// code holds it while replacing or closing components; execution and metrics
	// take an RLock while using a component from those maps.
	runtimeMu           sync.RWMutex
	cancel              context.CancelFunc
	done                chan struct{}
	runActive           bool
	managedRuntime      bool
	runtimeNeedsRebuild bool
	stats               ExecutorStats
	frozenDuration      time.Duration
	checkpointBlocks    map[string]string
}

// ExecutorStats tracks per-pipeline execution metrics.
type ExecutorStats struct {
	RecordsRead           int64      `json:"records_read"`
	RecordsWritten        int64      `json:"records_written"`
	RecordsFailed         int64      `json:"records_failed"`
	RecordsDLQ            int64      `json:"records_dlq"`
	CheckpointFencedTotal int64      `json:"checkpoint_fenced_total"`
	LastError             string     `json:"last_error,omitempty"`
	LastErrorCode         string     `json:"last_error_code,omitempty"`
	LastErrorRemediation  string     `json:"last_error_remediation,omitempty"`
	StartedAt             *time.Time `json:"started_at,omitempty"`
}

// NewDAGExecutor builds all plugins from the spec and returns an executor.
func NewDAGExecutor(spec *PipelineSpec, cpStore *storage.CheckpointStoreAdapter, dlqW *storage.DLQCompatWriter, am *alert.Manager) (*DAGExecutor, error) {
	if err := ValidateResourceBudget(spec); err != nil {
		return nil, err
	}
	if err := spec.DAG.ValidateProduction(spec.AllowUnsafe); err != nil {
		return nil, fmt.Errorf("validate dag: %w", err)
	}

	var dlq pipeline.DLQWriter
	if dlqW != nil {
		dlq = dlqW
	}
	exec := &DAGExecutor{
		spec:             spec,
		cpAdapter:        cpStore,
		dlqWriter:        dlq,
		alertMgr:         am,
		status:           "stopped",
		done:             make(chan struct{}),
		managedRuntime:   true,
		checkpointBlocks: map[string]string{},
	}
	if err := exec.buildRuntime(); err != nil {
		return nil, err
	}

	// Apply defaults
	exec.batchSize = 1000
	exec.backpressure = 100
	exec.workers = 1
	if spec.Execution != nil {
		if spec.Execution.Workers > 0 {
			exec.workers = spec.Execution.Workers
		}
		if spec.Execution.BatchSize > 0 {
			exec.batchSize = spec.Execution.BatchSize
		}
		if spec.Execution.BackpressureBuf > 0 {
			exec.backpressure = spec.Execution.BackpressureBuf
		}
	}

	exec.retryConfig = retry.DefaultConfig()
	if spec.Retry != nil {
		exec.retryConfig.MaxAttempts = spec.Retry.MaxAttempts
		exec.retryConfig.InitialInterval = time.Duration(spec.Retry.InitialIntervalMs) * time.Millisecond
		exec.retryConfig.MaxInterval = time.Duration(spec.Retry.MaxIntervalMs) * time.Millisecond
	}

	return exec, nil
}

func cloneNodeConfig(config map[string]any) map[string]any {
	if config == nil {
		return nil
	}
	copy := make(map[string]any, len(config))
	for key, value := range config {
		copy[key] = value
	}
	return copy
}

// buildRuntime constructs nodes owned by one DAG execution generation. The
// executor closes them after every run, so retrying from the checkpoint must
// use fresh source, transform and sink instances.
func (e *DAGExecutor) buildRuntime() error {
	sources := map[string]core.Source{}
	transforms := map[string]core.Transform{}
	sinks := map[string]core.Sink{}
	breakers := map[string]*pipeline.CircuitBreaker{}
	closeTransforms := func() {
		for _, transform := range transforms {
			if closer, ok := transform.(core.TransformCloser); ok {
				_ = closer.Close()
			}
		}
	}
	closeSinks := func() {
		for _, sink := range sinks {
			_ = sink.Close()
		}
	}

	for _, node := range e.spec.DAG.Nodes {
		var err error
		switch node.Kind {
		case KindSource:
			sources[node.ID], err = registry.BuildSource(node.Plugin, cloneNodeConfig(node.Config))
			if err != nil {
				closeTransforms()
				closeSinks()
				return fmt.Errorf("build source %s (%s): %w", node.ID, node.Plugin, err)
			}
		case KindTransform:
			config := pipeline.InjectStateDefaults(e.spec.Name, node.ID, node.Config)
			transforms[node.ID], err = registry.BuildTransform(node.Plugin, config)
			if err != nil {
				closeTransforms()
				closeSinks()
				return fmt.Errorf("build transform %s (%s): %w", node.ID, node.Plugin, err)
			}
		case KindSink:
			sinks[node.ID], err = registry.BuildSink(node.Plugin, cloneNodeConfig(node.Config))
			if err != nil {
				closeTransforms()
				closeSinks()
				return fmt.Errorf("build sink %s (%s): %w", node.ID, node.Plugin, err)
			}
			breakers[node.ID] = pipeline.NewCircuitBreaker(pipeline.CircuitBreakerCfg{}, e.alertMgr, e.spec.Name)
		}
		var component any
		switch node.Kind {
		case KindSource:
			component = sources[node.ID]
		case KindTransform:
			component = transforms[node.ID]
		case KindSink:
			component = sinks[node.ID]
		}
		if err := registry.EnforceDeterminism(component, requiresDeterministicPlugins(e.spec)); err != nil {
			closeTransforms()
			closeSinks()
			return err
		}
	}

	e.runtimeMu.Lock()
	e.sources = sources
	e.readers = map[string]core.RecordReader{}
	e.transforms = transforms
	e.sinks = sinks
	e.breakers = breakers
	e.runtimeMu.Unlock()
	return nil
}

func (e *DAGExecutor) Status() string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.status
}

func (e *DAGExecutor) Duration() time.Duration {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.stats.StartedAt != nil {
		return (e.frozenDuration + time.Since(*e.stats.StartedAt)).Truncate(time.Second)
	}
	return e.frozenDuration.Truncate(time.Second)
}

func (e *DAGExecutor) Stats() ExecutorStats {
	e.mu.RLock()
	started := e.stats.StartedAt
	lastError := e.stats.LastError
	lastErrorCode := e.stats.LastErrorCode
	lastErrorRemediation := e.stats.LastErrorRemediation
	e.mu.RUnlock()
	return ExecutorStats{
		RecordsRead:           atomic.LoadInt64(&e.stats.RecordsRead),
		RecordsWritten:        atomic.LoadInt64(&e.stats.RecordsWritten),
		RecordsFailed:         atomic.LoadInt64(&e.stats.RecordsFailed),
		RecordsDLQ:            atomic.LoadInt64(&e.stats.RecordsDLQ),
		CheckpointFencedTotal: atomic.LoadInt64(&e.stats.CheckpointFencedTotal),
		LastError:             lastError,
		LastErrorCode:         lastErrorCode,
		LastErrorRemediation:  lastErrorRemediation,
		StartedAt:             started,
	}
}

// Start launches the DAG pipeline. For streaming sources it runs until stopped.
// For batch sources it runs to completion.
func (e *DAGExecutor) Start(ctx context.Context) error {
	e.mu.Lock()
	if e.status == "running" {
		e.mu.Unlock()
		return fmt.Errorf("pipeline %s is already running", e.spec.Name)
	}
	if e.runActive {
		e.mu.Unlock()
		return fmt.Errorf("pipeline %s: %w", e.spec.Name, pipeline.ErrRunnerStopping)
	}
	if e.managedRuntime && e.runtimeNeedsRebuild {
		if err := e.buildRuntime(); err != nil {
			e.status = "failed"
			e.mu.Unlock()
			return err
		}
		e.runtimeNeedsRebuild = false
	}
	e.status = "running"
	e.frozenDuration = 0
	now := time.Now()
	e.stats = ExecutorStats{StartedAt: &now}
	e.checkpointBlocks = map[string]string{}
	if e.spec.ResourceBudget != nil {
		e.resourcePool = resourcebudget.New(*e.spec.ResourceBudget)
		e.budgetLeases = map[*resourcebudget.Lease]bool{}
	}
	e.done = make(chan struct{})
	e.runActive = true
	done := e.done
	ctx, cancel := context.WithCancel(ctx)
	e.cancel = cancel
	e.mu.Unlock()

	e.runtimeMu.RLock()
	sinks := make(map[string]core.Sink, len(e.sinks))
	for id, sink := range e.sinks {
		sinks[id] = sink
	}
	e.runtimeMu.RUnlock()
	for id, sink := range sinks {
		if err := sink.Open(ctx); err != nil {
			e.setStatus("failed")
			e.closeRuntime()
			e.mu.Lock()
			e.runActive = false
			cancel := e.cancel
			e.mu.Unlock()
			if cancel != nil {
				cancel()
			}
			close(done)
			return fmt.Errorf("open sink %s: %w", id, err)
		}
	}

	go e.runDAG(ctx, done)
	return nil
}

func (e *DAGExecutor) Stop() error {
	e.mu.Lock()
	if e.status != "running" {
		e.mu.Unlock()
		return nil
	}
	if e.stats.StartedAt != nil {
		e.frozenDuration += time.Since(*e.stats.StartedAt)
		e.stats.StartedAt = nil
	}
	e.status = "stopped"
	cancel := e.cancel
	e.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return nil
}

func (e *DAGExecutor) Wait() {
	e.mu.RLock()
	done := e.done
	e.mu.RUnlock()
	<-done
}

func (e *DAGExecutor) setStatus(s string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.status = s
}

// runDAG is the main execution loop. It reads from all sources concurrently,
// routes records through transforms based on edge conditions, and writes to sinks.
func (e *DAGExecutor) runDAG(ctx context.Context, done chan struct{}) {
	defer func() {
		if rec := recover(); rec != nil {
			g.Log().Errorf(ctx, "DAG pipeline %s panic: %v", e.spec.Name, rec)
			e.setStatus("failed")
		}
		e.mu.Lock()
		if e.stats.StartedAt != nil {
			e.frozenDuration += time.Since(*e.stats.StartedAt)
			e.stats.StartedAt = nil
		}
		if e.status == "running" {
			e.status = "stopped"
		}
		e.mu.Unlock()
		e.closeRuntime()
		e.mu.Lock()
		cancel := e.cancel
		if e.done == done {
			e.runActive = false
		}
		e.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		close(done)
	}()

	records := make(chan recordMsg, e.backpressure)
	e.mu.Lock()
	e.recordsCh = records
	e.mu.Unlock()
	var wg sync.WaitGroup

	// Snapshot the current generation before launching readers. Runtime maps are
	// replaced only between generations, but metrics/API calls may inspect them
	// concurrently with a later Start.
	e.runtimeMu.RLock()
	sources := make(map[string]core.Source, len(e.sources))
	for sourceID, src := range e.sources {
		sources[sourceID] = src
	}
	e.runtimeMu.RUnlock()
	// Launch source readers
	for sourceID, src := range sources {
		sourceID := sourceID
		src := src
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() {
				if rec := recover(); rec != nil {
					g.Log().Errorf(ctx, "source %s panic: %v", sourceID, rec)
				}
			}()
			e.readSource(ctx, src, sourceID, records)
		}()
	}

	// Launch the router/writer goroutine
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		defer func() {
			if rec := recover(); rec != nil {
				g.Log().Errorf(ctx, "DAG pipeline %s router/writer panic: %v\n%s", e.spec.Name, rec, debug.Stack())
				e.alertMgr.Send(ctx, alert.Event{
					Level:   alert.LevelError,
					Title:   "DAG router/writer panic",
					Message: fmt.Sprintf("pipeline %s: %v", e.spec.Name, rec),
					JobName: e.spec.Name,
				})
				e.setStatus("failed")
			}
		}()
		e.routeAndWrite(ctx, records)
	}()

	// Wait for all sources to finish reading, then close the channel
	go func() {
		wg.Wait()
		close(records)
	}()

	<-writerDone
	// On cancellation the writer can finish its terminal flush before every
	// source goroutine observes ctx.Done. Wait for them before closing readers
	// and publishing Done, otherwise a new generation could overlap an old
	// reader still touching executor state.
	e.cancelExecution()
	wg.Wait()
	e.releaseBudget()
}

// readSource continuously reads from a source and sends records to the channel.
func (e *DAGExecutor) readSource(ctx context.Context, src core.Source, sourceID string, records chan<- recordMsg) {
	cp, err := e.loadSourceCheckpoint(ctx, sourceID)
	if err != nil {
		e.failSourceStart(ctx, sourceID, fmt.Errorf("load checkpoint: %w", err))
		return
	}
	if validator, ok := src.(core.CheckpointValidator); ok {
		if err := validator.ValidateCheckpoint(ctx, cp); err != nil {
			e.failSourceStart(ctx, sourceID, fmt.Errorf("validate source checkpoint: %w", err))
			return
		}
	}
	reader, err := src.Open(ctx, cp)
	if err != nil {
		e.failSourceStart(ctx, sourceID, fmt.Errorf("open source: %w", err))
		return
	}
	// Wrap with sharded reader if DAG source node has sharding config.
	// Skip sources that handle sharding natively (SQL-level, consumer-group, page-modulo).
	if node := e.spec.DAG.GetNode(sourceID); node != nil {
		switch node.Plugin {
		case "mysql_batch", "mysql_cdc", "mysql_snapshot_cdc", "postgres_cdc", "kafka", "http":
			// These sources handle sharding natively — skip decorator.
		default:
			sc := core.ReadShardConfig(node.Config)
			reader = core.NewShardedReader(reader, sc)
		}
	}

	e.runtimeMu.Lock()
	e.readers[sourceID] = reader
	e.runtimeMu.Unlock()

	consecutiveErrors := 0
	var seq int64
	for {
		rec, err := reader.Read(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			var actionable *core.CheckpointValidationError
			if errors.As(err, &actionable) {
				e.failSourceStart(ctx, sourceID, err)
				return
			}
			if isEOF(err) {
				return
			}
			consecutiveErrors++
			e.emitDiagnostic(ctx, "retry", "failure", "source_read_failed", 0, consecutiveErrors+1, "", diagnostics.Digest([]byte(sourceID)))
			g.Log().Warningf(ctx, "source %s read error: %v", sourceID, err)
			backoff := time.Duration(consecutiveErrors) * time.Second
			if backoff > 30*time.Second {
				backoff = 30 * time.Second
			}
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return
			}
			continue
		}
		consecutiveErrors = 0
		rec.Metadata.Source = e.spec.Name
		atomic.AddInt64(&e.stats.RecordsRead, 1)

		lease, budgetErr := e.reserveInput(ctx, rec)
		if budgetErr != nil {
			if ctx.Err() == nil {
				e.failBudget(sourceID, budgetErr)
			}
			return
		}
		msg := recordMsg{rec: rec, sourceID: sourceID, seq: seq, lease: lease}
		seq++
		select {
		case records <- msg:
		case <-ctx.Done():
			return
		}
	}
}

// closeRuntime runs after the router has drained the records channel. A source
// may reach EOF before the writer flushes its final sink batch; keep readers
// reachable until the whole DAG execution has quiesced, then close every
// resource owned by this generation. The next managed Start rebuilds nodes
// while preserving source checkpoints.
func (e *DAGExecutor) closeRuntime() {
	// Keep runtimeMu locked until every owned component has been closed. This
	// prevents a concurrent metrics request from invoking a provider while its
	// sink or transform is being torn down, and blocks a new buildRuntime from
	// publishing a replacement generation too early.
	e.runtimeMu.Lock()
	readers := make([]core.RecordReader, 0, len(e.readers))
	for sourceID, reader := range e.readers {
		readers = append(readers, reader)
		delete(e.readers, sourceID)
	}
	transforms := make([]core.Transform, 0, len(e.transforms))
	for _, transform := range e.transforms {
		transforms = append(transforms, transform)
	}
	sinks := make([]core.Sink, 0, len(e.sinks))
	for _, sink := range e.sinks {
		sinks = append(sinks, sink)
	}
	for _, reader := range readers {
		if reader != nil {
			_ = reader.Close()
		}
	}
	for _, transform := range transforms {
		if closer, ok := transform.(core.TransformCloser); ok {
			_ = closer.Close()
		}
	}
	for _, sink := range sinks {
		if sink != nil {
			_ = sink.Close()
		}
	}
	e.runtimeMu.Unlock()

	e.mu.Lock()
	if e.managedRuntime {
		e.runtimeNeedsRebuild = true
	}
	e.mu.Unlock()
}

// closeReaders remains for tests and direct callers that only need to release
// readers. Runtime teardown must use closeRuntime so transforms and sinks are
// not leaked across a later Start.
func (e *DAGExecutor) closeReaders() {
	e.runtimeMu.Lock()
	readers := make([]core.RecordReader, 0, len(e.readers))
	for sourceID, reader := range e.readers {
		readers = append(readers, reader)
		delete(e.readers, sourceID)
	}
	for _, reader := range readers {
		if reader != nil {
			_ = reader.Close()
		}
	}
	e.runtimeMu.Unlock()
}

// routeAndWrite processes records from sources, routes them through the DAG
// edges (applying transforms and conditions), and writes to sinks.
func (e *DAGExecutor) routeAndWrite(ctx context.Context, records <-chan recordMsg) {
	if e.resourcePool != nil {
		e.routeBudgeted(ctx, records)
		return
	}
	if e.workers > 1 {
		e.routeAndWriteParallel(ctx, records)
		return
	}

	batchBySink := map[string][]core.Record{}
	recordsBySinkSource := map[string]map[string][]core.Record{}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	flushAll := func() {
		// Terminal/best-effort flush: use a fresh background context so a
		// cancelled pipeline ctx (Stop/SIGTERM) does not abort the in-flight
		// write and lose the batch. Mirrors the linear Runner's ctx.Done flush
		// branch (pipeline.go). The enclosing ctx may already be cancelled
		// when this runs on the ctx.Done / EOF paths.
		flushCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		for sinkID, batch := range batchBySink {
			if len(batch) > 0 {
				e.writeToSink(flushCtx, sinkID, batch, recordsBySinkSource[sinkID])
				batchBySink[sinkID] = batch[:0]
				delete(recordsBySinkSource, sinkID)
			}
		}
		cancel()
	}

	for {
		select {
		case msg, ok := <-records:
			if !ok {
				flushAll()
				return
			}
			sourceRecord := cloneRecord(msg.rec)
			routed := map[string][]core.Record{}
			if !e.route(ctx, msg.sourceID, msg.rec, routed) {
				e.blockSourceCheckpoint(msg.sourceID, "record failure could not be persisted to DLQ")
			}
			for sinkID, sinkRecords := range routed {
				if len(sinkRecords) == 0 {
					continue
				}
				batchBySink[sinkID] = append(batchBySink[sinkID], sinkRecords...)
				if recordsBySinkSource[sinkID] == nil {
					recordsBySinkSource[sinkID] = map[string][]core.Record{}
				}
				recordsBySinkSource[sinkID][msg.sourceID] = append(recordsBySinkSource[sinkID][msg.sourceID], sourceRecord)
			}

			for sinkID, batch := range batchBySink {
				if len(batch) >= e.batchSize {
					e.writeToSink(ctx, sinkID, batch, recordsBySinkSource[sinkID])
					batchBySink[sinkID] = batch[:0]
					delete(recordsBySinkSource, sinkID)
				}
			}

		case <-ticker.C:
			flushAll()

		case <-ctx.Done():
			flushAll()
			return
		}
	}
}

type routeResult struct {
	msg            recordMsg
	batchBySink    map[string][]core.Record
	checkpointSafe bool
}

func (e *DAGExecutor) routeAndWriteParallel(ctx context.Context, records <-chan recordMsg) {
	jobs := make(chan recordMsg, e.backpressure)
	results := make(chan routeResult, e.backpressure)

	var workers sync.WaitGroup
	for i := 0; i < e.workers; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for msg := range jobs {
				result := e.routeRecordSafely(ctx, msg)
				results <- result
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

	go func() {
		workers.Wait()
		close(results)
	}()

	batchBySink := map[string][]core.Record{}
	recordsBySinkSource := map[string]map[string][]core.Record{}
	pending := map[string]map[int64]routeResult{}
	nextSeq := map[string]int64{}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	ctxDone := ctx.Done()

	applyResult := func(result routeResult) {
		if !result.checkpointSafe {
			e.blockSourceCheckpoint(result.msg.sourceID, "record failure could not be persisted to DLQ")
		}
		for sinkID, batch := range result.batchBySink {
			if len(batch) == 0 {
				continue
			}
			batchBySink[sinkID] = append(batchBySink[sinkID], batch...)
			if recordsBySinkSource[sinkID] == nil {
				recordsBySinkSource[sinkID] = map[string][]core.Record{}
			}
			recordsBySinkSource[sinkID][result.msg.sourceID] = append(recordsBySinkSource[sinkID][result.msg.sourceID], result.msg.rec)
		}
		if ctx.Err() != nil {
			return
		}
		for sinkID, batch := range batchBySink {
			if len(batch) >= e.batchSize {
				e.writeToSink(ctx, sinkID, batch, recordsBySinkSource[sinkID])
				batchBySink[sinkID] = batch[:0]
				delete(recordsBySinkSource, sinkID)
			}
		}
	}

	drainSource := func(sourceID string) {
		for {
			sourcePending := pending[sourceID]
			if sourcePending == nil {
				return
			}
			seq := nextSeq[sourceID]
			result, ok := sourcePending[seq]
			if !ok {
				return
			}
			delete(sourcePending, seq)
			nextSeq[sourceID] = seq + 1
			applyResult(result)
		}
	}

	flushAll := func() {
		flushCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		for sinkID, batch := range batchBySink {
			if len(batch) > 0 {
				e.writeToSink(flushCtx, sinkID, batch, recordsBySinkSource[sinkID])
				batchBySink[sinkID] = batch[:0]
				delete(recordsBySinkSource, sinkID)
			}
		}
		cancel()
	}

	for {
		select {
		case result, ok := <-results:
			if !ok {
				for sourceID := range pending {
					drainSource(sourceID)
				}
				flushAll()
				return
			}
			if pending[result.msg.sourceID] == nil {
				pending[result.msg.sourceID] = map[int64]routeResult{}
			}
			pending[result.msg.sourceID][result.msg.seq] = result
			drainSource(result.msg.sourceID)

		case <-ticker.C:
			flushAll()

		case <-ctxDone:
			// The input forwarder will close jobs after ctx cancellation.
			// Keep draining worker results until results closes so records that
			// already crossed into the worker pool are applied in source order
			// and included in the terminal background flush below.
			ctxDone = nil
		}
	}
}

func (e *DAGExecutor) routeRecordSafely(ctx context.Context, msg recordMsg) (result routeResult) {
	result = routeResult{msg: msg, batchBySink: map[string][]core.Record{}, checkpointSafe: true}
	sourceRecord := cloneRecord(msg.rec)
	result.msg.rec = sourceRecord
	defer func() {
		if rec := recover(); rec != nil {
			err := fmt.Errorf("DAG route panic: %v", rec)
			g.Log().Errorf(ctx, "DAG pipeline %s route worker panic: %v\n%s", e.spec.Name, rec, debug.Stack())
			if e.alertMgr != nil {
				e.alertMgr.Send(ctx, alert.Event{
					Level:   alert.LevelError,
					Title:   "DAG route worker panic",
					Message: fmt.Sprintf("pipeline %s: %v", e.spec.Name, rec),
					JobName: e.spec.Name,
				})
			}
			e.setStatus("failed")
			result.checkpointSafe = e.handleFailed(ctx, msg.rec, err, "")
			result.batchBySink = map[string][]core.Record{}
		}
	}()
	result.checkpointSafe = e.route(ctx, msg.sourceID, msg.rec, result.batchBySink)
	return result
}

// route traverses the DAG from a given node, applying transforms and routing
// records to sinks based on edge conditions. Records are accumulated in batchBySink.
func (e *DAGExecutor) route(ctx context.Context, nodeID string, rec core.Record, batchBySink map[string][]core.Record) bool {
	node := e.spec.DAG.GetNode(nodeID)
	if node == nil {
		return true
	}

	// Apply transform if this is a transform node.
	if node.Kind == KindTransform {
		e.runtimeMu.RLock()
		t, ok := e.transforms[nodeID]
		e.runtimeMu.RUnlock()
		if ok {
			transformed, err := applyTransformSafely(ctx, t, rec)
			if err != nil {
				if err == core.ErrRecordFiltered {
					return true
				}
				return e.handleFailed(ctx, rec, err, nodeID)
			}
			rec = transformed
		}
	}

	// If this is a sink, add to batch
	if node.Kind == KindSink {
		batchBySink[nodeID] = append(batchBySink[nodeID], rec)
		return true
	}

	checkpointSafe := true
	// Route to downstream nodes based on edge conditions
	for _, edge := range e.spec.DAG.Edges {
		if edge.From != nodeID {
			continue
		}
		if edge.Condition != nil && !evalCondition(*edge.Condition, rec) {
			continue
		}
		// Clone the record for each downstream path to avoid shared mutation
		clone := cloneRecord(rec)
		if !e.route(ctx, edge.To, clone, batchBySink) {
			checkpointSafe = false
		}
	}
	return checkpointSafe
}

// writeToSink writes a batch of records to a sink with retry.
// After a successful write, saves a checkpoint for each source that contributed
// records to this batch. The per-source slices preserve the complete source
// boundary represented by the sink batch; using only the last record can omit
// another table's cursor when a snapshot spans multiple tables.
func (e *DAGExecutor) writeToSink(ctx context.Context, sinkID string, batch []core.Record, recordsBySource map[string][]core.Record, acknowledged ...func(map[string]any)) {
	if len(batch) == 0 {
		return
	}
	e.runtimeMu.RLock()
	sink, ok := e.sinks[sinkID]
	breaker := e.breakers[sinkID]
	e.runtimeMu.RUnlock()
	if !ok {
		return
	}

	// Circuit breaker check
	if breaker != nil && !breaker.Allow() {
		g.Log().Warningf(ctx, "Circuit breaker open for sink %s, waiting cooldown...", sinkID)
		select {
		case <-ctx.Done():
			return
		default:
			// Brief wait before retrying; the breaker will transition to half-open after cooldown
			time.Sleep(5 * time.Second)
		}
	}

	if diagnostics.BatchFrom(ctx).ID == "" {
		ctx = diagnostics.WithBatch(ctx, e.diagnosticsBinding().NewBatch())
	}
	target := diagnostics.Digest([]byte(sinkID))
	attempt := 0
	err := retry.Do(ctx, e.retryConfig, core.IsRetryableError, func() error {
		attempt++
		if attempt > 1 {
			e.emitDiagnostic(ctx, "retry", "failure", "sink_write_failed", int64(len(batch)), attempt, "", target)
		}
		err := sink.Write(ctx, batch)
		if err != nil {
			e.emitDiagnostic(ctx, "sink_write", "failure", "sink_write_failed", int64(len(batch)), attempt, "", target)
		}
		return err
	})
	if err != nil {
		if breaker != nil {
			breaker.RecordFailure(ctx, err)
		}
		g.Log().Errorf(ctx, "sink %s write error: %v", sinkID, err)
		dlqDurable := true
		for _, rec := range batch {
			if !e.handleFailed(ctx, rec, err, sinkID) {
				dlqDurable = false
			}
		}
		if !dlqDurable {
			for sourceID := range recordsBySource {
				e.blockSourceCheckpoint(sourceID, "sink failure could not be persisted to DLQ")
			}
		}
		e.alertMgr.Send(ctx, alert.Event{
			Level:   alert.LevelError,
			Title:   "Sink write error",
			Message: fmt.Sprintf("sink %s: %v", sinkID, err),
			JobName: e.spec.Name,
		})
		return
	}
	e.emitDiagnostic(ctx, "sink_ack", "success", "", int64(len(batch)), attempt, "", target)
	if breaker != nil {
		breaker.RecordSuccess()
	}
	atomic.AddInt64(&e.stats.RecordsWritten, int64(len(batch)))

	if len(acknowledged) > 0 {
		receipt, err := checkpoint.BuildSinkCommitMetadata(ctx, sink, batch, sinkID)
		if err != nil {
			e.failBudget("", fmt.Errorf("DAG target receipt failed: %w", err), "sink_commit_metadata_failed")
			return
		}
		acknowledged[0](receipt)
		return
	}
	// Save checkpoints for sources that contributed to this batch.
	if e.cpAdapter != nil {
		stateVersions, err := e.stateSnapshotVersions(ctx)
		if err != nil {
			e.handleCheckpointBoundaryError(ctx, sinkID, fmt.Sprintf("state snapshot version collection failed: %v", err))
			return
		}
		sinkCommit, err := checkpoint.BuildSinkCommitMetadata(ctx, sink, batch, sinkID)
		if err != nil {
			for sourceID := range recordsBySource {
				e.blockSourceCheckpoint(sourceID, "sink commit metadata collection failed: "+err.Error())
			}
			e.handleCheckpointBoundaryError(ctx, sinkID, fmt.Sprintf("sink commit metadata collection failed: %v", err))
			return
		}
		for sourceID, sourceRecords := range recordsBySource {
			if len(sourceRecords) == 0 {
				continue
			}
			if reason, blocked := e.sourceCheckpointBlocked(sourceID); blocked {
				e.handleCheckpointBoundaryError(ctx, sinkID, fmt.Sprintf("checkpoint for source %s blocked until restart: %s", sourceID, reason))
				continue
			}
			reader := e.readerForSource(sourceID)
			cp, err := checkpointForReaders(ctx, reader, sourceID, sourceRecords)
			if err != nil {
				reason := fmt.Sprintf("source checkpoint generation failed: %v", err)
				e.blockSourceCheckpoint(sourceID, reason)
				e.setStatus("failed")
				e.handleCheckpointBoundaryError(ctx, sinkID, fmt.Sprintf("source %s: %s", sourceID, reason))
				e.cancelExecution()
				return
			}
			saveKey := e.spec.Name + "-" + sourceID
			cp.JobName = saveKey
			cp.ID = fmt.Sprintf("%s-%d", saveKey, time.Now().UnixNano())
			if len(stateVersions) > 0 || len(sinkCommit) > 0 {
				wrapped, wrapErr := checkpoint.BuildEnvelope(cp.Position, stateVersions, sinkCommit)
				if wrapErr != nil {
					e.handleCheckpointBoundaryError(ctx, sinkID, fmt.Sprintf("checkpoint envelope build failed for source %s: %v", sourceID, wrapErr))
					return
				}
				cp.Position = wrapped
			}
			if saveErr := e.cpAdapter.Save(ctx, cp); saveErr != nil {
				e.emitDiagnostic(ctx, "checkpoint", "failure", "checkpoint_save_failed", int64(len(sourceRecords)), 0, diagnostics.Digest(cp.Position), diagnostics.Digest([]byte(sourceID)))
				if errors.Is(saveErr, core.ErrCheckpointFenced) {
					atomic.AddInt64(&e.stats.CheckpointFencedTotal, 1)
					e.mu.Lock()
					e.stats.LastErrorCode = "checkpoint_generation_fenced"
					e.stats.LastErrorRemediation = "Do not retry this stale checkpoint. Inspect the newer lifecycle generation and restart only from its durable checkpoint."
					e.mu.Unlock()
				}
				// Checkpoint save failed — records already written to the sink
				// will be re-delivered on restart (at-least-once). Trip the
				// breaker and alert so the failure is not silent. Mirror the
				// linear Runner (pipeline.go:925-946).
				g.Log().Errorf(ctx, "DAG pipeline %s: checkpoint save failed for source %s: %v (already-written records will replay on restart)", e.spec.Name, sourceID, saveErr)
				e.blockSourceCheckpoint(sourceID, fmt.Sprintf("checkpoint save failed: %v", saveErr))
				if breaker != nil {
					breaker.RecordFailure(ctx, saveErr)
				}
				if e.alertMgr != nil {
					e.alertMgr.Send(ctx, alert.Event{
						Level:   alert.LevelError,
						Title:   "DAG checkpoint save failure",
						Message: fmt.Sprintf("pipeline %s source %s: %v", e.spec.Name, sourceID, saveErr),
						JobName: e.spec.Name,
					})
				}
				e.setStatus("failed")
				e.cancelExecution()
				return
			}
			e.emitDiagnostic(ctx, "checkpoint", "success", "", int64(len(sourceRecords)), 0, diagnostics.Digest(cp.Position), diagnostics.Digest([]byte(sourceID)))
			if err := acknowledgeExternalCheckpoint(ctx, reader, cp); err != nil {
				e.emitDiagnostic(ctx, "checkpoint", "failure", "checkpoint_ack_failed", int64(len(sourceRecords)), 0, diagnostics.Digest(cp.Position), diagnostics.Digest([]byte(sourceID)))
				reason := fmt.Sprintf("external checkpoint acknowledgement failed: %v", err)
				e.blockSourceCheckpoint(sourceID, reason)
				e.setStatus("failed")
				e.handleCheckpointBoundaryError(ctx, sinkID, fmt.Sprintf("source %s: %s", sourceID, reason))
				e.cancelExecution()
				return
			}
		}
	}
}

func (e *DAGExecutor) loadSourceCheckpoint(ctx context.Context, sourceID string) (*core.Checkpoint, error) {
	if e.cpAdapter == nil {
		return nil, nil
	}
	cp, err := e.cpAdapter.Load(ctx, e.spec.Name+"-"+sourceID)
	if err != nil {
		return nil, err
	}
	return checkpoint.UnwrapForSource(cp)
}

func acknowledgeExternalCheckpoint(ctx context.Context, reader core.RecordReader, cp core.Checkpoint) error {
	acker, ok := reader.(core.CheckpointAcker)
	if !ok {
		return nil
	}
	raw, err := checkpoint.UnwrapForSource(&cp)
	if err != nil {
		return fmt.Errorf("unwrap persisted checkpoint: %w", err)
	}
	if raw == nil {
		return fmt.Errorf("persisted checkpoint is nil")
	}
	return acker.AckCheckpoint(ctx, *raw)
}

func (e *DAGExecutor) cancelExecution() {
	e.mu.RLock()
	cancel := e.cancel
	e.mu.RUnlock()
	if cancel != nil {
		cancel()
	}
}

// failSourceStart makes checkpoint/source startup failures terminal for the
// whole DAG. Continuing other source nodes would create a partial pipeline that
// looks healthy while one source range was never safely opened.
func (e *DAGExecutor) failSourceStart(ctx context.Context, sourceID string, err error) {
	e.setStatus("failed")
	code := "checkpoint_invalid"
	remediation := "Keep the pipeline stopped, verify or repair the persisted source position, then retry; reset only after confirming the sink can absorb replay."
	var actionable *core.CheckpointValidationError
	if errors.As(err, &actionable) {
		code = actionable.ErrorCode()
		remediation = actionable.ErrorRemediation()
	}
	e.mu.Lock()
	e.stats.LastError = fmt.Sprintf("source %s startup failed: %v", sourceID, err)
	e.stats.LastErrorCode = code
	e.stats.LastErrorRemediation = remediation
	e.mu.Unlock()
	g.Log().Errorf(ctx, "source %s startup failed: %v", sourceID, err)
	if e.alertMgr != nil {
		e.alertMgr.Send(ctx, alert.Event{
			Level:   alert.LevelError,
			Title:   "DAG source startup failed",
			Message: fmt.Sprintf("source %s: %v", sourceID, err),
			JobName: e.spec.Name,
		})
	}
	e.mu.RLock()
	cancel := e.cancel
	e.mu.RUnlock()
	if cancel != nil {
		cancel()
	}
}

// checkpointForRecord generates a checkpoint from the source's reader based on the last committed record.
func (e *DAGExecutor) checkpointForRecord(ctx context.Context, sourceID string, rec core.Record) (core.Checkpoint, error) {
	reader := e.readerForSource(sourceID)
	return checkpointForReader(ctx, reader, sourceID, rec)
}

func (e *DAGExecutor) readerForSource(sourceID string) core.RecordReader {
	e.runtimeMu.RLock()
	defer e.runtimeMu.RUnlock()
	return e.readers[sourceID]
}

func checkpointForReader(ctx context.Context, reader core.RecordReader, sourceID string, rec core.Record) (core.Checkpoint, error) {
	return checkpointForReaders(ctx, reader, sourceID, []core.Record{rec})
}

func checkpointForReaders(ctx context.Context, reader core.RecordReader, sourceID string, records []core.Record) (core.Checkpoint, error) {
	if reader == nil {
		return core.Checkpoint{}, fmt.Errorf("no reader for source %s", sourceID)
	}
	if len(records) == 0 {
		return core.Checkpoint{}, fmt.Errorf("cannot checkpoint an empty record batch for source %s", sourceID)
	}
	if checkpointer, ok := reader.(core.BatchRecordCheckpointer); ok {
		return checkpointer.CheckpointForRecords(ctx, records)
	}
	if checkpointer, ok := reader.(core.RecordCheckpointer); ok {
		return checkpointer.CheckpointForRecord(ctx, records[len(records)-1])
	}
	return reader.Snapshot(ctx)
}

func (e *DAGExecutor) stateSnapshotVersions(ctx context.Context) (map[string]string, error) {
	e.runtimeMu.RLock()
	defer e.runtimeMu.RUnlock()
	versions := make(map[string]string)
	for _, t := range e.transforms {
		snapper, ok := t.(core.StateSnapshotter)
		if !ok {
			continue
		}
		node, version, hasState, err := snapper.SnapshotState(ctx)
		if err != nil {
			return nil, err
		}
		if hasState && node != "" && version != "" {
			versions[node] = version
		}
	}
	if len(versions) == 0 {
		return nil, nil
	}
	return versions, nil
}

func (e *DAGExecutor) StateMetrics(ctx context.Context) []core.StateMetrics {
	e.runtimeMu.RLock()
	defer e.runtimeMu.RUnlock()
	var metrics []core.StateMetrics
	for _, t := range e.transforms {
		provider, ok := t.(core.StateMetricsProvider)
		if !ok {
			continue
		}
		m, hasState, err := provider.StateMetrics(ctx)
		if err != nil {
			g.Log().Warningf(ctx, "DAG pipeline %s: state metrics collection failed: %v", e.spec.Name, err)
			continue
		}
		if hasState {
			metrics = append(metrics, m)
		}
	}
	return metrics
}

func (e *DAGExecutor) TransformMetrics() []core.TransformMetrics {
	e.runtimeMu.RLock()
	defer e.runtimeMu.RUnlock()
	var metrics []core.TransformMetrics
	for nodeID, t := range e.transforms {
		provider, ok := t.(core.TransformMetricsProvider)
		if !ok {
			continue
		}
		m := provider.TransformMetrics()
		if m.Node == "" {
			m.Node = nodeID
		}
		if m.Transform == "" {
			m.Transform = t.Name()
		}
		if len(m.Counters) > 0 {
			metrics = append(metrics, m)
		}
	}
	return metrics
}

func (e *DAGExecutor) handleCheckpointBoundaryError(ctx context.Context, sinkID string, errMsg string) {
	g.Log().Errorf(ctx, "DAG pipeline %s: %s — checkpoint not saved", e.spec.Name, errMsg)
	if sinkID != "" {
		e.runtimeMu.RLock()
		breaker := e.breakers[sinkID]
		e.runtimeMu.RUnlock()
		if breaker != nil {
			breaker.RecordFailure(ctx, fmt.Errorf("%s", errMsg))
		}
	}
	if e.alertMgr != nil {
		e.alertMgr.Send(ctx, alert.Event{
			Level:   alert.LevelError,
			Title:   "DAG checkpoint boundary failure",
			Message: fmt.Sprintf("pipeline %s: %s. Source checkpoint was not advanced because state could not be bound to it.", e.spec.Name, errMsg),
			JobName: e.spec.Name,
		})
	}
}

// handleFailed routes a failed record to the DLQ. dagNodeID is the node where
// the failure happened or the sink the record was bound for; when it names a
// sink, the DLQ-write-failure path can trip that sink's circuit breaker (P5-9).
func (e *DAGExecutor) handleFailed(ctx context.Context, rec core.Record, err error, dagNodeID string) bool {
	atomic.AddInt64(&e.stats.RecordsFailed, 1)
	if e.dlqWriter == nil {
		// No DLQ configured — never drop silently. Surface at error level so a
		// record that can reach neither sink nor DLQ is visible to operators
		// (§6.1). The server always wires a DLQ writer; this is the direct/SDK
		// path.
		g.Log().Errorf(ctx, "DAG pipeline %s: record failed with no DLQ configured (source=%s): %v", e.spec.Name, rec.Metadata.Source, err)
		e.alertMgr.Send(ctx, alert.Event{
			Level:   alert.LevelError,
			Title:   "DAG record dropped — no DLQ configured",
			Message: fmt.Sprintf("pipeline %s: record failed (source=%s) with no DLQ writer: %v", e.spec.Name, rec.Metadata.Source, err),
			JobName: e.spec.Name,
		})
		return false
	}
	entry := pipeline.DLQEntry{
		JobName:    e.spec.Name,
		Record:     rec,
		Error:      err.Error(),
		ErrorClass: string(core.ClassifyError(err)),
		DAGNode:    dagNodeID,
		// First capture; the storage upsert increments attempt when the same
		// record is captured again. Never zero.
		Attempt: 1,
	}
	if node := e.spec.DAG.GetNode(dagNodeID); node != nil {
		entry.RecoveryContext = core.RecoveryCaptureContext{
			Endpoint: "dag_node", NodeID: node.ID, ConnectionKnown: true,
			ConnectionName: strings.TrimSpace(node.Connection),
		}
		if entry.RecoveryContext.ConnectionName == "" {
			entry.RecoveryContext.ConnectionName = strings.TrimSpace(node.ConnectionRef)
		}
	}
	if dlqErr := e.dlqWriter.WriteDLQ(diagnostics.WithBinding(ctx, e.diagnosticsBinding()), entry); dlqErr != nil {
		e.diagnosticDLQ(ctx, rec, "failure")
		// DLQ write itself failed — this is a potential data-loss event.
		// Do NOT increment RecordsDLQ (the record was not durably captured),
		// and escalate loudly so operators notice. Mirror the linear Runner
		// (pipeline.go) which alerts on DLQ-write failure. P5-9: also trip the
		// per-sink circuit breaker so a persistently-down DLQ cools down the
		// offending sink instead of burning through every record.
		if dagNodeID != "" {
			e.runtimeMu.RLock()
			b := e.breakers[dagNodeID]
			e.runtimeMu.RUnlock()
			if b != nil {
				b.RecordFailure(ctx, dlqErr)
			}
		}
		g.Log().Errorf(ctx, "DAG pipeline %s: DLQ write failed (potential data loss): source=%s dag_node=%s original_err=%v dlq_err=%v", e.spec.Name, rec.Metadata.Source, dagNodeID, err, dlqErr)
		e.alertMgr.Send(ctx, alert.Event{
			Level:   alert.LevelError,
			Title:   "DAG DLQ write failure — potential data loss",
			Message: fmt.Sprintf("pipeline %s: failed to write record to DLQ (%v); original error: %v", e.spec.Name, dlqErr, err),
			JobName: e.spec.Name,
		})
		return false
	}
	e.diagnosticDLQ(ctx, rec, "success")
	atomic.AddInt64(&e.stats.RecordsDLQ, 1)
	return true
}

func (e *DAGExecutor) blockSourceCheckpoint(sourceID, reason string) {
	e.mu.Lock()
	if e.checkpointBlocks == nil {
		e.checkpointBlocks = map[string]string{}
	}
	if _, exists := e.checkpointBlocks[sourceID]; !exists {
		e.checkpointBlocks[sourceID] = reason
	}
	e.mu.Unlock()
}

func (e *DAGExecutor) sourceCheckpointBlocked(sourceID string) (string, bool) {
	e.mu.RLock()
	reason, ok := e.checkpointBlocks[sourceID]
	e.mu.RUnlock()
	return reason, ok
}

// applyTransformSafely invokes a transform with panic recovery so a single
// malformed record or buggy plugin cannot crash the whole pipeline (TF-10). A
// panic is converted to an error and routed to handleFailed (→ DLQ), preserving
// the zero-loss rule while isolating the poison record.
func applyTransformSafely(ctx context.Context, t core.Transform, rec core.Record) (out core.Record, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("transform panic: %v", r)
			g.Log().Errorf(ctx, "DAG: transform panic recovered (record routed to DLQ): %v", r)
			out = core.Record{}
		}
	}()
	return t.Apply(ctx, rec)
}

// ── Helpers ──────────────────────────────────────────────────────────

// recordMsg carries a record along with the ID of its source node.
type recordMsg struct {
	lease    *resourcebudget.Lease
	rec      core.Record
	sourceID string
	seq      int64
}

func isEOF(err error) bool {
	if err == nil {
		return false
	}
	if err.Error() == "EOF" || err.Error() == "io: EOF" {
		return true
	}
	return false
}

func cloneRecord(rec core.Record) core.Record {
	clone := rec
	if rec.Data != nil {
		clone.Data = make(map[string]any, len(rec.Data))
		for k, v := range rec.Data {
			clone.Data[k] = v
		}
	}
	return clone
}

func evalCondition(cond Condition, rec core.Record) bool {
	val, ok := rec.Data[cond.Field]
	if !ok {
		return false
	}
	switch cond.Operator {
	case OpEq:
		return fmt.Sprint(val) == fmt.Sprint(cond.Value)
	case OpNe:
		return fmt.Sprint(val) != fmt.Sprint(cond.Value)
	case OpContains:
		return contains(val, cond.Value)
	case OpGt:
		return compareNumeric(val, cond.Value) > 0
	case OpLt:
		return compareNumeric(val, cond.Value) < 0
	case OpGe:
		return compareNumeric(val, cond.Value) >= 0
	case OpLe:
		return compareNumeric(val, cond.Value) <= 0
	case OpRegex:
		return matchRegex(val, cond.Value)
	default:
		g.Log().Warningf(context.Background(), "DAG: unknown condition operator %q for field %s", cond.Operator, cond.Field)
		return false
	}
}

// compareNumeric compares two values numerically when both are convertible to float64.
// Falls back to string comparison when either value is non-numeric.
func compareNumeric(a, b interface{}) int {
	af, aok := toFloat64(a)
	bf, bok := toFloat64(b)
	if aok && bok {
		switch {
		case af < bf:
			return -1
		case af > bf:
			return 1
		default:
			return 0
		}
	}
	// String fallback
	as := fmt.Sprint(a)
	bs := fmt.Sprint(b)
	switch {
	case as < bs:
		return -1
	case as > bs:
		return 1
	default:
		return 0
	}
}

// toFloat64 attempts to convert a value to float64.
func toFloat64(v interface{}) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int8:
		return float64(n), true
	case int16:
		return float64(n), true
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	case uint:
		return float64(n), true
	case uint8:
		return float64(n), true
	case uint16:
		return float64(n), true
	case uint32:
		return float64(n), true
	case uint64:
		return float64(n), true
	default:
		return 0, false
	}
}

// matchRegex tests whether the string representation of val matches the regex pattern.
func matchRegex(val, pattern interface{}) bool {
	s := fmt.Sprint(val)
	p := fmt.Sprint(pattern)
	matched, err := regexp.MatchString(p, s)
	if err != nil {
		g.Log().Warningf(context.Background(), "DAG: invalid regex pattern %q: %v", p, err)
		return false
	}
	return matched
}

func contains(haystack, needle interface{}) bool {
	h := fmt.Sprint(haystack)
	n := fmt.Sprint(needle)
	return len(h) >= len(n) && (h[:len(n)] == n || containsStr(h, n))
}

func containsStr(h, n string) bool {
	for i := 0; i <= len(h)-len(n); i++ {
		if h[i:i+len(n)] == n {
			return true
		}
	}
	return false
}

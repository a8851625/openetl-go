package pipeline

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/gogf/gf/v2/frame/g"

	"github.com/a8851625/openetl-go/internal/etl/alert"
	"github.com/a8851625/openetl-go/internal/etl/checkpoint"
	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/diagnostics"
	"github.com/a8851625/openetl-go/internal/etl/registry"
	"github.com/a8851625/openetl-go/internal/etl/resourcebudget"
	"github.com/a8851625/openetl-go/internal/etl/retry"
)

// DLQWriter is the interface for dead-letter queue persistence.
// Any type implementing Write(ctx, DLQEntry) error can serve as a DLQ writer.
type DLQWriter interface {
	WriteDLQ(ctx context.Context, entry DLQEntry) error
}

// DLQEntry is the pipeline-level representation of a dead-letter record.
type DLQEntry struct {
	JobName         string
	Record          core.Record
	Error           string
	ErrorClass      string
	IdentityContext core.DLQIdentityContext
	// Attempt is the number of times this record has been captured by the DLQ
	// (1 on first failure, incremented by the storage upsert when the same
	// record is captured again). It is never left at the zero value.
	Attempt int
	// PipelineVersion is reserved: the running runner has no durable source for
	// the spec version today, so it is persisted as 0 and must not be relied on
	// for replay decisions. Frozen identity context (format contract, primary
	// key columns, before-image state) is the drift signal instead.
	PipelineVersion int
	DAGNode         string
	RecoveryContext core.RecoveryCaptureContext
}

// maxPendingDLQ bounds the in-memory retry queue for DLQ entries whose initial
// write failed. Overflow is not data loss: the checkpoint stays blocked, so the
// source range replays on restart. The cap only bounds memory.
const maxPendingDLQ = 1000

// dlqFlushTimeout bounds one flushPendingDLQ pass. A permanently unavailable
// DLQ backend must not add an unbounded stall to every batch.
const dlqFlushTimeout = 5 * time.Second

type Status string

const (
	StatusRunning   Status = "running"
	StatusPaused    Status = "paused"
	StatusStopped   Status = "stopped"
	StatusFailed    Status = "failed"
	StatusCompleted Status = "completed"
	StatusDraining  Status = "draining"
	StatusQueued    Status = "queued"
)

// batchCommitTimeout bounds one writeBatch commit: the sink write (with
// retries), single-row isolation, DLQ writes and the checkpoint save. Each
// stage gets a fresh budget derived from the running context, so an
// exhausted batch-write budget does not cascade into the isolation stage
// (BUG-5).
const batchCommitTimeout = 30 * time.Second

// ErrRunnerStopping means a previous run still owns its runtime resources.
// Callers must wait for Done before starting another run so source/sink handles
// and transform state are never used concurrently across generations.
var ErrRunnerStopping = errors.New("pipeline runner is still stopping")

type Stats struct {
	ShardAvailability *ShardAvailability `json:"shard_availability,omitempty"`
	RecordsRead       int64              `json:"records_read"`
	RecordsWritten    int64              `json:"records_written"`
	RecordsFailed     int64              `json:"records_failed"`
	RecordsDLQ        int64              `json:"records_dlq"`
	BytesRead         int64              `json:"bytes_read"`
	BytesWritten      int64              `json:"bytes_written"`
	DLQReplayCount    int64              `json:"dlq_replay_count"`
	DLQDeleteCount    int64              `json:"dlq_delete_count"`
	LastError         string             `json:"last_error,omitempty"`
	LastErrorCode     string             `json:"last_error_code,omitempty"`
	// LastErrorRemediation is deliberately separate from LastError so API/UI
	// clients can render a safe next step without parsing human log text.
	LastErrorRemediation string     `json:"last_error_remediation,omitempty"`
	LastCheckpoint       time.Time  `json:"last_checkpoint"`
	StartedAt            *time.Time `json:"started_at,omitempty"`
	Uptime               string     `json:"uptime"`
}

type Runner struct {
	nextRunGeneration      int64
	runObservation         RunObservation
	diagnosticBinding      *diagnostics.Binding
	pendingDiagnosticBatch diagnostics.Batch
	resourcePool           *resourcebudget.Pool
	sharedResourcePool     bool
	spec                   *Spec
	source                 core.Source
	transforms             core.TransformChain
	processors             core.RecordProcessorChain
	sink                   core.Sink
	checkpointStore        core.CheckpointStore
	dlqWriter              DLQWriter
	alertManager           *alert.Manager
	retryConfig            retry.Config
	metricsHooks           *MetricsHooks
	logBuf                 *LogBuffer

	status Status
	stats  Stats
	mu     sync.RWMutex

	// frozenDuration captures total runtime when the pipeline enters a
	// non-running state (stopped/completed/failed/paused). For running
	// pipelines, Stats() computes a live value from StartedAt.
	frozenDuration time.Duration

	cancel context.CancelFunc
	// sourceCancel releases the source's session/connection only after the
	// reader/write loops have settled their durable acknowledgement boundary.
	// cancel stops new Read calls without prematurely ending that session.
	sourceCancel context.CancelFunc
	stopCh       chan struct{}
	done         chan struct{}
	// runActive is true after Start has reserved a runLoop slot and remains
	// true until that runLoop has closed its own done channel.
	runActive  bool
	completion *runCompletion
	// managedRuntime is true for runners created through NewRunner. These
	// runners rebuild source/transform/sink instances for each execution
	// generation. Hand-built runners remain useful for focused unit tests and
	// SDK injection, but callers own their component lifecycle.
	managedRuntime      bool
	runtimeNeedsRebuild bool
	reader              core.RecordReader

	hooks map[core.HookKind]core.LifecycleHook

	checkpointInterval time.Duration
	flushInterval      time.Duration
	batchSize          int
	backpressureBuffer int
	transformWorkers   int

	// recordsCh holds a reference to the backpressure channel for metrics.
	recordsCh chan queuedRecord

	// lastCheckpointSave tracks when we last persisted a checkpoint.
	// Checkpoints are saved at most once per checkpointInterval,
	// plus always on shutdown/EOF.
	lastCheckpointSave time.Time
	// uncheckpointedBatches counts batches written since last checkpoint save.
	uncheckpointedBatches int64
	// A fresh durability stage must still finish within the active shutdown
	// drain budget, rather than extending Stop/Pause by another full timeout.
	shutdownCommitDeadline time.Time
	// pendingCheckpoint* retains the latest sink-acknowledged source boundary
	// when checkpoint saves are throttled. A timer or shutdown flush persists
	// it even if no later record arrives.
	pendingCheckpointProcessed []core.Record
	pendingCheckpointCommitted []core.Record
	pendingSinkReceipts        []checkpoint.SinkWriteReceipt
	pendingSinkReceiptError    error
	// checkpointBlocked prevents a later successful batch from advancing past
	// a record that could reach neither the sink nor durable DLQ storage. It is
	// cleared automatically once every queued DLQ entry is durable again and
	// no record overflowed the queue, and
	// reset on the next Start, when the source reopens from the last durable
	// checkpoint and replays the unsafe range.
	checkpointBlocked     bool
	checkpointBlockReason string
	// dlqBlockReason is the reason recorded by the DLQ persistence path. The
	// automatic unblock only clears checkpointBlocked when this is the sole
	// reason, so a concurrent checkpoint-save failure is never cleared by a
	// successful DLQ flush.
	dlqBlockReason string
	// pendingDLQ holds failed records whose DLQ write did not succeed. While it
	// is non-empty the checkpoint stays blocked, so the affected source range
	// replays on restart unless flushPendingDLQ persists the entries first.
	// Bounded by maxPendingDLQ so a permanently unavailable DLQ backend cannot
	// grow runner memory without limit.
	pendingDLQ         []DLQEntry
	pendingDLQDropped  int64
	pendingDLQReported int64
	// Overflow is a replay gap, not just a warning suppression flag. It stays
	// set until Start reopens the source from the unchanged durable checkpoint.
	pendingDLQOverflowed bool

	// circuitBreaker pauses the source when sink failures exceed threshold.
	circuitBreaker *CircuitBreaker
	// alertChecker evaluates threshold-based alert rules periodically.
	alertChecker *AlertRuleChecker
	// lastRecordAt tracks when the last record was read (for stall detection).
	lastRecordAt time.Time
	// sinkWriteLimiter optionally limits concurrent sink.Write calls across
	// shard runners that share a ParallelRunner in the same process.
	sinkWriteLimiter chan struct{}

	// inflightBatch tracks writeBatch invocations in progress so that
	// Stop() can wait for the commit (sink write + DLQ + checkpoint) to
	// finish before tearing down the runner. Without this, Stop() races
	// with an in-flight writeBatch: it cancels the loop ctx mid-commit,
	// surfacing as spurious "context canceled" errors from sink.Write /
	// DLQ writer / checkpoint store (see runActive/stopCh shutdown flow).
	//
	// We deliberately avoid sync.WaitGroup here: its Wait must not be
	// called concurrently from multiple goroutines, but Stop() is
	// documented as idempotent and may be invoked repeatedly. The custom
	// tracker below supports concurrent waiters safely.
	inflightBatch inflightBatchTracker
}

// inflightBatchTracker is a counter guarded by a mutex plus a signaling
// channel that is closed/recreated each time the count drops to zero. It
// supports any number of concurrent Wait() callers (unlike sync.WaitGroup).
type inflightBatchTracker struct {
	mu   sync.Mutex
	n    int
	zero chan struct{}
}

func newInflightBatchTracker() inflightBatchTracker {
	return inflightBatchTracker{zero: make(chan struct{})}
}

func (t *inflightBatchTracker) add() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.zero == nil {
		t.zero = make(chan struct{})
	}
	if t.n == 0 {
		// Leaving zero: close the old signal channel so current waiters
		// that raced with us still wake, but future Wait callers block on
		// a fresh channel.
		close(t.zero)
		t.zero = make(chan struct{})
	}
	t.n++
}

func (t *inflightBatchTracker) done() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.n--
	if t.n < 0 {
		t.n = 0
	}
	if t.n == 0 {
		close(t.zero)
		t.zero = make(chan struct{})
	}
}

// wait blocks until the tracker reports zero in-flight batches, or until
// the timer fires (safety bound against a wedged sink). Returns true if
// the wait completed, false on timeout.
func (t *inflightBatchTracker) wait(timeout time.Duration) bool {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		t.mu.Lock()
		if t.n == 0 {
			t.mu.Unlock()
			return true
		}
		ch := t.zero
		t.mu.Unlock()
		if ch == nil {
			// Not initialized yet — treat as zero.
			return true
		}

		select {
		case <-ch:
			// either re-check (loop) or return
		case <-deadline.C:
			return false
		}
	}
}

func NewRunner(spec *Spec, cpStore core.CheckpointStore, dlqW DLQWriter, am *alert.Manager) (*Runner, error) {
	if err := ValidateResourceBudget(spec); err != nil {
		return nil, err
	}
	cfg := retry.DefaultConfig()
	if spec.Retry != nil {
		cfg.MaxAttempts = spec.Retry.MaxAttempts
		cfg.InitialInterval = time.Duration(spec.Retry.InitialIntervalMs) * time.Millisecond
		cfg.MaxInterval = time.Duration(spec.Retry.MaxIntervalMs) * time.Millisecond
	}

	cpInterval := time.Duration(spec.CheckpointIntervalSec) * time.Second
	if cpInterval == 0 {
		cpInterval = 30 * time.Second
	}

	bs := spec.BatchSize
	if bs == 0 {
		bs = 1000
	}

	bp := spec.BackpressureBuffer
	if bp == 0 {
		bp = 100
	}

	// Flush interval: how often to flush a partial batch to the sink.
	// Default 1 second. Configurable via flush_interval_ms in spec.
	flushIv := time.Second
	if spec.FlushIntervalMs > 0 {
		flushIv = time.Duration(spec.FlushIntervalMs) * time.Millisecond
	}
	transformWorkers := 1
	if spec.Parallelism != nil {
		transformWorkers = spec.Parallelism.TransformWorkerCount()
	}

	r := &Runner{
		spec:               spec,
		checkpointStore:    cpStore,
		dlqWriter:          dlqW,
		alertManager:       am,
		retryConfig:        cfg,
		logBuf:             NewLogBuffer(500),
		status:             StatusStopped,
		stopCh:             make(chan struct{}),
		done:               make(chan struct{}),
		checkpointInterval: cpInterval,
		flushInterval:      flushIv,
		batchSize:          bs,
		backpressureBuffer: bp,
		transformWorkers:   transformWorkers,
		managedRuntime:     true,
		inflightBatch:      newInflightBatchTracker(),
	}
	if spec.ResourceBudget != nil {
		r.resourcePool = resourcebudget.New(*spec.ResourceBudget)
	}
	if err := r.buildRuntime(); err != nil {
		return nil, err
	}
	return r, nil
}

// buildRuntime creates the components owned by one execution generation. A
// completed/stopped generation closes these components, so a later Start must
// never reuse them. Checkpoint/DLQ stores and the immutable pipeline spec stay
// shared, preserving the checkpointed at-least-once boundary across restarts.
func (r *Runner) buildRuntime() error {
	source, err := registry.BuildSource(r.spec.Source.Type, cloneConfig(r.spec.Source.Config))
	if err != nil {
		return fmt.Errorf("build source: %w", err)
	}

	var transforms core.TransformChain
	for i, tc := range r.spec.Transforms {
		config := InjectStateDefaults(r.spec.Name, TransformStateNodeID(i, tc.Type), tc.Config)
		t, err := registry.BuildTransform(tc.Type, config)
		if err != nil {
			transforms.CloseChain()
			return fmt.Errorf("build transform %s: %w", tc.Type, err)
		}
		if err := registry.EnforceDeterminism(t, RequiresDeterministicPlugins(r.spec)); err != nil {
			core.TransformChain{t}.CloseChain()
			transforms.CloseChain()
			return err
		}
		transforms = append(transforms, t)
	}

	if err := registry.EnforceDeterminism(source, RequiresDeterministicPlugins(r.spec)); err != nil {
		transforms.CloseChain()
		return err
	}
	sink, err := registry.BuildSink(r.spec.Sink.Type, cloneConfig(r.spec.Sink.Config))
	if err != nil {
		transforms.CloseChain()
		return fmt.Errorf("build sink: %w", err)
	}
	// CH-C1: bind deterministic commit-token derivation to the pipeline key
	// so dedup tokens cannot collide across pipelines on the same target.
	if ks, ok := sink.(core.PipelineKeySetter); ok {
		ks.SetPipelineKey(r.spec.Name)
	}

	hooks := &MetricsHooks{}
	if err := registry.EnforceDeterminism(sink, RequiresDeterministicPlugins(r.spec)); err != nil {
		transforms.CloseChain()
		_ = sink.Close()
		return err
	}
	r.source = source
	r.transforms = transforms
	r.processors = BuildProcessors(r.spec)
	r.sink = &SinkWriteHook{Hooks: hooks, Sink: sink}
	r.metricsHooks = hooks
	r.hooks = BuildHooks(r.spec.Name, r.spec.Hooks)
	r.circuitBreaker = nil
	if r.spec.CircuitBreaker != nil {
		r.circuitBreaker = NewCircuitBreaker(*r.spec.CircuitBreaker, r.alertManager, r.spec.Name)
	}
	r.alertChecker = nil
	if r.spec.AlertRules != nil {
		r.alertChecker = NewAlertRuleChecker(*r.spec.AlertRules, r.alertManager, r.spec.Name)
	}
	return nil
}

func (r *Runner) Status() Status {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return drainStatus(r.status, r.done, r.runActive)
}

func (r *Runner) freezeDurationLocked() {
	if r.stats.StartedAt == nil {
		return
	}
	r.frozenDuration += time.Since(*r.stats.StartedAt)
	r.stats.StartedAt = nil
}

func (r *Runner) Duration() time.Duration {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.stats.StartedAt != nil {
		return (r.frozenDuration + time.Since(*r.stats.StartedAt)).Truncate(time.Second)
	}
	return r.frozenDuration.Truncate(time.Second)
}

func (r *Runner) Stats() Stats {
	r.mu.RLock()
	defer r.mu.RUnlock()
	s := r.stats
	if s.StartedAt == nil {
		s.Uptime = r.frozenDuration.Truncate(time.Second).String()
	} else {
		total := r.frozenDuration + time.Since(*s.StartedAt)
		s.Uptime = total.Truncate(time.Second).String()
	}
	return s
}

func (r *Runner) LogBuffer() *LogBuffer { return r.logBuf }

func (r *Runner) setSinkWriteLimiter(limiter chan struct{}) {
	r.sinkWriteLimiter = limiter
}

func (r *Runner) Shards() []ShardInfo {
	return []ShardInfo{{Index: 0, Status: r.Status(), Stats: r.Stats()}}
}

func (r *Runner) logInfo(msg string) {
	g.Log().Infof(context.Background(), "[%s] %s", r.spec.Name, msg)
	r.logBuf.Info(msg)
}

func (r *Runner) logError(msg string) {
	g.Log().Errorf(context.Background(), "[%s] %s", r.spec.Name, msg)
	r.logBuf.Error(msg)
}

func (r *Runner) logWarn(msg string) {
	g.Log().Warningf(context.Background(), "[%s] %s", r.spec.Name, msg)
	r.logBuf.Warn(msg)
}

func (r *Runner) logDebug(msg string) {
	r.logBuf.Debug(msg)
}

func (r *Runner) MetricsSnapshot() MetricsSnapshot {
	r.mu.RLock()
	hooks, records, pool := r.metricsHooks, r.recordsCh, r.resourcePool
	r.mu.RUnlock()
	snap := MetricsSnapshot{}
	if hooks != nil {
		snap = hooks.Snapshot()
	}
	if records != nil {
		snap.BackpressureDepth = len(records)
		snap.BackpressureCapacity = cap(records)
	}
	if pool != nil {
		resources := pool.Snapshot()
		snap.ResourceBudget = &resources
	}
	return snap
}
func (r *Runner) ActiveRun() bool { r.mu.RLock(); defer r.mu.RUnlock(); return r.runActive }

func (r *Runner) IncrementDLQReplay(n int64) {
	r.mu.Lock()
	r.stats.DLQReplayCount += n
	r.mu.Unlock()
}

func (r *Runner) IncrementDLQDelete(n int64) {
	r.mu.Lock()
	r.stats.DLQDeleteCount += n
	r.mu.Unlock()
}

// CircuitBreakerState returns the breaker state code for Prometheus metrics.
func (r *Runner) CircuitBreakerState() int {
	if r.circuitBreaker == nil {
		return 0
	}
	return r.circuitBreaker.StateCode()
}

// SinkMetrics returns per-sink metrics from sinks that implement SinkMetricsProvider.
func (r *Runner) SinkMetrics() []core.SinkMetrics {
	if provider, ok := r.sink.(core.SinkMetricsProvider); ok {
		return []core.SinkMetrics{provider.SinkMetrics()}
	}
	return nil
}

func (r *Runner) StateMetrics() []core.StateMetrics {
	metrics, err := r.transforms.StateMetrics(context.Background())
	if err != nil {
		r.logWarn(fmt.Sprintf("state metrics collection failed: %v", err))
		return nil
	}
	return metrics
}

func (r *Runner) TransformMetrics() []core.TransformMetrics {
	return r.transforms.TransformMetrics()
}

// addRecordsRead atomically increments RecordsRead under mutex and returns new value.
func (r *Runner) addRecordsRead(delta int64) int64 {
	r.mu.Lock()
	r.stats.RecordsRead += delta
	v := r.stats.RecordsRead
	r.mu.Unlock()
	return v
}

func (r *Runner) addRecordsWritten(delta int64) int64 {
	r.mu.Lock()
	r.stats.RecordsWritten += delta
	v := r.stats.RecordsWritten
	r.mu.Unlock()
	return v
}

func (r *Runner) addRecordsFailed(delta int64) {
	r.mu.Lock()
	r.stats.RecordsFailed += delta
	r.mu.Unlock()
}

func (r *Runner) addRecordsDLQ(delta int64) {
	r.mu.Lock()
	r.stats.RecordsDLQ += delta
	r.mu.Unlock()
}

func (r *Runner) setLastError(msg string) {
	r.mu.Lock()
	r.stats.LastError = msg
	r.mu.Unlock()
}

func (r *Runner) setCheckpointFailure(prefix string, err error) {
	if err == nil {
		return
	}
	code := "checkpoint_invalid"
	remediation := "Keep the pipeline stopped, verify or repair the persisted source position, then retry; reset only after confirming the sink can absorb replay."
	var actionable *core.CheckpointValidationError
	if errors.As(err, &actionable) {
		code = actionable.ErrorCode()
		remediation = actionable.ErrorRemediation()
	}
	msg := err.Error()
	if prefix != "" {
		msg = fmt.Sprintf("%s: %s", prefix, msg)
	}
	r.mu.Lock()
	r.stats.LastError = msg
	r.stats.LastErrorCode = code
	r.stats.LastErrorRemediation = remediation
	r.mu.Unlock()
}

func (r *Runner) setLastCheckpoint(t time.Time) {
	r.mu.Lock()
	r.stats.LastCheckpoint = t
	r.mu.Unlock()
}

// recordsRead returns the current RecordsRead count under the lock.
func (r *Runner) recordsRead() int64 {
	r.mu.RLock()
	v := r.stats.RecordsRead
	r.mu.RUnlock()
	return v
}

func (r *Runner) recordsWritten() int64 {
	r.mu.RLock()
	v := r.stats.RecordsWritten
	r.mu.RUnlock()
	return v
}

func (r *Runner) recordsFailed() int64 {
	r.mu.RLock()
	v := r.stats.RecordsFailed
	r.mu.RUnlock()
	return v
}

func (r *Runner) Start(ctx context.Context) error {
	r.mu.Lock()
	if r.closeFailedLocked() {
		r.mu.Unlock()
		return &DrainError{Code: "runtime_close_failed"}
	}
	if r.status == StatusRunning {
		r.mu.Unlock()
		return fmt.Errorf("pipeline %s is already running", r.spec.Name)
	}
	if r.runActive {
		r.mu.Unlock()
		return fmt.Errorf("pipeline %s: %w", r.spec.Name, ErrRunnerStopping)
	}
	if r.managedRuntime && r.runtimeNeedsRebuild {
		if err := r.buildRuntime(); err != nil {
			r.status = StatusFailed
			r.mu.Unlock()
			return err
		}
		r.runtimeNeedsRebuild = false
	}
	r.logBuf = NewLogBuffer(500)
	r.status = StatusRunning
	r.frozenDuration = 0
	now := time.Now()
	r.stats = Stats{StartedAt: &now}
	r.runObservation = RunObservation{Generation: r.nextRunGeneration, StartedAt: &now, Tables: make(map[string]TableDeliveryObservation)}
	r.reader = nil
	if r.spec.ResourceBudget != nil && !r.sharedResourcePool {
		r.resourcePool = resourcebudget.New(*r.spec.ResourceBudget)
	}
	r.recordsCh = nil
	r.lastCheckpointSave = time.Time{}
	r.uncheckpointedBatches = 0
	r.shutdownCommitDeadline = time.Time{}
	r.pendingCheckpointProcessed = nil
	r.pendingCheckpointCommitted = nil
	r.pendingSinkReceipts = nil
	r.pendingSinkReceiptError = nil
	r.checkpointBlocked = false
	r.checkpointBlockReason = ""
	r.dlqBlockReason = ""
	r.pendingDLQ = nil
	r.pendingDLQDropped = 0
	r.pendingDLQReported = 0
	r.pendingDLQOverflowed = false
	r.done = make(chan struct{})
	r.completion = &runCompletion{done: r.done}
	r.runActive = true
	done := r.done
	ctx, cancel := context.WithCancel(ctx)
	r.cancel = cancel
	r.mu.Unlock()

	// markStartFailed tears the half-started runner down. stage/err are
	// recorded into stats so API/UI surfaces (pipeline detail Issues, global
	// Issues, dashboard) show the startup failure instead of an empty
	// last_error that rendered "No open issues" for a failed pipeline (UI-A.3).
	markStartFailed := func(stage string, startErr error) {
		closeErr := r.closeRuntime()
		r.mu.Lock()
		active := r.runActive
		if active {
			r.runActive = false
		}
		if startErr != nil {
			var actionable *core.CheckpointValidationError
			if errors.As(startErr, &actionable) {
				r.stats.LastErrorCode = actionable.ErrorCode()
				r.stats.LastErrorRemediation = actionable.ErrorRemediation()
			}
			r.stats.LastError = fmt.Sprintf("%s: %v", stage, startErr)
			// Checkpoint-stage failures already carry a precise machine code
			// (e.g. checkpoint.file.invalid) plus targeted remediation from
			// setCheckpointFailure — do not overwrite them with the generic
			// startup code.
			if !strings.HasPrefix(r.stats.LastErrorCode, "checkpoint") {
				r.stats.LastErrorCode = "startup_failed"
				r.stats.LastErrorRemediation = "Fix the reported startup error (connection/credentials/schema), then start the pipeline again."
			}
		}
		cancel := r.cancel
		if r.completion != nil && r.completion.done == done {
			r.completion.err = r.drainErrorLocked()
			if closeErr != nil {
				r.completion.err = &DrainError{Code: "runtime_close_failed", Cause: closeErr}
			}
		}
		if active {
			close(done)
		}
		r.mu.Unlock()
		if cancel != nil {
			cancel()
		}
	}

	g.Log().Infof(ctx, "[%s] Opening sink...", r.spec.Name)
	if err := r.sink.Open(ctx); err != nil {
		r.setStatus(StatusFailed)
		r.logError(fmt.Sprintf("Failed to open sink: %v", err))
		markStartFailed("open sink", err)
		return fmt.Errorf("open sink: %w", err)
	}
	if validator, ok := targetContractValidatorForSink(r.sink); ok {
		if err := validator.ValidateTargetContract(ctx); err != nil {
			r.setStatus(StatusFailed)
			r.logError(fmt.Sprintf("Target contract validation failed: %v", err))
			markStartFailed("validate target contract", err)
			return fmt.Errorf("validate target contract: %w", err)
		}
	}

	// Optional schema validation + typed auto_create: if source describes its
	// schema, feed it to sinks that implement SourceSchemaConsumer (so
	// information_schema types drive target DDL) and to SchemaValidators.
	if descriptor, ok := r.source.(core.SchemaDescriptor); ok {
		schema, err := descriptor.Describe(ctx)
		if err != nil {
			r.setStatus(StatusFailed)
			r.logError(fmt.Sprintf("Source schema description failed: %v", err))
			markStartFailed("describe source schema", err)
			return fmt.Errorf("describe source schema: %w", err)
		}
		if len(schema.Columns) > 0 {
			if consumer, ok := sourceSchemaConsumerForSink(r.sink); ok {
				consumer.SetSourceSchema(schema)
				r.logInfo(fmt.Sprintf("Source schema applied to sink for typed auto_create: %d columns", len(schema.Columns)))
			}
			if validator, ok := schemaValidatorForSink(r.sink); ok {
				if err := validator.ValidateSchema(ctx, schema); err != nil {
					r.setStatus(StatusFailed)
					r.logError(fmt.Sprintf("Schema validation failed: %v", err))
					markStartFailed("schema validation", err)
					return fmt.Errorf("schema validation: %w", err)
				}
				r.logInfo(fmt.Sprintf("Schema validated: %d columns", len(schema.Columns)))
			}
		}
		if len(schema.TableSchemas) > 0 {
			if consumer, ok := sourceTableSchemaConsumerForSink(r.sink); ok {
				consumer.SetSourceTableSchemas(schema.TableSchemas)
				r.logInfo(fmt.Sprintf("Source table schemas applied to sink for typed auto_create: %d tables", len(schema.TableSchemas)))
			}
		}
	}

	var cp *core.Checkpoint
	if r.checkpointStore != nil {
		loaded, err := r.checkpointStore.Load(ctx, r.spec.Name)
		if err != nil {
			r.setStatus(StatusFailed)
			r.setCheckpointFailure("load checkpoint", err)
			r.logError(fmt.Sprintf("Failed to load checkpoint: %v", err))
			markStartFailed("load checkpoint", err)
			return fmt.Errorf("load checkpoint: %w", err)
		}
		if loaded != nil {
			cp, err = checkpoint.UnwrapForSource(loaded)
			if err != nil {
				r.setStatus(StatusFailed)
				r.setCheckpointFailure("validate checkpoint", err)
				r.logError(fmt.Sprintf("Invalid checkpoint: %v", err))
				markStartFailed("validate checkpoint", err)
				return fmt.Errorf("validate checkpoint: %w", err)
			}
			r.logInfo("Resuming from checkpoint")
		}
	}

	if validator, ok := r.source.(core.CheckpointValidator); ok {
		if err := validator.ValidateCheckpoint(ctx, cp); err != nil {
			r.setStatus(StatusFailed)
			r.setCheckpointFailure("validate source checkpoint", err)
			r.logError(fmt.Sprintf("Invalid source checkpoint: %v", err))
			markStartFailed("validate source checkpoint", err)
			return fmt.Errorf("validate source checkpoint: %w", err)
		}
	}

	g.Log().Infof(ctx, "[%s] Opening source...", r.spec.Name)
	sourceCtx, sourceCancel := context.WithCancel(context.WithoutCancel(ctx))
	r.mu.Lock()
	r.sourceCancel = sourceCancel
	r.mu.Unlock()
	// Open must still honor startup cancellation/deadlines. Detach this bridge
	// after Open so pause/stop can cancel reads while the source retains its
	// WAL connection or consumer session for the final persisted checkpoint ACK.
	stopOpenCancellation := context.AfterFunc(ctx, sourceCancel)
	reader, err := r.source.Open(sourceCtx, cp)
	stopOpenCancellation()
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		if reader != nil {
			r.mu.Lock()
			r.reader = reader
			r.mu.Unlock()
		}
		r.setStatus(StatusFailed)
		r.logError(fmt.Sprintf("Failed to open source: %v", err))
		markStartFailed("open source", err)
		return fmt.Errorf("open source: %w", err)
	}

	// Wrap reader with framework-level shard filter when parallelism > 1
	// for sources that don't handle sharding natively.
	if r.spec.Parallelism != nil && r.spec.Parallelism.LogicalShardCount() > 1 {
		switch r.spec.Source.Type {
		case "mysql_batch", "mysql_cdc", "mysql_snapshot_cdc", "postgres_cdc", "kafka", "http":
			// These sources handle sharding natively (SQL-level, consumer-group,
			// or page-modulo). The decorator would double-filter — skip it.
		default:
			sc := core.ReadShardConfig(r.spec.Source.Config)
			reader = core.NewShardedReader(reader, sc)
		}
	}
	r.mu.Lock()
	r.reader = reader
	r.mu.Unlock()

	// Fire OnInit hook after source+sink are opened.
	fireHook(ctx, r.hooks, core.HookOnInit, core.HookContext{
		PipelineName: r.spec.Name,
		Config:       r.spec.Hooks.getConfig(core.HookOnInit),
	})

	r.logInfo(fmt.Sprintf("Pipeline started (%s → %s)", r.spec.Source.Type, r.spec.Sink.Type))
	go r.runLoop(ctx, done)
	return nil
}

func sourceSchemaConsumerForSink(sink core.Sink) (core.SourceSchemaConsumer, bool) {
	if consumer, ok := sink.(core.SourceSchemaConsumer); ok {
		return consumer, true
	}
	if hook, ok := sink.(*SinkWriteHook); ok {
		consumer, ok := hook.Sink.(core.SourceSchemaConsumer)
		return consumer, ok
	}
	return nil, false
}

func sourceTableSchemaConsumerForSink(sink core.Sink) (core.SourceTableSchemaConsumer, bool) {
	if consumer, ok := sink.(core.SourceTableSchemaConsumer); ok {
		return consumer, true
	}
	if hook, ok := sink.(*SinkWriteHook); ok {
		consumer, ok := hook.Sink.(core.SourceTableSchemaConsumer)
		return consumer, ok
	}
	return nil, false
}

func schemaValidatorForSink(sink core.Sink) (core.SchemaValidator, bool) {
	if validator, ok := sink.(core.SchemaValidator); ok {
		return validator, true
	}
	if hook, ok := sink.(*SinkWriteHook); ok {
		validator, ok := hook.Sink.(core.SchemaValidator)
		return validator, ok
	}
	return nil, false
}

func targetContractValidatorForSink(sink core.Sink) (core.TargetContractValidator, bool) {
	if validator, ok := sink.(core.TargetContractValidator); ok {
		return validator, true
	}
	if hook, ok := sink.(*SinkWriteHook); ok {
		validator, ok := hook.Sink.(core.TargetContractValidator)
		return validator, ok
	}
	return nil, false
}

func (r *Runner) Stop() error {
	return r.StopContext(context.Background())
}

// Pause stops new reads and waits for the captured execution to finish its
// durable boundary and close resources. Resume rebuilds from the checkpoint.
func (r *Runner) Pause() error {
	return r.PauseContext(context.Background())
}

// Resume restarts reading from the existing checkpoint after a Pause.
// Internally it calls Start() which loads the checkpoint.
func (r *Runner) Resume(ctx context.Context) error {
	return r.Start(ctx)
}

func (r *Runner) setStatus(s Status) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if s != StatusRunning && r.status == StatusRunning {
		r.freezeDurationLocked()
	}
	r.status = s
}

// closeRuntime releases components owned by the current execution generation.
// It is called only after the reader/write loops are quiescent, or when Start
// fails before they begin. The next managed Start builds fresh components while
// retaining the existing checkpoint store and checkpoint key.
func (r *Runner) closeRuntime() error {
	r.mu.Lock()
	reader := r.reader
	r.reader = nil
	sourceCancel := r.sourceCancel
	r.sourceCancel = nil
	transforms := r.transforms
	sink := r.sink
	hooks := r.hooks
	if r.managedRuntime {
		r.runtimeNeedsRebuild = true
	}
	r.mu.Unlock()
	if sourceCancel != nil {
		sourceCancel()
	}
	if provider, ok := reader.(core.ReadProgressProvider); ok {
		progress := provider.ReadProgress()
		r.mu.Lock()
		r.runObservation.Source = &progress
		r.mu.Unlock()
	}

	var closeErrors []error
	if reader != nil {
		closeErrors = append(closeErrors, reader.Close())
	}
	closeErrors = append(closeErrors, transforms.CloseChainWithError())
	if sink != nil {
		closeErrors = append(closeErrors, sink.Close())
	}
	fireHook(context.Background(), hooks, core.HookOnShutdown, core.HookContext{
		PipelineName: r.spec.Name,
		Config:       r.spec.Hooks.getConfig(core.HookOnShutdown),
	})
	return errors.Join(closeErrors...)
}

func (r *Runner) runLoop(ctx context.Context, done chan struct{}) {
	r.mu.RLock()
	completion := r.completion
	r.mu.RUnlock()
	defer func() {
		if rec := recover(); rec != nil {
			r.mu.Lock()
			r.stats.LastError = fmt.Sprintf("pipeline panic: %v", rec)
			r.freezeDurationLocked()
			r.mu.Unlock()
			r.setStatus(StatusFailed)
			r.logError(fmt.Sprintf("Pipeline panic: %v", rec))
		}
		closeErr := r.closeRuntime()

		r.mu.Lock()
		if closeErr != nil {
			r.freezeDurationLocked()
			r.status = StatusFailed
			r.stats.LastError = "Runtime resource shutdown failed; checkpoint and DLQ are preserved"
			r.stats.LastErrorCode = "runtime_close_failed"
			r.stats.LastErrorRemediation = "Repair source/sink resources and restart the process to release them, retaining the checkpoint and DLQ."
		}
		if r.checkpointBlocked && r.status != StatusFailed {
			r.freezeDurationLocked()
			r.status = StatusFailed
			if r.stats.LastErrorCode == "" {
				r.stats.LastErrorCode = "drain_checkpoint_blocked"
				r.stats.LastError = "Drain ended with an uncommitted source range; checkpoint and pending DLQ are preserved"
				r.stats.LastErrorRemediation = "Repair checkpoint/DLQ storage, then restart from the preserved position; do not reset it."
			}
		}
		if r.status == StatusRunning {
			r.freezeDurationLocked()
			r.status = StatusStopped
		}
		r.mu.Unlock()
		r.logInfo(fmt.Sprintf("Pipeline finished. written=%d read=%d failed=%d", r.recordsWritten(), r.recordsRead(), r.recordsFailed()))
		r.mu.Lock()
		cancel := r.cancel
		if r.done == done {
			r.runActive = false
		}
		if completion != nil && completion.done == done {
			completion.err = r.drainErrorLocked()
			if closeErr != nil {
				completion.err = &DrainError{Code: "runtime_close_failed", Cause: closeErr}
			}
		}
		close(done)
		r.mu.Unlock()
		if cancel != nil {
			cancel()
		}
	}()

	records := make(chan queuedRecord, r.backpressureBuffer)
	r.mu.Lock()
	r.recordsCh = records
	r.mu.Unlock()
	var rwg sync.WaitGroup

	rwg.Add(1)
	go func() {
		defer rwg.Done()
		defer close(records)
		defer func() {
			if rec := recover(); rec != nil {
				r.mu.Lock()
				r.stats.LastError = fmt.Sprintf("readLoop panic: %v", rec)
				r.status = StatusFailed
				r.mu.Unlock()
				r.logError(fmt.Sprintf("readLoop panic: %v", rec))
			}
		}()
		r.readLoop(ctx, records)
	}()

	rwg.Add(1)
	go func() {
		defer rwg.Done()
		defer func() {
			if rec := recover(); rec != nil {
				r.mu.Lock()
				r.stats.LastError = fmt.Sprintf("writeLoop panic: %v", rec)
				r.status = StatusFailed
				r.mu.Unlock()
				r.logError(fmt.Sprintf("writeLoop panic: %v", rec))
			}
		}()
		r.writeLoop(ctx, records)
	}()

	// Alert rule checker: evaluate thresholds periodically.
	if r.alertChecker != nil {
		rwg.Add(1)
		go func() {
			defer rwg.Done()
			ticker := time.NewTicker(r.alertChecker.Interval())
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					// Read lastRecordAt under RLock: it is a 3-word time.Time
					// written from readLoop under r.mu (PC-3). An unlocked read
					// is a torn read and a -race failure.
					r.mu.RLock()
					lastRecordAt := r.lastRecordAt
					r.mu.RUnlock()
					r.alertChecker.Check(ctx, r.Stats(), r.metricsHooks.Snapshot(), lastRecordAt)
				case <-ctx.Done():
					return
				}
			}
		}()
	}

	rwg.Wait()
	// Canceled writer paths leave queue entries for source replay; release their retained-memory leases.
	for item := range records {
		item.lease.Release()
	}
}

func (r *Runner) Wait() {
	<-r.Done()
}

func (r *Runner) Done() <-chan struct{} {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.done
}

func (r *Runner) readLoop(ctx context.Context, records chan<- queuedRecord) {
	consecutiveErrors := 0
	for {
		start := time.Now()
		if r.useSourceBatchRead() {
			batch, err := r.reader.ReadBatch(ctx, r.batchSize)
			if r.metricsHooks != nil {
				r.metricsHooks.RecordSourceRead(start)
			}
			if err != nil {
				if r.handleReadError(ctx, err, &consecutiveErrors) {
					return
				}
				continue
			}
			if len(batch) == 0 {
				r.markSourceExhausted()
				return
			}
			consecutiveErrors = 0
			for _, rec := range batch {
				if !r.emitReadRecord(ctx, records, rec) {
					return
				}
			}
			continue
		}

		rec, err := r.reader.Read(ctx)
		if r.metricsHooks != nil {
			r.metricsHooks.RecordSourceRead(start)
		}
		if err != nil {
			if r.handleReadError(ctx, err, &consecutiveErrors) {
				return
			}
			continue
		}
		consecutiveErrors = 0

		if !r.emitReadRecord(ctx, records, rec) {
			return
		}
	}
}

func (r *Runner) useSourceBatchRead() bool {
	// mysql_batch can fetch an indexed page from the database. Calling Read()
	// would force ReadBatch(ctx, 1), turning a configured page into one SQL
	// query per row. Other readers keep the existing single-record behavior
	// until their batch checkpoint semantics are audited.
	return r.resourcePool == nil && r.spec.Source.Type == "mysql_batch"
}

func (r *Runner) handleReadError(ctx context.Context, err error, consecutiveErrors *int) bool {
	if ctx.Err() != nil {
		return true
	}
	var actionable *core.CheckpointValidationError
	if errors.As(err, &actionable) {
		r.setCheckpointFailure("source history unavailable", err)
		r.mu.Lock()
		r.status = StatusFailed
		r.mu.Unlock()
		r.emitDiagnostic(ctx, "retry", "failure", actionable.ErrorCode(), 0, 1, "", "")
		r.alertManager.Send(ctx, alert.Event{Level: alert.LevelError, Title: "Source history unavailable", Message: err.Error(), JobName: r.spec.Name})
		return true
	}
	if errors.Is(err, io.EOF) {
		r.markSourceExhausted()
		return true
	}

	(*consecutiveErrors)++
	r.emitDiagnostic(ctx, "retry", "failure", "source_read_failed", 0, *consecutiveErrors+1, "", "")
	r.mu.Lock()
	r.stats.LastError = err.Error()
	r.mu.Unlock()

	r.logWarn(fmt.Sprintf("Read error (x%d): %v", *consecutiveErrors, err))

	r.alertManager.Send(ctx, alert.Event{
		Level:   alert.LevelError,
		Title:   "Pipeline read error",
		Message: err.Error(),
		JobName: r.spec.Name,
	})

	backoff := time.Duration(*consecutiveErrors) * time.Second
	if backoff > 30*time.Second {
		backoff = 30 * time.Second
	}
	select {
	case <-time.After(backoff):
		return false
	case <-ctx.Done():
		return true
	}
}

func (r *Runner) markSourceExhausted() {
	r.mu.Lock()
	r.freezeDurationLocked()
	r.status = StatusCompleted
	r.mu.Unlock()
	r.logInfo(fmt.Sprintf("Source exhausted (EOF). written=%d read=%d", r.recordsWritten(), r.recordsRead()))
}

func (r *Runner) emitReadRecord(ctx context.Context, records chan<- queuedRecord, rec core.Record) bool {
	rec.Metadata.Source = r.spec.Name

	// Apply pipeline-level record processors (table mapping, enrichment, masking, etc.).
	if len(r.processors) > 0 {
		processed, pErr := r.processors.Apply(ctx, rec)
		if pErr != nil {
			r.logWarn(fmt.Sprintf("record processor error: %v", pErr))
		} else {
			rec = processed
		}
	}

	item, err := r.budgetRecord(ctx, rec)
	if err != nil {
		if ctx.Err() == nil {
			r.failResourceBudget(err)
		}
		return false
	}
	select {
	case records <- item:
		r.mu.Lock()
		r.lastRecordAt = time.Now()
		r.mu.Unlock()
		read := r.addRecordsRead(1)
		r.observeDelivery([]core.Record{rec}, false)
		if read%1000 == 0 {
			written := r.recordsWritten()
			r.logDebug(fmt.Sprintf("read=%d written=%d", read, written))
		}
		return true
	case <-ctx.Done():
		item.lease.Release()
		return false
	}
}

func (r *Runner) writeLoop(ctx context.Context, records <-chan queuedRecord) {
	batch := make([]core.Record, 0, r.batchSize)
	var leases []*resourcebudget.Lease
	var batchBytes int64
	releaseBatch := func() {
		for _, lease := range leases {
			lease.Release()
		}
		leases = nil
		batchBytes = 0
	}
	defer releaseBatch()
	ticker := time.NewTicker(r.flushInterval)
	defer ticker.Stop()

	flush := func() {
		if len(batch) == 0 {
			return
		}
		r.writeBatch(ctx, batch)
		batch = batch[:0]
		releaseBatch()
	}

	// forceFlushAndCheckpoint writes the batch and forces a checkpoint save
	// (used on EOF/shutdown to ensure the last position is persisted). It uses
	// a fresh background context because the loop ctx may already be cancelled
	// by Stop() — without this, the final flush would be aborted by ctx.Err()
	// and the in-flight batch would be lost (PC-2). Mirrors the ctx.Done branch.
	forceFlushAndCheckpoint := func() {
		if len(batch) > 0 {
			// Force checkpoint save on final flush.
			r.mu.Lock()
			r.uncheckpointedBatches = 10
			r.mu.Unlock()
			flushCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			r.writeBatch(flushCtx, batch)
			cancel()
			batch = batch[:0]
			releaseBatch()
		}
		flushCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		r.flushPendingDLQ()
		r.flushPendingCheckpoint(flushCtx, true)
		cancel()
	}

	for {
		select {
		case item, ok := <-records:
			if !ok {
				forceFlushAndCheckpoint()
				// Drain any buffered state in transforms (e.g. windows).
				// Use a fresh background ctx for the same reason as the flush
				// above — the loop ctx may be cancelled on Stop (PC-2).
				flushCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				if flushed, err := r.transforms.FlushChain(flushCtx); err == nil && len(flushed) > 0 {
					r.mu.Lock()
					r.uncheckpointedBatches = 10
					r.mu.Unlock()
					r.writeBatch(flushCtx, flushed)
				}
				cancel()
				return
			}
			if r.resourcePool != nil && len(batch) > 0 && batchBytes+item.bytes > r.resourcePool.Snapshot().Limits.MaxBatchBytes {
				flush()
			}
			batch = append(batch, item.record)
			if item.lease != nil {
				leases = append(leases, item.lease)
			}
			batchBytes += item.bytes
			if len(batch) >= r.batchSize {
				flush()
			}
		case <-ticker.C:
			flush()
			// Retry queued DLQ writes even when no new records arrive, so an idle
			// CDC stream recovers its checkpoint block as soon as the DLQ does.
			r.flushPendingDLQ()
			r.flushPendingCheckpoint(ctx, false)
		case <-ctx.Done():
			// On context cancellation (stop/pause/config-change), flush the
			// in-flight batch using a fresh background context so the sink
			// write isn't immediately cancelled. This prevents data loss
			// when the batch was already read from the source.
			flushCtx, flushCancel := context.WithTimeout(context.Background(), 10*time.Second)
			if len(batch) > 0 {
				r.mu.Lock()
				r.uncheckpointedBatches = 10
				r.mu.Unlock()
				r.writeBatch(flushCtx, batch)
			}
			r.flushPendingDLQ()
			r.flushPendingCheckpoint(flushCtx, true)
			flushCancel()
			batch = batch[:0]
			releaseBatch()
			return
		}
	}
}

// durableCommitContext preserves durability after caller cancellation while
// honoring explicit caller and shutdown deadlines. Each stage gets a fresh
// budget: an exhausted sink/isolation budget cannot poison checkpoint storage.
func (r *Runner) durableCommitContext(caller context.Context) (context.Context, context.CancelFunc) {
	deadline := time.Now().Add(batchCommitTimeout)
	if d, ok := caller.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	r.mu.RLock()
	shutdownDeadline := r.shutdownCommitDeadline
	r.mu.RUnlock()
	if !shutdownDeadline.IsZero() && shutdownDeadline.Before(deadline) {
		deadline = shutdownDeadline
	}
	commitCtx, cancel := context.WithDeadline(context.WithoutCancel(caller), deadline)
	return diagnostics.CopyBatch(caller, commitCtx), cancel
}

func (r *Runner) writeBatch(ctx context.Context, batch []core.Record) {
	r.mu.RLock()
	binding := r.diagnosticBinding
	r.mu.RUnlock()
	ctx = diagnostics.WithBatch(ctx, binding.NewBatch())
	r.inflightBatch.add()
	defer r.inflightBatch.done()

	// Cooldown is source backpressure, not a sink commit. In particular the
	// default 30s cooldown must not exhaust the 30s durability deadline before
	// the recovered sink gets its probe. Stop while waiting leaves this batch
	// uncheckpointed, so its source range replays on restart.
	if r.circuitBreaker != nil && !r.circuitBreaker.Allow() {
		r.logInfo("Circuit breaker open, waiting for cooldown before sink write...")
		if err := r.circuitBreaker.wait(ctx); err != nil {
			return
		}
	}

	// A batch commit (sink write + DLQ routing + checkpoint save) must
	// survive Stop(): the loop ctx is cancelled by Stop() the instant the
	// user requests shutdown, but abandoning a half-written batch would
	// surface as spurious "context canceled" errors from sink.Write /
	// dlqWriter.WriteDLQ / checkpointStore.Save and risk data loss. We
	// therefore derive a commit ctx from context.Background() with a
	// bounded timeout. If the caller supplied an explicit deadline (e.g.
	// the 10s shutdown flush path), honor the shorter of the two so that
	// forced shutdowns still time out.
	commitCtx, commitCancel := r.durableCommitContext(ctx)
	defer commitCancel()

	// commitCtx bounds transforms and the initial sink write. DLQ routing has
	// its own durability budget; isolation and checkpoint persistence each use
	// a fresh budget. In particular a recovered sink must not hand an expired
	// initial write context to checkpoint storage.
	//
	// runCtx keeps the original "should we still be running" context so that
	// later stages (single-row isolation) can derive a FRESH deadline after
	// commitCtx may already be exhausted by the batch write + retries.
	// Reusing an exhausted commitCtx for isolation makes every per-record
	// retry fail immediately with context deadline exceeded, amplifying one
	// transient sink timeout into a whole-batch DLQ flood (BUG-5).
	runCtx := ctx
	ctx = commitCtx

	var transformed []core.Record
	processed := make([]core.Record, len(batch))
	copy(processed, batch)
	filteredCount := 0
	transformFailureCount := 0
	identityFailureCount := 0
	sourceFailureCount := 0
	batchTransformZeroOutput := false
	checkpointBoundarySafe := true

	// Source parsers attach record-scoped rejections when a concrete source
	// position cannot safely become a normal record. Persist those records to
	// DLQ before transforms/sink, while retaining the original batch in
	// processed so a successful DLQ write can be bound to its checkpoint.
	accepted := make([]core.Record, 0, len(batch))
	for _, rec := range batch {
		if rec.Rejection == nil {
			accepted = append(accepted, rec)
			continue
		}
		sourceFailureCount++
		if !r.handleFailedRecordAt(ctx, rec, sourceRecordRejectionError(rec.Rejection), "source") {
			checkpointBoundarySafe = false
		}
	}
	batch = accepted

	hasBatch := r.hasBatchTransform()

	if len(batch) == 0 {
		transformed = nil
	} else if hasBatch {
		// Batch path: process the entire batch through the chain.
		out, err := r.transforms.ApplyBatch(ctx, batch)
		if err != nil {
			var partial core.PartialTransformError
			if !errors.As(err, &partial) {
				for _, rec := range batch {
					if !r.handleFailedRecord(ctx, rec, err) {
						checkpointBoundarySafe = false
					}
				}
				return
			}
			failures := partial.FailedRecords()
			transformFailureCount = len(failures)
			for _, failure := range failures {
				if !r.handleFailedRecord(ctx, failure.Record, failure.Err) {
					checkpointBoundarySafe = false
				}
			}
		}
		transformed = out
		batchTransformZeroOutput = len(transformed) == 0
	} else {
		var transformsSafe bool
		transformed, filteredCount, transformFailureCount, transformsSafe = r.applyRecordTransforms(ctx, batch)
		checkpointBoundarySafe = checkpointBoundarySafe && transformsSafe
	}

	// A metadata-PK sink may only see records whose declared primary key is
	// complete. Validate after transforms so a transform cannot accidentally
	// remove or contradict a key component. Failed records are durably routed
	// to DLQ before any checkpoint can cover their source position.
	if MetadataIdentityRequired(r.spec) && len(transformed) > 0 {
		valid := make([]core.Record, 0, len(transformed))
		for _, rec := range transformed {
			identity := core.RecordIdentity(rec)
			if identity.Complete {
				valid = append(valid, rec)
				continue
			}
			identityFailureCount++
			if !r.handleFailedRecordAt(ctx, rec, incompleteRecordIdentityError(identity), "identity") {
				checkpointBoundarySafe = false
			}
		}
		transformed = valid
	}

	if len(transformed) == 0 {
		// Once every identity-invalid record is durably present in the DLQ, its
		// source position may advance. If DLQ persistence failed,
		// checkpointBoundarySafe is false and the unsafe range replays. Keep the
		// older zero-survivor transform behavior unchanged: transform failures
		// may have state/output semantics that this identity gate cannot prove.
		if (sourceFailureCount > 0 || identityFailureCount > 0) && transformFailureCount == 0 && checkpointBoundarySafe && !batchTransformZeroOutput {
			checkpointCtx, checkpointCancel := r.durableCommitContext(runCtx)
			defer checkpointCancel()
			r.retainCheckpointBoundary(ctx, processed, nil)
			r.flushPendingCheckpoint(checkpointCtx, true)
			return
		}
		if (sourceFailureCount > 0 || identityFailureCount > 0) && transformFailureCount == 0 && !checkpointBoundarySafe && !batchTransformZeroOutput {
			r.retainCheckpointBoundary(ctx, processed, nil)
		}
		if !hasBatch && filteredCount == len(processed) && transformFailureCount == 0 {
			checkpointCtx, checkpointCancel := r.durableCommitContext(runCtx)
			defer checkpointCancel()
			r.retainCheckpointBoundary(ctx, processed, nil)
			r.flushPendingCheckpoint(checkpointCtx, true)
			return
		}
		reason := fmt.Sprintf("filtered=%d failed=%d source_failed=%d identity_failed=%d", filteredCount, transformFailureCount, sourceFailureCount, identityFailureCount)
		if batchTransformZeroOutput {
			reason = "batch transform produced no records"
		}
		r.logWarn(fmt.Sprintf("zero-survivor batch not checkpointed (%s); records may replay on restart", reason))
		if r.alertManager != nil {
			r.alertManager.Send(ctx, alert.Event{
				Level:   alert.LevelWarning,
				Title:   "Zero-survivor batch not checkpointed",
				Message: fmt.Sprintf("Pipeline %s produced no sink records for a batch (%s); checkpoint was not advanced to avoid data loss.", r.spec.Name, reason),
				JobName: r.spec.Name,
			})
		}
		return
	}

	if err := r.checkOutputBudget(transformed); err != nil {
		r.failResourceBudget(err)
		return
	}

	// Fire OnPreBatch hook before writing to sink.
	fireHook(ctx, r.hooks, core.HookOnPreBatch, core.HookContext{
		PipelineName: r.spec.Name,
		RecordCount:  len(transformed),
		Config:       r.spec.Hooks.getConfig(core.HookOnPreBatch),
	})

	attempt := 0
	err := retry.Do(ctx, r.retryConfig, core.IsRetryableError, func() error {
		attempt++
		if attempt > 1 {
			r.emitDiagnostic(ctx, "retry", "failure", "sink_write_failed", int64(len(transformed)), attempt, "", "")
		}
		writeErr := r.writeSink(ctx, transformed)
		if writeErr == nil {
			r.captureSinkReceipt(runCtx, transformed)
		}
		return writeErr
	})

	if err != nil {
		if r.circuitBreaker != nil {
			r.circuitBreaker.RecordFailure(ctx, err)
		}
		r.mu.Lock()
		r.stats.LastError = err.Error()
		r.mu.Unlock()

		r.logError(fmt.Sprintf("Write error (batch=%d): %v", len(transformed), err))

		// Prefer sink-provided partial batch details when available. For
		// example, Elasticsearch bulk responses identify failed item indexes,
		// so successful records do not need to be written again during
		// isolation.
		goodCount, failures, usedPartialBatch := r.partialBatchFailures(err, transformed)
		if !usedPartialBatch {
			// Single-row error isolation: retry each record individually so
			// only the genuinely failing records go to DLQ. Good records
			// in the same batch are still written successfully.
			//
			// BUG-5: derive a fresh deadline from runCtx rather than reusing
			// commitCtx — the batch write above may have exhausted commitCtx,
			// and retrying 500 records against an expired context would send
			// the entire batch to the DLQ on a single transient timeout.
			// runCtx still bounds isolation: a shutdown/cancelled pipeline
			// fails fast exactly as before.
			isoCtx, isoCancel := context.WithTimeout(runCtx, batchCommitTimeout)
			goodCount, failures = r.writeRecordsIndividually(isoCtx, transformed, runCtx)
			isoCancel()
		}
		if goodCount > 0 {
			r.addRecordsWritten(int64(goodCount))
			if usedPartialBatch {
				r.logInfo(fmt.Sprintf("Partial batch error accepted %d/%d records", goodCount, len(transformed)))
			} else {
				r.logInfo(fmt.Sprintf("Single-row isolation recovered %d/%d records", goodCount, len(transformed)))
			}
		}
		committed := successfulRecords(transformed, failures)
		r.observeDelivery(committed, true)
		if usedPartialBatch && len(committed) > 0 {
			// The partial-error contract, not a failed batch's cached token,
			// proves exactly which records were acknowledged.
			r.captureSinkReceipt(runCtx, committed)
		}

		for _, f := range failures {
			if !r.handleFailedRecordAt(ctx, transformed[f.idx], f.err, "sink") {
				checkpointBoundarySafe = false
			}
		}
		dlqCount := len(failures)

		r.alertManager.Send(ctx, alert.Event{
			Level:   alert.LevelError,
			Title:   "Pipeline write error",
			Message: fmt.Sprintf("Batch write failed (%d records, %d recovered individually, %d to DLQ): %v", len(transformed), goodCount, dlqCount, err),
			JobName: r.spec.Name,
		})

		// Retry queued DLQ entries before deciding the boundary. If the DLQ has
		// recovered, this clears the checkpoint block and lets this batch's
		// boundary persist in the same pass.
		drained, persisted := r.flushPendingDLQ()
		if !checkpointBoundarySafe && drained && persisted > 0 {
			// Every queued failure (including this batch's) was persisted by the
			// flush, so the boundary is durable after all.
			checkpointBoundarySafe = true
		}

		// Once every failed record of this batch is durably in the DLQ, its
		// source position may advance. This is the same invariant the
		// source/transform/identity paths already use: the record reached a
		// durable destination (the DLQ) that replay can read, so re-reading it
		// from the source on every restart is not required for correctness.
		//
		// Previously this path returned without checkpointing, which made a
		// single poison record hold the checkpoint at the last fully-successful
		// batch forever: each restart/rebalance re-delivered the whole range,
		// re-wrote the good rows to the sink and re-inserted the same failures
		// into the DLQ (an unbounded replay window plus duplicate DLQ rows).
		// If any DLQ write failed, checkpointBoundarySafe is false and the range
		// replays exactly as before.
		if !checkpointBoundarySafe {
			r.retainCheckpointBoundary(ctx, processed, committed)
			r.handleCheckpointBoundaryError(ctx, "DLQ persistence failed; checkpoint not advanced so the source range will replay")
			return
		}
		checkpointCtx, checkpointCancel := r.durableCommitContext(runCtx)
		defer checkpointCancel()
		r.recordCheckpointBoundary(checkpointCtx, processed, committed)
		return
	}

	r.observeDelivery(transformed, true)
	written := r.addRecordsWritten(int64(len(transformed)))
	read := r.recordsRead()
	if r.circuitBreaker != nil {
		r.circuitBreaker.RecordSuccess()
	}
	r.logDebug(fmt.Sprintf("Flushed: %d records (total w=%d r=%d)", len(transformed), written, read))

	// Fire OnPostBatch hook after successful sink write.
	fireHook(ctx, r.hooks, core.HookOnPostBatch, core.HookContext{
		PipelineName: r.spec.Name,
		RecordCount:  len(transformed),
		Config:       r.spec.Hooks.getConfig(core.HookOnPostBatch),
	})

	// Retry queued DLQ entries. A recovered DLQ can make this batch's boundary
	// durable even though a per-record write failed earlier, and it also clears a
	// DLQ-caused checkpoint block without requiring a restart.
	drained, persisted := r.flushPendingDLQ()
	if !checkpointBoundarySafe && drained && persisted > 0 {
		checkpointBoundarySafe = true
	}
	if !checkpointBoundarySafe {
		r.retainCheckpointBoundary(ctx, processed, transformed)
		r.handleCheckpointBoundaryError(ctx, "DLQ persistence failed; checkpoint not advanced so the source range will replay")
		return
	}

	// Retain every successful source record since the last durable save. A
	// snapshot batch may span tables; keeping only the newest batch would omit
	// an earlier table's cursor when checkpoint throttling is enabled.
	checkpointCtx, checkpointCancel := r.durableCommitContext(runCtx)
	defer checkpointCancel()
	r.recordCheckpointBoundary(checkpointCtx, processed, transformed)
}

// recordCheckpointBoundary accumulates a source boundary that is safe to
// checkpoint (its records either reached the sink or are durably in the DLQ)
// and persists it when the throttle allows.
func (r *Runner) recordCheckpointBoundary(ctx context.Context, processed, committed []core.Record) {
	if r.retainCheckpointBoundary(ctx, processed, committed) {
		r.flushPendingCheckpoint(ctx, true)
	}
}

// Retain even a DLQ-blocked range: once its failures are durable, the original
// source cursors and acknowledged writes must be part of the same checkpoint.
func (r *Runner) retainCheckpointBoundary(ctx context.Context, processed, committed []core.Record) bool {
	batch := diagnostics.BatchFrom(ctx)
	r.mu.Lock()
	r.uncheckpointedBatches++
	r.pendingDiagnosticBatch = batch
	r.pendingCheckpointProcessed = append(r.pendingCheckpointProcessed, processed...)
	r.pendingCheckpointCommitted = append(r.pendingCheckpointCommitted, committed...)
	shouldSave := time.Since(r.lastCheckpointSave) >= r.checkpointInterval || r.uncheckpointedBatches >= 10
	r.mu.Unlock()
	return shouldSave
}

func (r *Runner) flushPendingCheckpoint(ctx context.Context, force bool) bool {
	r.mu.RLock()
	if len(r.pendingCheckpointProcessed) == 0 {
		r.mu.RUnlock()
		return true
	}
	if !force && time.Since(r.lastCheckpointSave) < r.checkpointInterval && r.uncheckpointedBatches < 10 {
		r.mu.RUnlock()
		return true
	}
	processed := append([]core.Record(nil), r.pendingCheckpointProcessed...)
	committed := append([]core.Record(nil), r.pendingCheckpointCommitted...)
	diagnosticBatch := r.pendingDiagnosticBatch
	r.mu.RUnlock()
	ctx = diagnostics.WithBatch(ctx, diagnosticBatch)
	// A periodic tick can race with pause cancellation after the sink ACK.
	// Keep the retained checkpoint durable with the same bounded commit policy
	// as writes, preserving caller fencing values and explicit deadlines.
	ctx, cancel := r.durableCommitContext(ctx)
	defer cancel()

	if !r.saveCommittedCheckpoint(ctx, processed, committed) {
		return false
	}
	r.mu.Lock()
	r.pendingCheckpointProcessed = nil
	r.pendingCheckpointCommitted = nil
	r.pendingSinkReceipts = nil
	r.pendingSinkReceiptError = nil
	r.mu.Unlock()
	return true
}

func (r *Runner) hasBatchTransform() bool {
	for _, t := range r.transforms {
		if _, ok := t.(core.BatchTransform); ok {
			return true
		}
	}
	return false
}

func (r *Runner) canParallelizeRecordTransforms() bool {
	if r.transformWorkers <= 1 || len(r.transforms) == 0 {
		return false
	}
	for _, t := range r.transforms {
		if _, ok := t.(core.BatchTransform); ok {
			return false
		}
		if _, ok := t.(core.Flusher); ok {
			return false
		}
		if _, ok := t.(core.StateSnapshotter); ok {
			return false
		}
		if _, ok := t.(core.StateMetricsProvider); ok {
			return false
		}
	}
	return true
}

func (r *Runner) applyRecordTransforms(ctx context.Context, batch []core.Record) ([]core.Record, int, int, bool) {
	if r.canParallelizeRecordTransforms() && len(batch) > 1 {
		return r.applyRecordTransformsParallel(ctx, batch)
	}
	return r.applyRecordTransformsSerial(ctx, batch)
}

func (r *Runner) applyRecordTransformsSerial(ctx context.Context, batch []core.Record) ([]core.Record, int, int, bool) {
	transformed := make([]core.Record, 0, len(batch))
	filteredCount := 0
	transformFailureCount := 0
	checkpointBoundarySafe := true
	for _, rec := range batch {
		tRec, err := r.transforms.Apply(ctx, rec)
		if err != nil {
			if errors.Is(err, core.ErrRecordFiltered) {
				filteredCount++
				continue
			}
			transformFailureCount++
			if !r.handleFailedRecord(ctx, rec, err) {
				checkpointBoundarySafe = false
			}
			continue
		}
		transformed = append(transformed, tRec)
	}
	return transformed, filteredCount, transformFailureCount, checkpointBoundarySafe
}

type recordTransformResult struct {
	index    int
	record   core.Record
	err      error
	filtered bool
}

func (r *Runner) applyRecordTransformsParallel(ctx context.Context, batch []core.Record) ([]core.Record, int, int, bool) {
	workers := r.transformWorkers
	if workers > len(batch) {
		workers = len(batch)
	}
	jobs := make(chan int)
	results := make(chan recordTransformResult, len(batch))
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				rec := batch[idx]
				tRec, err := r.transforms.Apply(ctx, rec)
				result := recordTransformResult{index: idx, record: tRec, err: err}
				if errors.Is(err, core.ErrRecordFiltered) {
					result.filtered = true
				}
				results <- result
			}
		}()
	}
	for i := range batch {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	close(results)

	ordered := make([]recordTransformResult, len(batch))
	for result := range results {
		ordered[result.index] = result
	}
	transformed := make([]core.Record, 0, len(batch))
	filteredCount := 0
	transformFailureCount := 0
	checkpointBoundarySafe := true
	for i, result := range ordered {
		if result.filtered {
			filteredCount++
			continue
		}
		if result.err != nil {
			transformFailureCount++
			if !r.handleFailedRecord(ctx, batch[i], result.err) {
				checkpointBoundarySafe = false
			}
			continue
		}
		transformed = append(transformed, result.record)
	}
	return transformed, filteredCount, transformFailureCount, checkpointBoundarySafe
}

// writeRecordsIndividually attempts to write each record one at a time after
// a batch write failure. This isolates the failing records and allows the
// good records in the batch to succeed. Returns (successCount, []failedIndexErr).
func (r *Runner) writeRecordsIndividually(ctx context.Context, records []core.Record, receiptCaller context.Context) (int, []failedIndexErr) {
	good := 0
	var failures []failedIndexErr
	for i, rec := range records {
		attempt := 0
		singleErr := retry.Do(ctx, r.retryConfig, core.IsRetryableError, func() error {
			attempt++
			if attempt > 1 {
				r.emitDiagnostic(ctx, "retry", "failure", "sink_write_failed", 1, attempt, "", "")
			}
			writeErr := r.writeSink(ctx, []core.Record{rec})
			if writeErr == nil {
				r.captureSinkReceipt(receiptCaller, []core.Record{rec})
			}
			return writeErr
		})
		if singleErr == nil {
			good++
		} else {
			failures = append(failures, failedIndexErr{idx: i, err: singleErr})
		}
	}
	return good, failures
}

func (r *Runner) writeSink(ctx context.Context, records []core.Record) (err error) {
	defer func() {
		if err != nil {
			r.emitDiagnostic(ctx, "sink_write", "failure", "sink_write_failed", int64(len(records)), 0, "", "")
		}
	}()
	if r.sinkWriteLimiter == nil {
		return r.sink.Write(ctx, records)
	}
	select {
	case r.sinkWriteLimiter <- struct{}{}:
		defer func() { <-r.sinkWriteLimiter }()
		return r.sink.Write(ctx, records)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *Runner) captureSinkReceipt(caller context.Context, records []core.Record) {
	r.emitDiagnostic(caller, "sink_ack", "success", "", int64(len(records)), 0, "", "")
	ctx, cancelContext := r.durableCommitContext(caller)
	defer cancelContext()
	receipt, err := checkpoint.CaptureSinkWriteReceipt(ctx, r.sink, records)
	r.mu.Lock()
	if err == nil {
		r.pendingSinkReceipts = append(r.pendingSinkReceipts, receipt)
		r.mu.Unlock()
		return
	}
	if r.pendingSinkReceiptError == nil {
		r.pendingSinkReceiptError = err
	}
	reason := "sink commit metadata collection failed: " + err.Error()
	r.checkpointBlocked = true
	if r.checkpointBlockReason == "" {
		r.checkpointBlockReason = reason
	}
	r.stats.LastError = reason
	r.stats.LastErrorCode = "sink_commit_metadata_failed"
	r.stats.LastErrorRemediation = "Restore the sink acknowledgement contract, then restart from the existing durable checkpoint. Do not bypass receipt validation or advance the checkpoint."
	cancel := r.cancel
	r.mu.Unlock()
	r.setStatus(StatusFailed)
	if cancel != nil {
		cancel()
	}
	r.handleCheckpointBoundaryError(ctx, reason)
}

func successfulRecords(records []core.Record, failures []failedIndexErr) []core.Record {
	failed := make(map[int]bool, len(failures))
	for _, failure := range failures {
		failed[failure.idx] = true
	}
	committed := make([]core.Record, 0, len(records)-len(failures))
	for i, rec := range records {
		if !failed[i] {
			committed = append(committed, rec)
		}
	}
	return committed
}

func (r *Runner) partialBatchFailures(err error, records []core.Record) (int, []failedIndexErr, bool) {
	var partial core.PartialBatchError
	if !errors.As(err, &partial) {
		return 0, nil, false
	}
	indices := partial.FailedRecordIndices()
	if len(indices) == 0 {
		return 0, nil, false
	}

	seen := make(map[int]bool, len(indices))
	failures := make([]failedIndexErr, 0, len(indices))
	for _, idx := range indices {
		if idx < 0 || idx >= len(records) {
			return 0, nil, false
		}
		if seen[idx] {
			continue
		}
		seen[idx] = true
		recordErr := partial.ErrorForRecord(idx)
		if recordErr == nil {
			recordErr = err
		}
		failures = append(failures, failedIndexErr{idx: idx, err: recordErr})
	}
	return len(records) - len(failures), failures, true
}

// failedIndexErr pairs a record index with its per-record write error,
// enabling accurate DLQ error attribution after single-row isolation.
type failedIndexErr struct {
	idx int
	err error
}

func (r *Runner) handleFailedRecord(ctx context.Context, rec core.Record, err error) bool {
	return r.handleFailedRecordAt(ctx, rec, err, "transform")
}

func (r *Runner) handleFailedRecordAt(ctx context.Context, rec core.Record, err error, endpoint string) bool {
	r.addRecordsFailed(1)

	// Fire OnError hook.
	fireHook(ctx, r.hooks, core.HookOnError, core.HookContext{
		PipelineName: r.spec.Name,
		Metadata:     rec.Metadata,
		ErrorMessage: err.Error(),
		Config:       r.spec.Hooks.getConfig(core.HookOnError),
	})

	if r.dlqWriter != nil {
		entry := DLQEntry{
			JobName:         r.spec.Name,
			Record:          rec,
			Error:           err.Error(),
			ErrorClass:      string(core.ClassifyError(err)),
			IdentityContext: dlqIdentityContext(r.spec, rec, err),
			Attempt:         1,
			RecoveryContext: r.recoveryCaptureContext(endpoint),
		}
		// A DLQ backend that already failed for this batch is known-bad: queue
		// the entry instead of paying another per-record timeout. This keeps a
		// mass failure (e.g. a topic of malformed records while the metadata DB
		// is down) from turning into N sequential 10s stalls inside one batch.
		// The queue is retried once per batch/tick by flushPendingDLQ.
		if r.hasPendingDLQ() {
			r.enqueuePendingDLQ(entry)
			return false
		}
		dlqCtx, dlqCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer dlqCancel()
		r.mu.RLock()
		dlqCtx = diagnostics.WithBinding(diagnostics.CopyBatch(ctx, dlqCtx), r.diagnosticBinding)
		r.mu.RUnlock()
		if dlqErr := r.dlqWriter.WriteDLQ(dlqCtx, entry); dlqErr != nil {
			r.diagnosticDLQ(ctx, rec, "failure")
			// DLQ write failed — this is a data-loss risk unless the record is
			// eventually persisted. Queue it for retry and block the checkpoint
			// so the source range replays if the queue can never be drained.
			//
			// Deliberately does NOT trip the sink circuit breaker: the DLQ is a
			// different dependency, and pausing a healthy sink because the
			// metadata store is down would turn a control-plane outage into a
			// data-plane outage. The blocked checkpoint plus the alert below is
			// the stop-the-line signal.
			r.enqueuePendingDLQ(entry)
			r.logError(fmt.Sprintf("DLQ write FAILED for record (table=%s): %v | original error: %v",
				rec.Metadata.Table, dlqErr, err))
			r.alertManager.Send(ctx, alert.Event{
				Level:   alert.LevelError,
				Title:   "DLQ write failure — record queued for retry",
				Message: fmt.Sprintf("Pipeline %s: DLQ write failed: %v. Original record error: %v. The checkpoint is blocked until the queued records are persisted, so the source range replays on restart if the DLQ stays unavailable.", r.spec.Name, dlqErr, err),
				JobName: r.spec.Name,
			})
			r.blockCheckpointForDLQ("DLQ persistence failed: " + dlqErr.Error())
			return false
		}
		r.diagnosticDLQ(ctx, rec, "success")
		r.addRecordsDLQ(1)
		return true
	} else {
		// No DLQ writer configured — the record can neither reach the sink nor
		// the DLQ. Surface it loudly (never silent) per the zero-loss rule
		// (§6.1). The server always wires a DLQ writer; this path is for
		// direct/SDK usage where the caller opted out of a DLQ.
		r.logError(fmt.Sprintf("record failed with no DLQ configured (table=%s): %v", rec.Metadata.Table, err))
		r.alertManager.Send(ctx, alert.Event{
			Level:   alert.LevelError,
			Title:   "Record dropped — no DLQ configured",
			Message: fmt.Sprintf("Pipeline %s: record failed (table=%s) with no DLQ writer; record could not be stored. Error: %v", r.spec.Name, rec.Metadata.Table, err),
			JobName: r.spec.Name,
		})
		r.blockCheckpoint("record failure occurred without a configured DLQ writer")
		return false
	}
}

func (r *Runner) recoveryCaptureContext(endpoint string) core.RecoveryCaptureContext {
	context := core.RecoveryCaptureContext{Endpoint: endpoint}
	var connection, ref string
	switch endpoint {
	case "source":
		connection, ref = r.spec.Source.Connection, r.spec.Source.ConnectionRef
		context.ConnectionKnown = true
	case "sink", "identity":
		connection, ref = r.spec.Sink.Connection, r.spec.Sink.ConnectionRef
		context.ConnectionKnown = true
	case "transform":
		if len(r.spec.Transforms) == 1 {
			connection, ref = r.spec.Transforms[0].Connection, r.spec.Transforms[0].ConnectionRef
			context.ConnectionKnown = true
		}
	}
	context.ConnectionName = strings.TrimSpace(connection)
	if context.ConnectionName == "" {
		context.ConnectionName = strings.TrimSpace(ref)
	}
	return context
}

func (r *Runner) blockCheckpoint(reason string) {
	r.mu.Lock()
	r.checkpointBlocked = true
	if r.checkpointBlockReason == "" {
		r.checkpointBlockReason = reason
	}
	r.mu.Unlock()
}

// blockCheckpointForDLQ records a DLQ-persistence block that flushPendingDLQ is
// allowed to clear once every queued entry is durable. It never overwrites the
// reason of an earlier, unrelated block (checkpoint save failure, external
// acknowledgement failure), so recovery of the DLQ cannot mask those.
func (r *Runner) blockCheckpointForDLQ(reason string) {
	r.mu.Lock()
	r.dlqBlockReason = reason
	r.checkpointBlocked = true
	if r.checkpointBlockReason == "" {
		r.checkpointBlockReason = reason
	}
	r.mu.Unlock()
}

func (r *Runner) hasPendingDLQ() bool {
	r.mu.RLock()
	pending := len(r.pendingDLQ) > 0
	r.mu.RUnlock()
	return pending
}

// enqueuePendingDLQ queues a failed DLQ write for retry. Overflow is logged and
// alerted once; the run fails and the checkpoint remains blocked until restart
// reopens the unchanged durable source range, including records not in the queue.
func (r *Runner) enqueuePendingDLQ(entry DLQEntry) {
	r.mu.Lock()
	if len(r.pendingDLQ) >= maxPendingDLQ {
		r.pendingDLQDropped++
		overflowed := !r.pendingDLQOverflowed
		r.pendingDLQOverflowed = true
		r.checkpointBlocked = true
		if r.checkpointBlockReason == "" || r.checkpointBlockReason == r.dlqBlockReason {
			r.checkpointBlockReason = "DLQ retry queue overflow: source replay required"
		}
		cancel := r.cancel
		r.mu.Unlock()
		if overflowed {
			r.mu.Lock()
			r.stats.LastError = "DLQ retry queue overflow: source replay required"
			r.stats.LastErrorCode = "dlq_replay_required"
			r.stats.LastErrorRemediation = "Restore DLQ storage, then restart from the existing durable checkpoint to replay the missing source range. Do not reset or advance the checkpoint."
			r.mu.Unlock()
			r.setStatus(StatusFailed)
			if cancel != nil {
				cancel()
			}
			r.logError(fmt.Sprintf("DLQ retry queue is full (%d entries); further failed records are only recoverable by source replay", maxPendingDLQ))
			r.alertManager.Send(context.Background(), alert.Event{
				Level:   alert.LevelError,
				Title:   "DLQ retry queue overflow",
				Message: fmt.Sprintf("Pipeline %s: more than %d failed records could not be persisted to the DLQ. The checkpoint remains blocked, so the source range replays on restart; no record was silently acknowledged.", r.spec.Name, maxPendingDLQ),
				JobName: r.spec.Name,
			})
		}
		return
	}
	r.pendingDLQ = append(r.pendingDLQ, entry)
	budgeted := r.resourcePool != nil
	cancel := r.cancel
	if budgeted {
		r.stats.LastErrorCode = "dlq_persistence_failed"
		r.stats.LastErrorRemediation = "Restore DLQ storage, then restart from the durable checkpoint. Budgeted runs stop when delivery cannot reach sink or durable DLQ."
		r.status = StatusFailed
	}
	r.mu.Unlock()
	if budgeted && cancel != nil {
		cancel()
	}
}

// flushPendingDLQ retries queued DLQ entries. It returns whether the queue is
// completely durable afterwards and how many entries this pass persisted. An
// empty queue with an overflow gap is not durable. A fully persisted queue with
// no gap is the only condition under which a DLQ-caused checkpoint block is
// cleared; persisted>0 proves the failures were actually written (an empty queue
// with persisted==0 means the no-DLQ-writer path blocked the checkpoint, which
// must stay blocked). The pass is bounded by dlqFlushTimeout so an unavailable
// DLQ backend cannot stall every batch indefinitely.
func (r *Runner) flushPendingDLQ() (drained bool, persisted int) {
	if r.dlqWriter == nil {
		return true, 0
	}
	r.mu.Lock()
	pending := r.pendingDLQ
	r.pendingDLQ = nil
	r.mu.Unlock()
	if len(pending) == 0 {
		r.mu.RLock()
		drained := !r.pendingDLQOverflowed
		r.mu.RUnlock()
		return drained, 0
	}

	ctx, cancel := context.WithTimeout(context.Background(), dlqFlushTimeout)
	defer cancel()
	r.mu.RLock()
	ctx = diagnostics.WithBinding(ctx, r.diagnosticBinding)
	r.mu.RUnlock()
	remaining := make([]DLQEntry, 0, len(pending))
	succeeded := 0
	for i, entry := range pending {
		if ctx.Err() != nil {
			remaining = append(remaining, pending[i:]...)
			break
		}
		if err := r.dlqWriter.WriteDLQ(ctx, entry); err != nil {
			remaining = append(remaining, entry)
			continue
		}
		r.diagnosticDLQ(ctx, entry.Record, "success")
		succeeded++
		r.addRecordsDLQ(1)
	}

	r.mu.Lock()
	// Entries queued while this pass was running must be preserved.
	r.pendingDLQ = append(remaining, r.pendingDLQ...)
	drained = len(r.pendingDLQ) == 0 && !r.pendingDLQOverflowed
	recovered := false
	if drained && r.checkpointBlocked && r.dlqBlockReason != "" && r.checkpointBlockReason == r.dlqBlockReason {
		r.checkpointBlocked = false
		r.checkpointBlockReason = ""
		r.dlqBlockReason = ""
		recovered = true
	}
	dropped := r.pendingDLQDropped - r.pendingDLQReported
	r.pendingDLQReported = r.pendingDLQDropped
	r.mu.Unlock()

	if succeeded > 0 {
		r.logInfo(fmt.Sprintf("DLQ retry recovered %d queued record(s)", succeeded))
	}
	if recovered {
		r.logInfo("DLQ persistence recovered; checkpoint block cleared")
		r.alertManager.Send(context.Background(), alert.Event{
			Level:   alert.LevelInfo,
			Title:   "DLQ persistence recovered",
			Message: fmt.Sprintf("Pipeline %s: all queued dead-letter records are durable again; checkpointing resumed.", r.spec.Name),
			JobName: r.spec.Name,
		})
	}
	if dropped > 0 {
		r.logWarn(fmt.Sprintf("DLQ retry queue dropped %d record(s) at capacity; they remain recoverable by source replay", dropped))
	}
	return drained, succeeded
}

func (r *Runner) saveCommittedCheckpoint(ctx context.Context, processed, committed []core.Record) bool {
	if r.reader == nil || r.checkpointStore == nil || len(processed) == 0 {
		return false
	}
	r.mu.RLock()
	blocked := r.checkpointBlocked
	blockReason := r.checkpointBlockReason
	receipts := append([]checkpoint.SinkWriteReceipt(nil), r.pendingSinkReceipts...)
	receiptErr := r.pendingSinkReceiptError
	r.mu.RUnlock()
	if blocked {
		r.handleCheckpointBoundaryError(ctx, "checkpoint blocked until restart: "+blockReason)
		return false
	}
	var cp core.Checkpoint
	var err error
	if batchCheckpointer, ok := r.reader.(core.BatchRecordCheckpointer); ok {
		cp, err = batchCheckpointer.CheckpointForRecords(ctx, processed)
	} else if checkpointer, ok := r.reader.(core.RecordCheckpointer); ok {
		cp, err = checkpointer.CheckpointForRecord(ctx, processed[len(processed)-1])
	} else {
		return false
	}
	if err != nil {
		errMsg := fmt.Sprintf("source checkpoint generation failed: %v", err)
		r.blockCheckpoint(errMsg)
		r.setStatus(StatusFailed)
		if r.cancel != nil {
			r.cancel()
		}
		r.handleCheckpointBoundaryError(ctx, errMsg)
		return false
	}
	cp.JobName = r.spec.Name
	cp.ID = fmt.Sprintf("%s-%d", r.spec.Name, time.Now().UnixNano())
	stateVersions, err := r.transforms.StateSnapshotVersions(ctx)
	if err != nil {
		r.handleCheckpointBoundaryError(ctx, fmt.Sprintf("state snapshot version collection failed: %v", err))
		return false
	}
	var sinkCommit map[string]any
	if len(committed) > 0 {
		if receiptErr != nil {
			r.handleCheckpointBoundaryError(ctx, "sink commit receipt collection failed: "+receiptErr.Error())
			return false
		}
		sinkCommit, err = checkpoint.BuildSinkCommitMetadataFromReceipts(r.sink, committed, receipts, "")
		if err != nil {
			r.handleCheckpointBoundaryError(ctx, fmt.Sprintf("sink commit metadata collection failed: %v", err))
			return false
		}
	}
	if len(stateVersions) > 0 || len(sinkCommit) > 0 {
		if wrapped, wrapErr := checkpoint.BuildEnvelope(cp.Position, stateVersions, sinkCommit); wrapErr != nil {
			r.handleCheckpointBoundaryError(ctx, fmt.Sprintf("checkpoint envelope build failed: %v", wrapErr))
			return false
		} else {
			cp.Position = wrapped
		}
	}

	if saveErr := r.checkpointStore.Save(ctx, cp); saveErr != nil {
		r.emitDiagnostic(ctx, "checkpoint", "failure", "checkpoint_save_failed", int64(len(processed)), 0, diagnostics.Digest(cp.Position), "")
		errMsg := fmt.Sprintf("checkpoint save failed: %v", saveErr)
		if errors.Is(saveErr, core.ErrCheckpointFenced) && r.metricsHooks != nil {
			r.metricsHooks.RecordCheckpointFenced()
		}
		r.blockCheckpoint(errMsg)
		r.mu.Lock()
		r.stats.LastError = errMsg
		r.stats.LastErrorCode = "checkpoint_save_failed"
		r.stats.LastErrorRemediation = "Restore checkpoint storage, then restart from the existing durable checkpoint. Already-written records may replay; do not reset or advance the checkpoint."
		if errors.Is(saveErr, core.ErrCheckpointFenced) {
			r.stats.LastErrorCode = "checkpoint_generation_fenced"
			r.stats.LastErrorRemediation = "Do not retry this stale checkpoint. Inspect the newer lifecycle generation and restart only from its durable checkpoint."
		}
		cancel := r.cancel
		r.mu.Unlock()
		r.setStatus(StatusFailed)
		if cancel != nil {
			cancel()
		}

		// Checkpoint save failure means already-written data's position
		// is lost. This is a critical condition: trip the circuit breaker
		// so the pipeline pauses before writing more data that cannot be
		// checkpointed, and fire a critical alert.
		if r.circuitBreaker != nil {
			r.circuitBreaker.RecordFailure(ctx, fmt.Errorf("%s: %w", errMsg, saveErr))
		}
		r.alertManager.Send(ctx, alert.Event{
			Level:   alert.LevelError,
			Title:   "Checkpoint save failure — pipeline at risk",
			Message: fmt.Sprintf("[%s] %s. Pipeline may replay data on restart.", r.spec.Name, errMsg),
			JobName: r.spec.Name,
		})
		r.logError(errMsg + " — circuit breaker tripped, pipeline will pause")
		return false
	}

	r.emitDiagnostic(ctx, "checkpoint", "success", "", int64(len(processed)), 0, diagnostics.Digest(cp.Position), "")
	if err := acknowledgeExternalCheckpoint(ctx, r.reader, cp); err != nil {
		r.emitDiagnostic(ctx, "checkpoint", "failure", "checkpoint_ack_failed", int64(len(processed)), 0, diagnostics.Digest(cp.Position), "")
		errMsg := fmt.Sprintf("external checkpoint acknowledgement failed: %v", err)
		r.blockCheckpoint(errMsg)
		r.setStatus(StatusFailed)
		if r.cancel != nil {
			r.cancel()
		}
		r.handleCheckpointBoundaryError(ctx, errMsg)
		return false
	}

	r.mu.Lock()
	r.stats.LastCheckpoint = time.Now()
	r.lastCheckpointSave = time.Now()
	r.uncheckpointedBatches = 0
	r.mu.Unlock()

	// Fire OnCheckpoint hook.
	fireHook(ctx, r.hooks, core.HookOnCheckpoint, core.HookContext{
		PipelineName:  r.spec.Name,
		CheckpointPos: cp.Position,
		Config:        r.spec.Hooks.getConfig(core.HookOnCheckpoint),
	})
	return true
}

// acknowledgeExternalCheckpoint runs after CheckpointStore.Save. The source
// receives its raw position rather than the state/sink envelope because the
// external protocol cannot acknowledge transform state metadata.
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

func (r *Runner) handleCheckpointBoundaryError(ctx context.Context, errMsg string) {
	r.mu.Lock()
	r.stats.LastError = errMsg
	r.mu.Unlock()
	if r.circuitBreaker != nil {
		r.circuitBreaker.RecordFailure(ctx, errors.New(errMsg))
	}
	if r.alertManager != nil {
		r.alertManager.Send(ctx, alert.Event{
			Level:   alert.LevelError,
			Title:   "Checkpoint boundary failure — pipeline at risk",
			Message: fmt.Sprintf("[%s] %s. Source checkpoint was not advanced because state could not be bound to it.", r.spec.Name, errMsg),
			JobName: r.spec.Name,
		})
	}
	r.logError(errMsg + " — checkpoint not saved")
}

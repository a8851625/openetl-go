package pipeline

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/alert"
	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/resourcebudget"
)

// ShardDispatcher abstracts master-side shard task dispatch so ParallelRunner
// can drive distributed execution without importing the master package (which
// would create an import cycle). The master's TaskDispatcher implements this.
//
// In distributed mode (A11-redo), ParallelRunner.Start creates one task per
// shard via DispatchShards and blocks on WaitShard per shard until the assigned
// worker reports a terminal state.
type ShardDispatcher interface {
	// DispatchShards creates task_assignments for each of `count` shards of the
	// named pipeline (carrying shard metadata). Idempotent per pipeline run.
	// requiredLabels, when non-empty, restricts which workers may claim the
	// shards: a worker's registered Labels must match every entry.
	DispatchShards(ctx context.Context, pipelineName string, count int, requiredLabels map[string]string) error
	// WaitShard blocks until shard `idx` of the named pipeline reaches a
	// terminal state, then returns it. For batch shards that is
	// StatusCompleted/StatusFailed; for continuous (CDC) shards it returns when
	// ctx is cancelled (StatusStopped) or the shard fails (StatusFailed).
	WaitShard(ctx context.Context, pipelineName string, idx int) (Status, error)
}

// ParallelRunner manages N concurrent pipeline instances.
//
// Each instance receives `shard_index` (0..N-1) and `shard_total` (N) in its
// source config. The source plugin decides how to use these values:
//
//	Kafka     → consumer group auto-balance (no code change needed)
//	File      → may split by file pattern, or ignore
//	HTTP      → may split by page range, or ignore
//	MySQL CDC → may split by table list, or ignore
//	Postgres  → may use slot-per-shard, or ignore
//	MySQL batch → WHERE id % shard_total = shard_index
//
// Sources that cannot parallelize simply ignore the extra config fields.
//
// Checkpoint isolation: each instance writes to `{pipeline}.shard-{N}`,
// so shards never clash and can resume independently.
//
// Distributed mode (A11-redo): when `distributed` is true and `dispatcher` is
// set, Start() does NOT run instances inline — it creates task_assignments and
// waits for worker processes to execute them. See NewDistributedPipeline.
type ParallelRunner struct {
	nextRunGeneration      int64
	runGeneration          int64
	maxUnavailableRatio    float64
	unavailableShards      []bool
	attemptedShards        []bool
	canceledShards         []bool
	thresholdExceeded      bool
	thresholdDrainTimedOut bool
	availabilityWG         *sync.WaitGroup
	availabilitySettling   bool
	resourcePool           *resourcebudget.Pool
	spec                   *Spec
	cpStore                core.CheckpointStore
	dlqWriter              DLQWriter
	alertMgr               *alert.Manager
	parallelism            int
	logicalShards          int
	maxActiveShards        int
	logBuf                 *LogBuffer

	// distributed, when true with a non-nil dispatcher, makes Start() delegate
	// shard execution to worker processes instead of running instances inline
	// (A11-redo). Set by NewDistributedPipeline; standalone leaves it false so
	// existing single-process behavior is unchanged.
	distributed bool
	dispatcher  ShardDispatcher

	mu             sync.RWMutex
	status         Status
	instances      []*Runner
	cancel         context.CancelFunc
	done           chan struct{}
	runActive      bool
	completion     *runCompletion
	startedAt      time.Time
	frozenDuration time.Duration
}

// NewParallelRunner creates N independent runners. If spec.Parallelism is nil or
// Count <= 1, a single-runner ParallelRunner is returned (works identically to
// a regular Runner, but exposes aggregated stats).
func NewParallelRunner(spec *Spec, cpStore core.CheckpointStore, dlqW DLQWriter, am *alert.Manager) (*ParallelRunner, error) {
	if err := ValidateShardAvailability(spec); err != nil {
		return nil, err
	}
	if err := ValidateResourceBudget(spec); err != nil {
		return nil, err
	}
	cfg := spec.Parallelism
	if cfg == nil {
		cfg = &ParallelismConfig{Count: 1}
	}
	cfg.ApplyDefaults()
	logicalShards := cfg.LogicalShardCount()
	maxActive := cfg.MaxActiveShardCount()

	pr := &ParallelRunner{
		spec:                spec,
		cpStore:             cpStore,
		dlqWriter:           dlqW,
		alertMgr:            am,
		parallelism:         logicalShards,
		logicalShards:       logicalShards,
		maxActiveShards:     maxActive,
		maxUnavailableRatio: cfg.MaxUnavailableShardRatio,
		logBuf:              NewLogBuffer(500),
		status:              StatusStopped,
		done:                make(chan struct{}),
		instances:           make([]*Runner, logicalShards),
	}

	for i := 0; i < logicalShards; i++ {
		runner, err := BuildShardRunner(spec, cpStore, dlqW, am, i, logicalShards)
		if err != nil {
			return nil, err
		}
		pr.instances[i] = runner
	}
	if sinkConcurrency := cfg.SinkConcurrencyLimit(); sinkConcurrency > 0 {
		limiter := make(chan struct{}, sinkConcurrency)
		for _, runner := range pr.instances {
			runner.setSinkWriteLimiter(limiter)
		}
	}

	return pr, nil
}

// cloneConfig returns a shallow copy of a config map.
// This prevents shards from sharing the same map reference, which could
// cause race conditions when sinks/transforms mutate their config.
func cloneConfig(original map[string]any) map[string]any {
	if original == nil {
		return nil
	}
	out := make(map[string]any, len(original))
	for k, v := range original {
		out[k] = v
	}
	return out
}

// InjectShardConfig returns a copy of config with shard_index / shard_total / shard_strategy injected.
// Exported so a distributed worker can build a single-shard source config identical to what
// ParallelRunner produces inline (A11-redo), keeping sharding consistent across the fleet.
func InjectShardConfig(original map[string]any, shardIdx, shardTotal int, strategy, shardKey string) map[string]any {
	out := make(map[string]any, len(original)+4)
	for k, v := range original {
		out[k] = v
	}
	out["shard_index"] = shardIdx
	out["shard_total"] = shardTotal
	out["shard_strategy"] = strategy
	if shardKey != "" {
		out["shard_key"] = shardKey
	}
	return out
}

func (pr *ParallelRunner) LogBuffer() *LogBuffer { return pr.logBuf }

func (pr *ParallelRunner) Instance(i int) *Runner {
	if i < 0 || i >= len(pr.instances) {
		return nil
	}
	return pr.instances[i]
}

func (pr *ParallelRunner) Shards() []ShardInfo {
	pr.mu.RLock()
	defer pr.mu.RUnlock()
	shards := make([]ShardInfo, len(pr.instances))
	for i, inst := range pr.instances {
		shards[i] = ShardInfo{Index: i, Status: inst.Status(), Stats: inst.Stats()}
		if len(pr.attemptedShards) > i {
			if !pr.attemptedShards[i] {
				shards[i].Status = StatusQueued
				shards[i].Stats = Stats{}
			}
			shards[i].Unavailable = pr.unavailableShards[i]
			if pr.canceledShards[i] && !pr.unavailableShards[i] {
				shards[i].Status = StatusStopped
			}
		}
	}
	return shards
}

// Start launches all N parallel instances.
func (pr *ParallelRunner) Start(ctx context.Context) error {
	pr.mu.Lock()
	if pr.status == StatusRunning {
		pr.mu.Unlock()
		return fmt.Errorf("pipeline %s: already running", pr.spec.Name)
	}
	if pr.runActive {
		pr.mu.Unlock()
		return fmt.Errorf("pipeline %s: %w", pr.spec.Name, ErrRunnerStopping)
	}
	for _, instance := range pr.instances {
		if !instance.IsQuiescent() {
			pr.mu.Unlock()
			return fmt.Errorf("pipeline %s: %w", pr.spec.Name, ErrRunnerStopping)
		}
	}
	if pr.spec.ResourceBudget != nil {
		pr.resourcePool = resourcebudget.New(*pr.spec.ResourceBudget)
		for _, instance := range pr.instances {
			instance.mu.Lock()
			instance.resourcePool = pr.resourcePool
			instance.sharedResourcePool = true
			instance.mu.Unlock()
		}
	}
	pr.status = StatusRunning
	if pr.nextRunGeneration > pr.runGeneration {
		pr.runGeneration = pr.nextRunGeneration
	} else {
		pr.runGeneration++
	}
	pr.unavailableShards = make([]bool, len(pr.instances))
	pr.attemptedShards = make([]bool, len(pr.instances))
	pr.canceledShards = make([]bool, len(pr.instances))
	pr.thresholdExceeded = false
	pr.thresholdDrainTimedOut = false
	pr.availabilityWG = &sync.WaitGroup{}
	pr.availabilitySettling = false
	pr.frozenDuration = 0
	pr.startedAt = time.Now()
	pr.done = make(chan struct{})
	pr.completion = &runCompletion{done: pr.done}
	pr.runActive = true
	done := pr.done
	// Assign pr.cancel while still holding pr.mu so a concurrent Stop() — which
	// reads pr.cancel under the same lock — cannot observe a zeroed cancel
	// (P5-4: previously this ran after Unlock, racing Start/Stop).
	ctx, pr.cancel = context.WithCancel(ctx)
	pr.mu.Unlock()

	// Distributed mode (A11-redo): don't run instances inline — create tasks
	// and wait for worker processes to execute them. The instances built in
	// NewParallelRunner stay unstarted (cheap; no connections opened).
	if pr.distributed && pr.dispatcher != nil {
		if err := pr.startDistributed(ctx, done); err != nil {
			pr.finishRun(done, StatusFailed)
			return err
		}
		return nil
	}
	go pr.monitorAvailability(ctx, done)

	if pr.maxActiveShards > 0 && pr.maxActiveShards < len(pr.instances) {
		pr.startInlineBounded(ctx, done)
		return nil
	}

	waits := make([]localShardWait, 0, len(pr.instances))
	for i, inst := range pr.instances {
		if !pr.reserveShard(done, i) {
			break
		}
		if err := inst.Start(ctx); err != nil {
			ignoreCanceled := ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded))
			waits = append(waits, localShardWait{i, inst, inst.Done(), ignoreCanceled})
			if !ignoreCanceled {
				pr.noteUnavailable(done, i)
			} else {
				pr.noteCanceledShard(done, i)
			}
			pr.watchShard(done, i, inst, ignoreCanceled)
			if pr.ShardAvailability().ThresholdExceeded {
				go pr.waitForLocalShards(ctx, done, waits)
				return fmt.Errorf("%w: shard-%d start failed", ErrShardUnavailableThreshold, i)
			}
			continue
		}
		waits = append(waits, localShardWait{i, inst, inst.Done(), false})
		pr.watchShard(done, i, inst, false)
	}

	go pr.waitForLocalShards(ctx, done, waits)
	return nil
}

func (pr *ParallelRunner) startInlineBounded(ctx context.Context, done chan struct{}) {
	go func() {
		sem := make(chan struct{}, pr.maxActiveShards)
		var wg sync.WaitGroup
	launchLoop:
		for i, inst := range pr.instances {
			select {
			case <-ctx.Done():
				break launchLoop
			case sem <- struct{}{}:
			}
			if !pr.reserveShard(done, i) {
				<-sem
				break launchLoop
			}
			wg.Add(1)
			go func(index int, runner *Runner) {
				defer wg.Done()
				defer func() { <-sem }()
				err := runner.Start(ctx)
				ignoreCanceled := err != nil && ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded))
				if err != nil {
					if ignoreCanceled {
						pr.noteCanceledShard(done, index)
					} else {
						pr.noteUnavailable(done, index)
					}
				}
				captured := runner.Done()
				<-captured
				status := runner.Status()
				if !ignoreCanceled && (status == StatusFailed || status == StatusRunning || status == StatusDraining) {
					pr.noteUnavailable(done, index)
				}
			}(i, inst)
		}
		wg.Wait()
		pr.finishLocalShards(ctx, done)
	}()
}

func (pr *ParallelRunner) waitForInstances(done chan struct{}, instances []*Runner, completed Status) {
	status := completed
	for _, inst := range instances {
		inst.Wait()
		if inst.Status() == StatusFailed {
			status = StatusFailed
		}
	}
	pr.mu.RLock()
	current := pr.status
	pr.mu.RUnlock()
	if current == StatusStopped && status != StatusFailed {
		status = StatusStopped
	}
	pr.finishRun(done, status)
}

func (pr *ParallelRunner) finishRun(done chan struct{}, terminal Status) {
	pr.mu.Lock()
	if pr.done != done || !pr.runActive {
		pr.mu.Unlock()
		return
	}
	if pr.status == StatusRunning || terminal == StatusFailed {
		pr.freezeDurationLocked()
		pr.status = terminal
	}
	pr.runActive = false
	if pr.completion != nil && pr.completion.done == done && pr.status == StatusFailed {
		pr.completion.err = &DrainError{Code: "shard_failed"}
	}
	close(done)
	pr.mu.Unlock()
}

// startDistributed is the distributed-mode entry point (A11-redo). It creates
// one task_assignment per shard via the dispatcher, then spawns one goroutine
// per shard that blocks on WaitShard until the assigned worker reports a
// terminal state. A coordinator waits on all shards, then sets the
// ParallelRunner's terminal status and closes done.
//
// On Stop(), pr.cancel() cancels the ctx feeding every WaitShard, so all
// per-shard goroutines and the coordinator unblock within one poll tick.
//
// Terminal status:
//   - ctx cancelled (Stop)            → StatusStopped (continuous/CDC normal)
//   - any shard failed                → StatusFailed
//   - all shards StatusCompleted      → StatusCompleted (batch normal)
func (pr *ParallelRunner) startDistributed(ctx context.Context, done chan struct{}) error {
	// Carry the pipeline's worker_selector.match_labels onto each shard task
	// so the dispatcher/poll only hands them to matching workers. Empty/nil
	// means any worker may claim them (default pool).
	var labels map[string]string
	if pr.spec != nil && pr.spec.WorkerSelector != nil {
		labels = pr.spec.WorkerSelector.MatchLabels
	}
	if err := pr.dispatcher.DispatchShards(ctx, pr.spec.Name, pr.parallelism, labels); err != nil {
		pr.mu.Lock()
		pr.status = StatusFailed
		pr.mu.Unlock()
		return fmt.Errorf("pipeline %s: dispatch shards: %w", pr.spec.Name, err)
	}

	go func() {
		var wg sync.WaitGroup
		statuses := make([]Status, pr.parallelism)
		for i := 0; i < pr.parallelism; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				st, waitErr := pr.dispatcher.WaitShard(ctx, pr.spec.Name, idx)
				if waitErr != nil && st == "" {
					st = StatusFailed
				}
				statuses[idx] = st
			}(i)
		}
		wg.Wait()

		terminal := StatusCompleted
		if ctx.Err() != nil {
			terminal = StatusStopped
		} else {
			for _, s := range statuses {
				if s == StatusFailed {
					terminal = StatusFailed
					break
				}
			}
		}
		pr.finishRun(done, terminal)
	}()

	return nil
}

func (pr *ParallelRunner) Stop() error {
	err := pr.StopContext(context.Background())
	if errors.Is(err, ErrRemoteDrainUnproven) {
		return nil // legacy SDK Stop only cancels master-side dispatch
	}
	return err
}

func (pr *ParallelRunner) stopAll() {
	pr.mu.RLock()
	instances, cancel := append([]*Runner(nil), pr.instances...), pr.cancel
	pr.mu.RUnlock()
	for _, inst := range instances {
		_, _, _, _ = inst.requestQuiesce(StatusStopped)
	}
	if cancel != nil {
		cancel()
	}
}

func (pr *ParallelRunner) Wait() { <-pr.Done() }
func (pr *ParallelRunner) Done() <-chan struct{} {
	pr.mu.RLock()
	defer pr.mu.RUnlock()
	return pr.done
}
func (pr *ParallelRunner) Status() Status {
	pr.mu.RLock()
	defer pr.mu.RUnlock()
	if pr.thresholdExceeded && pr.runActive {
		return StatusDraining
	}
	return drainStatus(pr.status, pr.done, pr.runActive)
}
func (pr *ParallelRunner) InstanceCount() int       { return pr.logicalShards }
func (pr *ParallelRunner) MaxActiveShardCount() int { return pr.maxActiveShards }

func (pr *ParallelRunner) freezeDurationLocked() {
	if pr.startedAt.IsZero() {
		return
	}
	pr.frozenDuration += time.Since(pr.startedAt)
	pr.startedAt = time.Time{}
}

func (pr *ParallelRunner) Duration() time.Duration {
	pr.mu.RLock()
	defer pr.mu.RUnlock()
	if !pr.startedAt.IsZero() {
		return (pr.frozenDuration + time.Since(pr.startedAt)).Truncate(time.Second)
	}
	return pr.frozenDuration.Truncate(time.Second)
}

// AggregatedStats sums stats across all instances.
func (pr *ParallelRunner) AggregatedStats() Stats {
	pr.mu.RLock()
	defer pr.mu.RUnlock()
	var total Stats
	startedAt := pr.startedAt
	if !startedAt.IsZero() {
		total.StartedAt = &startedAt
		total.Uptime = (pr.frozenDuration + time.Since(startedAt)).Truncate(time.Second).String()
	} else {
		total.Uptime = pr.frozenDuration.Truncate(time.Second).String()
	}
	for index, inst := range pr.instances {
		if len(pr.attemptedShards) > index && !pr.attemptedShards[index] {
			continue
		}
		s := inst.Stats()
		total.RecordsRead += s.RecordsRead
		total.RecordsWritten += s.RecordsWritten
		total.RecordsFailed += s.RecordsFailed
		total.RecordsDLQ += s.RecordsDLQ
		total.DLQReplayCount += s.DLQReplayCount
		total.DLQDeleteCount += s.DLQDeleteCount
		if s.LastError != "" && total.LastError == "" {
			total.LastError = s.LastError
		}
		if s.LastCheckpoint.After(total.LastCheckpoint) {
			total.LastCheckpoint = s.LastCheckpoint
		}
	}
	state := pr.availabilityLocked()
	total.ShardAvailability = &state
	if state.Unavailable > 0 {
		total.LastError = fmt.Sprintf("%d of %d shards unavailable in generation %d", state.Unavailable, state.LogicalShards, state.Generation)
		total.LastErrorCode = "shard_unavailable"
		if state.ThresholdExceeded {
			total.LastErrorCode = "shard_unavailable_threshold_exceeded"
		}
		if state.DrainTimedOut {
			total.LastErrorCode = "shard_threshold_drain_timeout"
		}
		total.LastErrorRemediation = "Repair failed shards and retry from retained checkpoints; partial batch results are incomplete."
	}
	return total
}

// ── Shard-scoped checkpoint store ─────────────────────────────────────

type shardCheckpointStore struct {
	inner    core.CheckpointStore
	baseName string
	shardIdx int
}

// NewShardCheckpointStore wraps a checkpoint store so a single shard reads/writes
// the "{baseName}.shard-{idx}" namespace — identical to what ParallelRunner uses
// inline. Exported for distributed workers (A11-redo) so a reassigned shard resumes
// from the same checkpoint key regardless of which worker last held it.
func NewShardCheckpointStore(inner core.CheckpointStore, baseName string, shardIdx int) core.CheckpointStore {
	return &shardCheckpointStore{inner: inner, baseName: baseName, shardIdx: shardIdx}
}

func (s *shardCheckpointStore) shardKey() string {
	return fmt.Sprintf("%s.shard-%d", s.baseName, s.shardIdx)
}
func (s *shardCheckpointStore) Save(ctx context.Context, cp core.Checkpoint) error {
	cp.JobName = s.shardKey()
	return s.inner.Save(ctx, cp)
}
func (s *shardCheckpointStore) Load(ctx context.Context, _ string) (*core.Checkpoint, error) {
	return s.inner.Load(ctx, s.shardKey())
}
func (s *shardCheckpointStore) Delete(ctx context.Context, _ string) error {
	return s.inner.Delete(ctx, s.shardKey())
}
func (s *shardCheckpointStore) List(ctx context.Context) ([]core.Checkpoint, error) {
	all, _ := s.inner.List(ctx)
	var mine []core.Checkpoint
	for _, cp := range all {
		if cp.JobName == s.shardKey() {
			mine = append(mine, cp)
		}
	}
	return mine, nil
}

func (pr *ParallelRunner) ActiveRun() bool { pr.mu.RLock(); defer pr.mu.RUnlock(); return pr.runActive }

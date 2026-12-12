package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/google/uuid"
)

// CheckpointRecord is the storage-layer representation of a checkpoint.
type CheckpointRecord struct {
	JobName    string          `json:"job_name"`
	PipelineID string          `json:"pipeline_id,omitempty"`
	Source     string          `json:"source"`
	Position   json.RawMessage `json:"position"`
	Generation int64           `json:"generation,omitempty"`
	Timestamp  time.Time       `json:"timestamp"`
	UpdatedAt  time.Time       `json:"updated_at"`
}

// DLQRecord is the storage-layer representation of a dead-letter entry.
type DLQRecord struct {
	ID                    int64                       `json:"id"`
	JobName               string                      `json:"job_name"`
	Record                core.Record                 `json:"record"`
	Error                 string                      `json:"error"`
	ErrorClass            string                      `json:"error_class,omitempty"`
	IdentityContext       core.DLQIdentityContext     `json:"identity_context"`
	Attempt               int                         `json:"attempt"`
	RecordHash            string                      `json:"record_hash,omitempty"`
	PipelineVersion       int                         `json:"pipeline_version,omitempty"`
	DAGNode               string                      `json:"dag_node,omitempty"`
	CreatedAt             time.Time                   `json:"created_at"`
	RecoveryEventID       string                      `json:"recovery_event_id,omitempty"`
	RecoveryOperationID   string                      `json:"recovery_operation_id,omitempty"`
	RecoveryContext       core.RecoveryCaptureContext `json:"recovery_context"`
	RecoveryTrackingError string                      `json:"recovery_tracking_error,omitempty"`
	// Maintenance-only fidelity metadata. Runtime DLQ readers never populate
	// these fields. SQL NULL stays distinct from a stored JSON null/object;
	// legacy JSON shape never invents a known recovery association.
	BackupRecoveryContextJSON       json.RawMessage `json:"backup_recovery_context_json,omitempty"`
	BackupRecoveryContextNull       bool            `json:"backup_recovery_context_null,omitempty"`
	BackupRecoveryTrackingErrorNull bool            `json:"backup_recovery_tracking_error_null,omitempty"`
}

// DLQFilter provides SQL-style filtering for dead-letter queries.
type DLQFilter struct {
	DAGNode         string
	ConnectionName  string
	ID              int64
	JobName         string
	Limit           int
	Offset          int
	From            time.Time
	Until           time.Time
	Contains        string
	ErrorContains   string
	ErrorClass      string
	RecoveryEventID string
	DeletionReason  string
	// Ascending orders by created_at ASC instead of the default DESC. Replay
	// uses it so a backlog is drained oldest-first; listings keep DESC so the
	// newest failures are visible first.
	Ascending bool
}

// FilteredDLQCounter reports the complete matching scope independent of a
// listing page. Older/custom stores may omit it; callers must report unknown.
type FilteredDLQCounter interface {
	CountDeadLettersFiltered(ctx context.Context, filter DLQFilter) (int64, error)
}

// AuditEntry is the storage-layer representation of an audit log entry.
type AuditEntry struct {
	ID        int64     `json:"id"`
	Action    string    `json:"action"`
	Method    string    `json:"method,omitempty"`
	Path      string    `json:"path,omitempty"`
	Target    string    `json:"target,omitempty"`
	Remote    string    `json:"remote,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

// PipelineRow is the storage-layer representation of a stored pipeline definition.
type PipelineRow struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	SpecYAML string `json:"spec_yaml"`
	// Status remains a compatibility mirror of ObservedState for one schema
	// cycle. Lifecycle decisions must use DesiredState/ObservedState.
	Status        string    `json:"status"`
	DesiredState  string    `json:"desired_state"`
	ObservedState string    `json:"observed_state"`
	Generation    int64     `json:"generation"`
	RestoreError  string    `json:"restore_error,omitempty"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}

const (
	PipelineDesiredRunning = "running"
	PipelineDesiredStopped = "stopped"
	PipelineDesiredPaused  = "paused"
)

// DesiredStateFromLegacyStatus preserves the pre-split restart behaviour:
// only an explicit stopped/paused status suppresses startup. Runtime outcomes
// such as failed/completed and historical transitional labels remain runnable.
func DesiredStateFromLegacyStatus(status string) string {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case PipelineDesiredStopped:
		return PipelineDesiredStopped
	case PipelineDesiredPaused:
		return PipelineDesiredPaused
	default:
		return PipelineDesiredRunning
	}
}

// ObservedStateFromLegacyStatus maps historical control-plane labels to an
// actual runtime state without treating created/imported/loaded as running.
func ObservedStateFromLegacyStatus(status string) string {
	switch value := strings.ToLower(strings.TrimSpace(status)); value {
	case "running", "scheduled", "stopped", "paused", "failed", "completed", "restore_failed", "starting":
		return value
	default:
		return PipelineDesiredStopped
	}
}

// NormalizePipelineLifecycle supplies split-state values for callers that
// still construct PipelineRow through the legacy Status field.
func NormalizePipelineLifecycle(row *PipelineRow) {
	if row == nil {
		return
	}
	if strings.TrimSpace(row.DesiredState) == "" {
		row.DesiredState = DesiredStateFromLegacyStatus(row.Status)
	}
	if strings.TrimSpace(row.ObservedState) == "" {
		row.ObservedState = ObservedStateFromLegacyStatus(row.Status)
	}
	if strings.TrimSpace(row.Status) == "" {
		row.Status = row.ObservedState
	}
}

// EnsurePipelineID assigns a stable UUID to a pipeline row before persistence.
func EnsurePipelineID(row *PipelineRow) {
	if row == nil || row.ID != "" {
		return
	}
	row.ID = uuid.NewString()
}

// PipelineVersion is a versioned snapshot of a pipeline definition.
type PipelineVersion struct {
	ID        int64     `json:"id"`
	Pipeline  string    `json:"pipeline"`
	Version   int       `json:"version"`
	SpecYAML  string    `json:"spec_yaml"`
	CreatedAt time.Time `json:"created_at"`
	// Stored recovery material; clear it in public API responses, keep in backups.
	CutoverCheckpoint string `json:"cutover_checkpoint,omitempty"`
	// Backup-only SQL fidelity: absent proof (NULL) differs from an empty value.
	BackupCutoverCheckpointNull bool `json:"backup_cutover_checkpoint_null,omitempty"`
}

// RunRecord captures the history of a single pipeline execution.
type RunError struct {
	// CompletedAt preserves the original boundary when a completion save retries.
	CompletedAt          *time.Time `json:"-"`
	LastError            string     `json:"last_error,omitempty"`
	LastErrorCode        string     `json:"last_error_code,omitempty"`
	LastErrorRemediation string     `json:"last_error_remediation,omitempty"`
}

type RunRecord struct {
	RunError
	ID             int64      `json:"id"`
	JobName        string     `json:"job_name"`
	Status         string     `json:"status"`
	StartedAt      time.Time  `json:"started_at"`
	FinishedAt     *time.Time `json:"finished_at,omitempty"`
	DurationMs     int64      `json:"duration_ms"`
	RecordsRead    int64      `json:"records_read"`
	RecordsWritten int64      `json:"records_written"`
	RecordsFailed  int64      `json:"records_failed"`
	RecordsDLQ     int64      `json:"records_dlq"`
}

// WorkerInfo describes a registered worker node.
type WorkerInfo struct {
	ID            string            `json:"id"`
	Host          string            `json:"host"`
	Port          int               `json:"port"`
	Slots         int               `json:"slots"`
	Status        string            `json:"status"`
	Labels        map[string]string `json:"labels,omitempty"`
	LastHeartbeat time.Time         `json:"last_heartbeat"`
	RegisteredAt  time.Time         `json:"registered_at"`
}

// TaskAssignment tracks the dispatch of a task to a worker.
type TaskAssignment struct {
	ID       int64  `json:"id"`
	TaskID   string `json:"task_id"`
	Pipeline string `json:"pipeline"`
	// ShardIndex/ShardTotal identify which shard of a parallel pipeline this
	// task represents, so a worker can build the correct single-shard Runner.
	// Set once at dispatch time (A11-redo); immutable afterward.
	ShardIndex int    `json:"shard_index"`
	ShardTotal int    `json:"shard_total"`
	WorkerID   string `json:"worker_id,omitempty"`
	Status     string `json:"status"`
	// Generation is a fencing token. Every successful claim increments it; all
	// subsequent ownership updates must present the same generation (CAS).
	// An old worker whose lease expired cannot complete a task reassigned to a
	// newer owner (PR-D1.2).
	Generation int64 `json:"generation"`
	// Attempt counts claim cycles (including requeues after crash/failure).
	// History is retained; requeue does not reset the counter (PR-D1.2).
	Attempt int `json:"attempt"`
	// LeaseExpiresAt is the soft ownership deadline. Master requeues assigned/
	// running tasks past this deadline (or whose worker is offline).
	LeaseExpiresAt *time.Time `json:"lease_expires_at,omitempty"`
	// LastError records the most recent execution / requeue reason for ops.
	LastError string `json:"last_error,omitempty"`
	// RequiredLabels are the worker_selector.match_labels from the pipeline
	// spec. A worker may only claim this task if its registered Labels match
	// every entry here. Empty means any worker may claim it.
	RequiredLabels map[string]string `json:"required_labels,omitempty"`
	AssignedAt     *time.Time        `json:"assigned_at,omitempty"`
	StartedAt      *time.Time        `json:"started_at,omitempty"`
	FinishedAt     *time.Time        `json:"finished_at,omitempty"`
}

// ErrTaskFenced is returned when a CAS ownership update fails because the
// task generation/worker no longer matches (another owner claimed it).
var ErrTaskFenced = fmt.Errorf("task ownership fenced: generation or worker mismatch")

// DefaultTaskMaxAttempts is used when a task exhausts requeue budget and
// must enter a visible terminal failed state.
const DefaultTaskMaxAttempts = 5

// DefaultTaskLeaseTTL is the ownership lease granted on claim/heartbeat-renew.
const DefaultTaskLeaseTTL = 30 * time.Second

// PluginEntry records an installed extism plugin.
type PluginEntry struct {
	Name              string    `json:"name"`
	Kind              string    `json:"kind"`
	WASMPath          string    `json:"wasm_path"`
	Version           string    `json:"version"`
	ABI               string    `json:"abi,omitempty"`
	MinRuntimeVersion string    `json:"min_runtime_version,omitempty"`
	ManifestJSON      string    `json:"manifest_json,omitempty"`
	ManifestValidated bool      `json:"manifest_validated"`
	Enabled           bool      `json:"enabled"`
	InstalledAt       time.Time `json:"installed_at"`
}

// ConnectionEntry records a reusable connector configuration for UI wizards,
// preflight, and runtime API operations.
type ConnectionEntry struct {
	Name         string         `json:"name"`
	Kind         string         `json:"kind"`
	Type         string         `json:"type"`
	Config       map[string]any `json:"config,omitempty"`
	LastStatus   string         `json:"last_status,omitempty"`
	LastError    string         `json:"last_error,omitempty"`
	LastTestedAt *time.Time     `json:"last_tested_at,omitempty"`
	CreatedAt    time.Time      `json:"created_at"`
	UpdatedAt    time.Time      `json:"updated_at"`
}

// Storage is the abstraction over persistent ETL metadata.
// Implementations must be safe for concurrent use.
type Storage interface {
	// Close releases all underlying resources.
	Close() error

	// Ping checks connectivity to the underlying database.
	Ping() error

	// ── Pipeline definitions ──────────────────────────────────────────

	SavePipeline(ctx context.Context, row *PipelineRow) error
	GetPipeline(ctx context.Context, name string) (*PipelineRow, error)
	ListPipelines(ctx context.Context) ([]*PipelineRow, error)
	DeletePipeline(ctx context.Context, name string) error
	UpdatePipelineStatus(ctx context.Context, name string, status string) error

	// ── Pipeline versions ─────────────────────────────────────────────

	SavePipelineVersion(ctx context.Context, name string, specYAML string) (int, error)
	GetPipelineVersion(ctx context.Context, name string, version int) (*PipelineVersion, error)
	ListPipelineVersions(ctx context.Context, name string) ([]*PipelineVersion, error)

	// ── Checkpoints ───────────────────────────────────────────────────

	SaveCheckpoint(ctx context.Context, rec *CheckpointRecord) error
	LoadCheckpoint(ctx context.Context, jobName string) (*CheckpointRecord, error)
	DeleteCheckpoint(ctx context.Context, jobName string) error
	ListCheckpoints(ctx context.Context) ([]*CheckpointRecord, error)

	// ── Dead letters ──────────────────────────────────────────────────

	WriteDeadLetter(ctx context.Context, rec *DLQRecord) error
	GetDeadLetterByID(ctx context.Context, jobName string, id int64) (*DLQRecord, error)
	ListDeadLetters(ctx context.Context, filter DLQFilter) ([]*DLQRecord, error)
	UpdateDeadLetter(ctx context.Context, rec *DLQRecord) error
	CountDeadLetters(ctx context.Context, jobName string) (int64, error)
	DeleteDeadLettersByFilter(ctx context.Context, filter DLQFilter) (int64, error)
	DeleteDeadLetterByID(ctx context.Context, jobName string, id int64) error
	DeleteAllDeadLetters(ctx context.Context, jobName string) error

	// ── Audit ─────────────────────────────────────────────────────────

	WriteAudit(ctx context.Context, entry *AuditEntry) error
	ListAudit(ctx context.Context, limit int) ([]*AuditEntry, error)

	// ── Run history ───────────────────────────────────────────────────

	RecordRunStart(ctx context.Context, jobName string) (int64, error)
	RecordRunEnd(ctx context.Context, runID int64, status string, read, written, failed, dlq, durationMs int64, failure ...RunError) error
	ListRunHistory(ctx context.Context, jobName string, limit int) ([]*RunRecord, error)

	// ── Worker registry ───────────────────────────────────────────────

	RegisterWorker(ctx context.Context, info *WorkerInfo) error
	Heartbeat(ctx context.Context, workerID string) error
	ListWorkers(ctx context.Context) ([]*WorkerInfo, error)
	DeregisterWorker(ctx context.Context, workerID string) error

	// ── Task assignments ──────────────────────────────────────────────

	CreateTask(ctx context.Context, task *TaskAssignment) error
	// UpdateTask is an unconditional status write kept for back-compat and
	// admin tooling. Ownership-sensitive paths must use ClaimTask / CASUpdateTask.
	UpdateTask(ctx context.Context, task *TaskAssignment) error
	// ClaimTask atomically claims a pending task for workerID, bumping
	// generation/attempt and granting a lease. Returns nil,nil when no pending
	// task matches required labels.
	ClaimTask(ctx context.Context, workerID string, workerLabels map[string]string, leaseTTL time.Duration) (*TaskAssignment, error)
	// CASUpdateTask updates status fields only when task_id + worker_id +
	// generation still match. Returns ErrTaskFenced on mismatch.
	CASUpdateTask(ctx context.Context, task *TaskAssignment) error
	// GetTask returns one task by task_id, including terminal rows.
	GetTask(ctx context.Context, taskID string) (*TaskAssignment, error)
	ListTasks(ctx context.Context, pipeline string) ([]*TaskAssignment, error)

	// ── Plugin registry ───────────────────────────────────────────────

	SavePlugin(ctx context.Context, p *PluginEntry) error
	GetPlugin(ctx context.Context, name string) (*PluginEntry, error)
	ListPlugins(ctx context.Context) ([]*PluginEntry, error)
	DeletePlugin(ctx context.Context, name string) error

	// ── Connection catalog ────────────────────────────────────────────

	SaveConnection(ctx context.Context, c *ConnectionEntry) error
	GetConnection(ctx context.Context, name string) (*ConnectionEntry, error)
	ListConnections(ctx context.Context) ([]*ConnectionEntry, error)
	DeleteConnection(ctx context.Context, name string) error
	UpdateConnectionHealth(ctx context.Context, name, status, lastError string, testedAt time.Time) error

	// ── Settings (key-value store for LLM config etc.) ────────────────
	GetSetting(ctx context.Context, key string) (string, error)
	SetSetting(ctx context.Context, key, value string) error
	ListSettings(ctx context.Context) (map[string]string, error)
}

// PipelineRestoreStateStore is an optional storage capability used by the
// control plane to atomically publish restore_failed diagnostics without
// creating a new spec version or touching checkpoints/DLQ rows.
type PipelineRestoreStateStore interface {
	UpdatePipelineRestoreState(ctx context.Context, ref, status, restoreError string) error
}

var (
	// ErrPipelineNotRunnable is returned when a start-generation allocation is
	// attempted while desired_state is not running.
	ErrPipelineNotRunnable = errors.New("pipeline desired state does not permit execution")
	// ErrPipelineNotQuiescent is returned when checkpoint reset/set is attempted
	// unless desired_state is stopped or paused.
	ErrPipelineNotQuiescent = errors.New("pipeline must be stopped or paused for checkpoint mutation")
	// ErrPipelineGenerationFenced means a lifecycle completion/update belongs
	// to an execution generation that is no longer current.
	ErrPipelineGenerationFenced = errors.New("pipeline lifecycle update fenced by a newer generation")
)

// PipelineLifecycleStore is the durable lifecycle/CAS capability required by
// the standalone control plane. Implementations must keep Reset/Set atomic
// with the generation advance so stale in-flight checkpoints cannot reappear.
type PipelineLifecycleStore interface {
	UpdatePipelineDesiredState(ctx context.Context, id, desired string) error
	BeginPipelineGeneration(ctx context.Context, id string) (int64, error)
	UpdatePipelineObservedState(ctx context.Context, id string, generation int64, observed string) error
	ResetPipelineCheckpoint(ctx context.Context, id string) (int64, error)
	SetPipelineCheckpoint(ctx context.Context, id string, rec *CheckpointRecord) (int64, error)
}

// ObjectCounts is a point-in-time inventory of control-plane tables used by
// backup/restore reconciliation and upgrade smoke checks (PR-1.3).
type ObjectCounts struct {
	VerificationSummaries int `json:"verification_summaries"`
	SubmissionReceipts    int `json:"submission_receipts"`
	DiagnosticEvents      int `json:"diagnostic_events"`
	RecoveryEvents        int `json:"recovery_events"`
	RecoveryOperations    int `json:"recovery_operations"`
	Pipelines             int `json:"pipelines"`
	PipelineVersions      int `json:"pipeline_versions"`
	Checkpoints           int `json:"checkpoints"`
	DeadLetters           int `json:"dead_letters"`
	AuditLogs             int `json:"audit_logs"`
	RunHistory            int `json:"run_history"`
	Workers               int `json:"workers"`
	Tasks                 int `json:"task_assignments"`
	Plugins               int `json:"plugins"`
	Connections           int `json:"connections"`
	Settings              int `json:"settings"`
}

// RetentionPurger is an optional storage capability for janitor retention.
// Backends that implement it can purge expired audit/run/task rows safely.
type RetentionPurger interface {
	// PurgeAuditBefore deletes audit_logs rows with created_at <= cutoff.
	// limit caps rows deleted per call (0 = unlimited).
	PurgeAuditBefore(ctx context.Context, cutoff time.Time, limit int) (int64, error)
	// PurgeRunHistoryBefore deletes finished run_history rows with started_at <= cutoff.
	PurgeRunHistoryBefore(ctx context.Context, cutoff time.Time, limit int) (int64, error)
	// PurgeFinishedTasksBefore deletes terminal task_assignments with finished_at <= cutoff.
	PurgeFinishedTasksBefore(ctx context.Context, cutoff time.Time, limit int) (int64, error)
	// CountObjects returns table row counts for backup/restore reconciliation.
	CountObjects(ctx context.Context) (ObjectCounts, error)
	// SchemaVersions returns applied _schema_version rows (version, description).
	SchemaVersions(ctx context.Context) ([]SchemaVersionRow, error)
}

// DLQOldestPurger is an optional storage capability used by the DLQ max-count
// retention path. It deletes the oldest DLQ rows deterministically, so
// ETL_DLQ_MAX_COUNT can never evict recent failures by accident.
type DLQOldestPurger interface {
	PurgeOldestDeadLetters(ctx context.Context, limit int) (int64, error)
}

// SchemaVersionRow is one applied schema migration record.
type SchemaVersionRow struct {
	Version     int       `json:"version"`
	Description string    `json:"description"`
	AppliedAt   time.Time `json:"applied_at,omitempty"`
}

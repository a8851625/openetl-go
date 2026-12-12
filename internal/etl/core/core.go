package core

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

var ErrRecordFiltered = errors.New("record filtered")

type OpType string

const (
	OpInsert OpType = "INSERT"
	OpUpdate OpType = "UPDATE"
	OpDelete OpType = "DELETE"
	OpDDL    OpType = "DDL"
)

type Metadata struct {
	Source     string    `json:"source"`
	Database   string    `json:"database,omitempty"`
	Table      string    `json:"table"`
	Key        string    `json:"key,omitempty"`
	Timestamp  time.Time `json:"timestamp"`
	BinlogFile string    `json:"binlog_file,omitempty"`
	BinlogPos  uint32    `json:"binlog_pos,omitempty"`
	// SnapshotHandoffFile/Pos identify the MySQL binlog boundary captured
	// before a mysql_snapshot_cdc consistent snapshot starts. Snapshot rows
	// use this boundary as their replacement version: a later re-snapshot can
	// supersede CDC rows already present in an idempotent sink without
	// pretending that the pagination key is an event order.
	SnapshotHandoffFile string `json:"snapshot_handoff_file,omitempty"`
	SnapshotHandoffPos  uint32 `json:"snapshot_handoff_pos,omitempty"`
	Gtid                string `json:"gtid,omitempty"`
	LSN                 string `json:"lsn,omitempty"`
	Partition           int32  `json:"partition,omitempty"`
	Offset              int64  `json:"offset,omitempty"`
	// FileByteOffset freezes the byte boundary consumed for this JSONL record.
	// Checkpoints must not combine its record offset with a reader that has advanced.
	FileByteOffset int64  `json:"file_byte_offset,omitempty"`
	DDL            string `json:"ddl,omitempty"`
	// SourceType is the canonical connector type, independent from Source,
	// which may be a user-defined instance name. Ordering and identity
	// contracts must never guess connector semantics from a custom name.
	SourceType string `json:"source_type,omitempty"`
	// SourcePhase identifies a connector phase whose positions have different
	// ordering semantics (for example snapshot before cdc).
	SourcePhase string `json:"source_phase,omitempty"`
	// Cursor and CursorKind carry the exact per-record keyset cursor for batch
	// and snapshot sources. Cursor is a string on purpose: arbitrary ordered
	// text must not be lossy-hashed into a numeric version.
	Cursor     string           `json:"cursor,omitempty"`
	CursorKind SourceCursorKind `json:"cursor_kind,omitempty"`
	// Headers carries Kafka record headers (CH-C3) so key, source timestamp,
	// partition, offset and headers form one traceable event identity along
	// source -> transform -> sink -> DLQ -> replay. Keys with a "__" prefix
	// are internal pipeline markers and are filtered on egress.
	Headers map[string][]byte `json:"headers,omitempty"`
	// PrimaryKeyColumns is the authoritative ordered declaration used to
	// decide whether Key contains a complete row identity. Key alone cannot
	// reveal that a composite primary key is only partially present.
	PrimaryKeyColumns []string `json:"primary_key_columns,omitempty"`
	// FormatContractID freezes the producer format semantics used to derive
	// identity. Consumers must not infer UPDATE before-image rules from a
	// mutable runtime configuration or from the source instance name.
	FormatContractID string `json:"format_contract_id,omitempty"`
	// BeforeImageState preserves whether an UPDATE's upstream old image was
	// absent, empty, partial, or full. This distinction is required before a
	// registered format contract may fill unchanged key columns from Data.
	BeforeImageState BeforeImageState `json:"before_image_state,omitempty"`
	// RawPayload retains the exact source bytes only while a record is in
	// memory. It is deliberately excluded from normal Record JSON so sinks and
	// transport envelopes do not duplicate potentially large payloads. The DLQ
	// adapter freezes it into DLQIdentityContext before persistence.
	RawPayload []byte `json:"-"`
	// ReplayProvenance is populated only by the controlled DLQ replay path.
	// Sinks may use it to distinguish a verified legacy repair from ordinary
	// traffic, but it never relaxes the complete identity contract by itself.
	ReplayProvenance DLQReplayProvenance `json:"replay_provenance,omitempty"`
	// Route is set by the router transform to a downstream route tag (TF-5).
	// Separate from Source so provenance (which pipeline/source produced the
	// record, used by DLQ entries + metrics) is preserved while edges have a
	// dedicated field to match on.
	Route string `json:"route,omitempty"`
	// ColumnTypes maps field name → declared source type (MySQL COLUMN_TYPE,
	// Debezium/Kafka Connect field type name, etc.). Sinks with auto_create
	// prefer these over sample-value inference when building target DDL.
	// Not serialized into DLQ payloads by default (omitempty keeps size down).
	ColumnTypes map[string]string `json:"column_types,omitempty"`
}

type Record struct {
	Operation OpType         `json:"operation"`
	Data      map[string]any `json:"data"`
	Before    map[string]any `json:"before"`
	Metadata  Metadata       `json:"metadata"`
	// Rejection is set by a source when a concrete source position was read but
	// cannot become a normal record (for example, a malformed configured Kafka
	// format). The runner persists it to DLQ before checkpointing that position;
	// sinks must never receive records carrying Rejection.
	Rejection *RecordRejection `json:"rejection,omitempty"`
}

// RecordRejection is a durable, record-scoped source failure. Message and
// Remediation must not contain credentials or connection strings because the
// complete record is exposed by the DLQ API.
type RecordRejection struct {
	Code        string     `json:"code"`
	Message     string     `json:"message"`
	Class       ErrorClass `json:"error_class"`
	Remediation string     `json:"remediation,omitempty"`
}

type Checkpoint struct {
	ID       string          `json:"id"`
	JobName  string          `json:"job_name"`
	Source   string          `json:"source"`
	Position json.RawMessage `json:"position"`
	// Generation is the pipeline execution fencing token that produced this
	// checkpoint. Zero denotes a legacy or explicit administrative write.
	Generation int64     `json:"generation,omitempty"`
	Timestamp  time.Time `json:"timestamp"`
}

type CheckpointStore interface {
	Save(ctx context.Context, cp Checkpoint) error
	Load(ctx context.Context, jobName string) (*Checkpoint, error)
	Delete(ctx context.Context, jobName string) error
	List(ctx context.Context) ([]Checkpoint, error)
}

type Source interface {
	Open(ctx context.Context, cp *Checkpoint) (RecordReader, error)
	Name() string
}

type RecordReader interface {
	Read(ctx context.Context) (Record, error)
	ReadBatch(ctx context.Context, n int) ([]Record, error)
	Snapshot(ctx context.Context) (Checkpoint, error)
	Close() error
}

type RecordCheckpointer interface {
	CheckpointForRecord(ctx context.Context, rec Record) (Checkpoint, error)
}

// BatchRecordCheckpointer is an optional extension for sources whose durable
// cursor spans more than one record (for example a multi-table snapshot). The
// runner passes the complete source batch so a checkpoint cannot accidentally
// include producer read-ahead state or omit an earlier table in the batch.
type BatchRecordCheckpointer interface {
	CheckpointForRecords(ctx context.Context, records []Record) (Checkpoint, error)
}

// CheckpointAcker is an optional source hook for acknowledging an external
// source position (for example a Kafka consumer-group offset or PostgreSQL
// replication LSN). The runner invokes it only after the corresponding
// checkpoint has been durably saved. Implementations must not acknowledge
// external progress from CheckpointForRecord itself.
type CheckpointAcker interface {
	AckCheckpoint(ctx context.Context, cp Checkpoint) error
}

// CheckpointValidator is an optional source contract for validating the
// source-specific shape and semantics of a persisted checkpoint before the
// runner opens the source.  JSON syntax alone is not sufficient: a payload
// such as `{}` or a negative page/offset can otherwise be interpreted as a
// fresh start and silently skip the durable source position.
//
// A nil checkpoint means first start and must be accepted.  Implementations
// should preserve valid legacy positions while rejecting malformed or
// semantically unsafe positions with an actionable error.
type CheckpointValidator interface {
	ValidateCheckpoint(ctx context.Context, cp *Checkpoint) error
}

type Sink interface {
	Open(ctx context.Context) error
	Write(ctx context.Context, records []Record) error
	Close() error
	Name() string
}

// SinkMetrics provides per-sink write metrics for Prometheus exposure.
// Sinks that track metrics internally implement this optional interface.
type SinkMetrics struct {
	SinkName     string
	RowsWritten  int64
	BatchesSent  int64
	WriteLatency float64 // milliseconds
	Errors       int64
}

// SinkMetricsProvider is an optional interface that sinks implement to expose
// internal write metrics. The pipeline runner collects these for Prometheus.
type SinkMetricsProvider interface {
	SinkMetrics() SinkMetrics
}

// SinkCommitMetadataProvider optionally exposes sink-native commit metadata
// immediately after a successful Write call. The linear runner freezes each
// receipt before another Write can replace it, and stores the complete receipt
// range with source position and state versions in the checkpoint envelope.
// A provider used with PartialBatchError must describe exactly the acknowledged
// subset; it must never return a token from an earlier or failed Write.
// Returning an error prevents checkpoint advancement: the sink write may have
// committed, so replay is safer than persisting an unverifiable boundary.
type SinkCommitMetadataProvider interface {
	SinkCommitMetadata(ctx context.Context) (map[string]any, error)
}

// PipelineKeySetter is implemented by sinks that derive deterministic
// per-pipeline commit tokens (e.g. the ClickHouse dedup token). The runner
// calls it once after building the sink so the token namespace is bound to
// the pipeline identity rather than a connection-level default.
type PipelineKeySetter interface {
	SetPipelineKey(key string)
}

// SchemaInfo describes the schema of a source or sink for validation.
type SchemaInfo struct {
	Columns []ColumnInfo
	// TableSchemas keeps heterogeneous source schemas separate. Keys are
	// qualified source database.table names; flat validators still use Columns.
	TableSchemas map[string][]ColumnInfo `json:"table_schemas,omitempty"`
}

// ColumnInfo describes a single column.
type ColumnInfo struct {
	Name      string
	DataType  string // e.g., "INT", "VARCHAR(255)", "DateTime64(3)"
	Nullable  bool
	Generated bool // true for MySQL VIRTUAL/STORED or PostgreSQL GENERATED columns; sinks must exclude them from INSERT/UPDATE column sets
}

// SchemaDescriptor is an optional interface that sources may implement to describe
// their output schema. When a source implements this, the runner calls Describe
// during startup to obtain column metadata. If the sink also implements
// SchemaValidator, the schema is validated before the pipeline starts reading records.
//
// Built-in coverage starts with mysql_batch and single-table MySQL CDC sources;
// custom sources can implement the same interface through the Source SDK. The
// runner treats sources that do not implement this interface as schema-unknown
// and skips startup validation.
type SchemaDescriptor interface {
	Describe(ctx context.Context) (SchemaInfo, error)
}

// SchemaValidator is an optional interface that sinks may implement to validate
// source schema compatibility before a pipeline starts. When both the source
// (SchemaDescriptor) and the sink (SchemaValidator) implement their respective
// interfaces, the runner calls ValidateSchema after Open to check that the source
// output columns are compatible with the sink's expectations.
//
// A validator should return an error describing the incompatibility if the
// schema cannot be accepted (e.g., missing required columns, type mismatches
// that the sink cannot coerce). Returning nil means the sink accepts the schema.
//
// Built-in coverage starts with MySQL, PostgreSQL, and ClickHouse sinks. Custom
// sinks can implement the same interface through the Sink SDK.
type SchemaValidator interface {
	ValidateSchema(ctx context.Context, schema SchemaInfo) error
}

// TargetContractValidator is an optional sink startup gate for invariants
// that depend only on the configured target (for example an engine/version
// contract) and therefore must be checked even when the source cannot expose
// a static schema. It runs after Sink.Open and before Source.Open/read.
type TargetContractValidator interface {
	ValidateTargetContract(ctx context.Context) error
}

type Transform interface {
	Apply(ctx context.Context, rec Record) (Record, error)
	Name() string
}

// TransformMetrics exposes transform-specific counters for node-level
// observability, for example join hit/miss or window emit/late counters.
type TransformMetrics struct {
	Node      string           `json:"node"`
	Transform string           `json:"transform"`
	Counters  map[string]int64 `json:"counters"`
}

// TransformMetricsProvider is an optional interface for transforms with
// domain-specific runtime counters.
type TransformMetricsProvider interface {
	TransformMetrics() TransformMetrics
}

// BatchTransform is an optional interface for transforms that operate on
// entire batches rather than single records. If any transform in the chain
// implements this, TransformChain.ApplyBatch will route through it.
// Useful for windowing, aggregation, multi-record enrichment, etc.
type BatchTransform interface {
	Transform
	// ApplyBatch receives the entire batch and returns the (possibly
	// modified, possibly fewer or more) batch.
	ApplyBatch(ctx context.Context, recs []Record) ([]Record, error)
}

// Flusher is an optional interface for stateful transforms that need to
// emit remaining buffered data when the pipeline is shutting down or
// flushing a partial batch.
type Flusher interface {
	// Flush returns any records accumulated in internal buffers.
	Flush(ctx context.Context) ([]Record, error)
}

// StateSnapshotter is an optional interface for stateful transforms that can
// expose the current durable state snapshot version for checkpoint envelopes.
type StateSnapshotter interface {
	SnapshotState(ctx context.Context) (node string, version string, ok bool, err error)
}

// StateMetrics describes the current durable state footprint for one
// stateful transform node.
type StateMetrics struct {
	Pipeline  string    `json:"pipeline"`
	Node      string    `json:"node"`
	Keys      int       `json:"keys"`
	Bytes     int64     `json:"bytes"`
	UpdatedAt time.Time `json:"updated_at,omitempty"`
}

// StateMetricsProvider is an optional interface for stateful transforms that
// expose StateStore size/freshness metrics.
type StateMetricsProvider interface {
	StateMetrics(ctx context.Context) (StateMetrics, bool, error)
}

type TransformChain []Transform

func (tc TransformChain) Apply(ctx context.Context, rec Record) (Record, error) {
	// Defensive copy of Data so one transform's in-place mutation can't leak
	// into another's state (e.g. join buffers the record pointer) or back into
	// the source's batch (TF-11). A shallow map copy isolates keyed writes;
	// nested values are shared but the documented hazard is top-level mutation.
	rec.Data = cloneDataMap(rec.Data)
	var err error
	for _, t := range tc {
		rec, err = t.Apply(ctx, rec)
		if err != nil {
			return rec, err
		}
	}
	return rec, nil
}

// cloneDataMap returns a shallow copy of m (new map, same values). nil-safe.
func cloneDataMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// ApplyBatch processes a batch through the chain. If any transform implements
// BatchTransform, the batch is routed through ApplyBatch; otherwise each
// record is processed individually via Apply.
func (tc TransformChain) ApplyBatch(ctx context.Context, recs []Record) ([]Record, error) {
	var failures []TransformRecordFailure
	for _, t := range tc {
		if bt, ok := t.(BatchTransform); ok {
			out, err := bt.ApplyBatch(ctx, recs)
			if err != nil {
				var partial PartialTransformError
				if !errors.As(err, &partial) {
					return recs, err
				}
				failures = append(failures, partial.FailedRecords()...)
			}
			recs = out
			if len(recs) == 0 {
				break
			}
		} else {
			out := make([]Record, 0, len(recs))
			for _, rec := range recs {
				processed, err := t.Apply(ctx, rec)
				if err != nil {
					if errors.Is(err, ErrRecordFiltered) {
						continue
					}
					failures = append(failures, TransformRecordFailure{Record: rec, Err: err})
					continue
				}
				out = append(out, processed)
			}
			recs = out
		}
	}
	if len(failures) > 0 {
		return recs, NewPartialTransformError("partial transform failed", failures)
	}
	return recs, nil
}

// FlushChain calls Flush on any transform in the chain that implements Flusher.
func (tc TransformChain) FlushChain(ctx context.Context) ([]Record, error) {
	var all []Record
	for _, t := range tc {
		if f, ok := t.(Flusher); ok {
			out, err := f.Flush(ctx)
			if err != nil {
				return all, err
			}
			all = append(all, out...)
		}
	}
	return all, nil
}

// StateSnapshotVersions collects durable state snapshot versions from
// transforms that implement StateSnapshotter.
func (tc TransformChain) StateSnapshotVersions(ctx context.Context) (map[string]string, error) {
	versions := make(map[string]string)
	for _, t := range tc {
		snapper, ok := t.(StateSnapshotter)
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

// StateMetrics collects durable state size/freshness metrics from transforms
// that implement StateMetricsProvider.
func (tc TransformChain) StateMetrics(ctx context.Context) ([]StateMetrics, error) {
	var metrics []StateMetrics
	for _, t := range tc {
		provider, ok := t.(StateMetricsProvider)
		if !ok {
			continue
		}
		m, hasState, err := provider.StateMetrics(ctx)
		if err != nil {
			return nil, err
		}
		if hasState {
			metrics = append(metrics, m)
		}
	}
	return metrics, nil
}

// TransformMetrics collects domain-specific metrics from transforms that
// implement TransformMetricsProvider.
func (tc TransformChain) TransformMetrics() []TransformMetrics {
	var metrics []TransformMetrics
	for _, t := range tc {
		provider, ok := t.(TransformMetricsProvider)
		if !ok {
			continue
		}
		m := provider.TransformMetrics()
		if m.Transform == "" {
			m.Transform = t.Name()
		}
		if len(m.Counters) > 0 {
			metrics = append(metrics, m)
		}
	}
	return metrics
}

// TransformCloser is an optional interface for transforms that spawn
// background goroutines or hold resources needing cleanup.
type TransformCloser interface {
	Close() error
}

// CloseChain calls Close on any transform in the chain that implements TransformCloser.
// This prevents goroutine leaks on pipeline stop/restart.
func (tc TransformChain) CloseChain() {
	_ = tc.CloseChainWithError()
}

// CloseChainWithError preserves resource failures for lifecycle callers while
// retaining the legacy CloseChain method for SDK compatibility.
func (tc TransformChain) CloseChainWithError() error {
	var failures []error
	for _, t := range tc {
		if c, ok := t.(TransformCloser); ok {
			failures = append(failures, c.Close())
		}
	}
	return errors.Join(failures...)
}

func (tc TransformChain) Name() string {
	return "chain"
}

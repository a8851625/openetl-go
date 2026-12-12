package telemetry

import (
	"encoding/json"
	"fmt"
	"github.com/a8851625/openetl-go/internal/etl/resourcebudget"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

type Counter struct {
	value int64
}

func (c *Counter) Inc()         { atomic.AddInt64(&c.value, 1) }
func (c *Counter) Add(n int64)  { atomic.AddInt64(&c.value, n) }
func (c *Counter) Value() int64 { return atomic.LoadInt64(&c.value) }
func (c *Counter) Reset()       { atomic.StoreInt64(&c.value, 0) }

type MetricsRegistry struct {
	mu       sync.RWMutex
	counters map[string]*Counter
}

var DefaultRegistry = &MetricsRegistry{counters: map[string]*Counter{}}

func (r *MetricsRegistry) Counter(name string) *Counter {
	r.mu.RLock()
	if c, ok := r.counters[name]; ok {
		r.mu.RUnlock()
		return c
	}
	r.mu.RUnlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	if c, ok := r.counters[name]; ok {
		return c
	}
	c := &Counter{}
	r.counters[name] = c
	return c
}

func (r *MetricsRegistry) Snapshot() map[string]int64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	snap := map[string]int64{}
	for name, c := range r.counters {
		snap[name] = c.Value()
	}
	return snap
}

func (r *MetricsRegistry) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(r.Snapshot())
}

type PipelineMetrics struct {
	ShardGeneration          int64                    `json:"shard_generation"`
	UnavailableShards        int                      `json:"unavailable_shards"`
	UnavailableShardRatio    float64                  `json:"unavailable_shard_ratio"`
	MaxUnavailableShardRatio float64                  `json:"max_unavailable_shard_ratio"`
	ShardThresholdExceeded   bool                     `json:"shard_threshold_exceeded"`
	ShardDrainTimedOut       bool                     `json:"shard_drain_timed_out"`
	ResourceBudget           *resourcebudget.Snapshot `json:"resource_budget,omitempty"`
	ID                       string                   `json:"id,omitempty"`
	Name                     string                   `json:"name"`
	Status                   string                   `json:"status"`
	RecordsRead              int64                    `json:"records_read"`
	RecordsWritten           int64                    `json:"records_written"`
	RecordsFailed            int64                    `json:"records_failed"`
	RecordsDLQ               int64                    `json:"records_dlq"`
	// DLQFileCount is the current DLQ backlog. -1 means the count query failed
	// and the value is unknown; it must not be rendered as an empty backlog.
	DLQFileCount          int        `json:"dlq_file_count"`
	DLQReplayCount        int64      `json:"dlq_replay_count"`
	DLQDeleteCount        int64      `json:"dlq_delete_count"`
	LastError             string     `json:"last_error,omitempty"`
	LastErrorCode         string     `json:"last_error_code,omitempty"`
	LastErrorRemediation  string     `json:"last_error_remediation,omitempty"`
	LastCheckpoint        time.Time  `json:"last_checkpoint"`
	CheckpointAgeSeconds  int64      `json:"checkpoint_age_seconds"`
	CheckpointFencedTotal int64      `json:"checkpoint_fenced_total"`
	SourceReadLatencyMs   float64    `json:"source_read_latency_ms"`
	SinkWriteLatencyMs    float64    `json:"sink_write_latency_ms"`
	LastBatchSize         int        `json:"last_batch_size"`
	AvgBatchSize          int64      `json:"avg_batch_size"`
	BatchCount            int64      `json:"batch_count"`
	CDCLagMs              int64      `json:"cdc_lag_ms,omitempty"`
	BackpressureDepth     int        `json:"backpressure_depth"`
	BackpressureCapacity  int        `json:"backpressure_capacity"`
	StartedAt             *time.Time `json:"started_at,omitempty"`
	Uptime                string     `json:"uptime"`
	// CircuitBreakerState: 0=closed, 1=open, 2=half_open
	CircuitBreakerState int `json:"circuit_breaker_state"`
	// Derived business health (healthy/degraded/failed/…); mirrors UI rules.
	Health           string           `json:"health,omitempty"`
	HealthThresholds HealthThresholds `json:"health_thresholds"`
	// Per-sink metrics: sink name → metrics snapshot
	SinkMetrics []SinkMetric `json:"sink_metrics,omitempty"`
	// Per-stateful-node metrics: node id → durable state size/freshness.
	StateMetrics []StateMetric `json:"state_metrics,omitempty"`
	// Per-transform domain counters, e.g. join hit/miss.
	TransformMetrics []TransformMetric `json:"transform_metrics,omitempty"`
}

// SinkMetric provides per-sink write metrics for Prometheus exposure.
type SinkMetric struct {
	SinkName     string  `json:"sink_name"`
	RowsWritten  int64   `json:"rows_written"`
	BatchesSent  int64   `json:"batches_sent"`
	WriteLatency float64 `json:"write_latency_ms"`
	Errors       int64   `json:"errors"`
}

type StateMetric struct {
	Node      string    `json:"node"`
	Keys      int       `json:"keys"`
	Bytes     int64     `json:"bytes"`
	UpdatedAt time.Time `json:"updated_at,omitempty"`
}

type TransformMetric struct {
	Node      string           `json:"node"`
	Transform string           `json:"transform"`
	Counters  map[string]int64 `json:"counters"`
}

func MetricsHandler(getMetrics func() []PipelineMetrics) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		metrics := getMetrics()
		// Ensure empty result serializes as [] not null — the frontend calls
		// .find()/.map() on `pipelines` and a JSON null crashes the SPA
		// ("Cannot read properties of null (reading 'find')").
		if metrics == nil {
			metrics = []PipelineMetrics{}
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"pipelines": metrics,
			"timestamp": time.Now(),
		})
	}
}

func HealthHandler(getStatus func() map[string]string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		status := getStatus()
		w.Header().Set("Content-Type", "application/json")
		if status["timestamp"] == "" {
			status["timestamp"] = time.Now().UTC().Format(time.RFC3339)
		}

		// Load balancers / compose probes treat non-ok as 503. Degraded still
		// means the process is up but business health is not fully green.
		overall := status["status"]
		if overall != HealthOK && overall != "" {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		json.NewEncoder(w).Encode(status)
	}
}

func PrometheusHandler(getMetrics func() []PipelineMetrics, resources ...func() ResourceMetrics) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		if len(resources) > 0 && resources[0] != nil {
			writeResourceMetrics(w, resources[0]())
		}
		w.Write([]byte(`# HELP etl_records_read_total Total records read from sources.
# TYPE etl_records_read_total counter
# HELP etl_records_written_total Total records written to sinks.
# TYPE etl_records_written_total counter
# HELP etl_records_failed_total Total records that failed to write.
# TYPE etl_records_failed_total counter
# HELP etl_records_dlq_total Total records sent to dead-letter queue.
# TYPE etl_records_dlq_total counter
# HELP etl_dlq_file_count Current dead-letter backlog (rows in the DLQ). This is the authoritative backlog gauge; -1 means the count could not be read.
# TYPE etl_dlq_file_count gauge
# HELP etl_dlq_replay_total Number of DLQ records replayed.
# TYPE etl_dlq_replay_total counter
# HELP etl_dlq_delete_total Number of DLQ records deleted.
# TYPE etl_dlq_delete_total counter
# HELP etl_checkpoint_age_seconds Age of the last committed checkpoint.
# TYPE etl_checkpoint_age_seconds gauge
# HELP etl_checkpoint_fenced_total Checkpoint writes rejected because their pipeline generation was stale.
# TYPE etl_checkpoint_fenced_total counter
# HELP etl_source_read_latency_ms Source read latency in milliseconds (average).
# TYPE etl_source_read_latency_ms gauge
# HELP etl_source_read_latency_ms_sum Cumulative source read latency in milliseconds.
# TYPE etl_source_read_latency_ms_sum counter
# HELP etl_source_read_latency_ms_count Number of source read latency samples.
# TYPE etl_source_read_latency_ms_count counter
# HELP etl_sink_write_latency_ms Sink write latency in milliseconds (average).
# TYPE etl_sink_write_latency_ms gauge
# HELP etl_sink_write_latency_ms_sum Cumulative sink write latency in milliseconds.
# TYPE etl_sink_write_latency_ms_sum counter
# HELP etl_sink_write_latency_ms_count Number of sink write latency samples.
# TYPE etl_sink_write_latency_ms_count counter
# HELP etl_last_batch_size Size of the most recent batch.
# TYPE etl_last_batch_size gauge
# HELP etl_avg_batch_size Average batch size.
# TYPE etl_avg_batch_size gauge
# HELP etl_batch_count_total Total number of batches processed.
# TYPE etl_batch_count_total counter
# HELP etl_cdc_lag_ms CDC replication lag in milliseconds.
# TYPE etl_cdc_lag_ms gauge
# HELP etl_backpressure_depth Number of records currently buffered in the backpressure channel.
# TYPE etl_backpressure_depth gauge
# HELP etl_backpressure_capacity Total capacity of the backpressure channel.
# TYPE etl_backpressure_capacity gauge
# HELP etl_circuit_breaker_state Circuit breaker state (0=closed, 1=open, 2=half_open).
# TYPE etl_circuit_breaker_state gauge
# HELP etl_unavailable_shards Actual failed shards in the current generation.
# TYPE etl_unavailable_shards gauge
# HELP etl_unavailable_shard_ratio Current failed shard ratio.
# TYPE etl_unavailable_shard_ratio gauge
# HELP etl_max_unavailable_shard_ratio Configured maximum unavailable ratio.
# TYPE etl_max_unavailable_shard_ratio gauge
# HELP etl_shard_threshold_exceeded Current shard threshold has been exceeded.
# TYPE etl_shard_threshold_exceeded gauge
# HELP etl_shard_drain_timed_out Threshold drain remains active after its wait budget.
# TYPE etl_shard_drain_timed_out gauge
# HELP etl_sink_rows_written_total Total rows written per sink.
# TYPE etl_sink_rows_written_total counter
# HELP etl_sink_batches_sent_total Total batches sent per sink.
# TYPE etl_sink_batches_sent_total counter
# HELP etl_sink_write_latency_ms_per_sink Sink write latency per sink in milliseconds (average).
# TYPE etl_sink_write_latency_ms_per_sink gauge
# HELP etl_state_keys Number of persisted state keys per pipeline node.
# TYPE etl_state_keys gauge
# HELP etl_state_bytes Bytes of persisted state per pipeline node.
# TYPE etl_state_bytes gauge
# HELP etl_state_updated_timestamp_seconds Unix timestamp of the latest persisted state update per pipeline node.
# TYPE etl_state_updated_timestamp_seconds gauge
# HELP etl_transform_metric_total Transform-specific counters by pipeline node.
# TYPE etl_transform_metric_total counter
# HELP etl_alert_dropped_total Alerts dropped because the internal queue was full.
# TYPE etl_alert_dropped_total counter
# HELP etl_dlq_evicted_total Dead-letter rows deleted by retention (TTL or max-count) without being replayed.
# TYPE etl_dlq_evicted_total counter
# HELP etl_pipeline_health Pipeline health (1=healthy, 0=not healthy display state).
# TYPE etl_pipeline_health gauge
`))
		writePipelineResourceHeaders(w)
		for _, m := range getMetrics() {
			p := EscapePrometheusLabel(m.Name)
			fmt.Fprintf(w, "etl_records_read_total{pipeline=\"%s\"} %d\n", p, m.RecordsRead)
			fmt.Fprintf(w, "etl_records_written_total{pipeline=\"%s\"} %d\n", p, m.RecordsWritten)
			fmt.Fprintf(w, "etl_records_failed_total{pipeline=\"%s\"} %d\n", p, m.RecordsFailed)
			fmt.Fprintf(w, "etl_records_dlq_total{pipeline=\"%s\"} %d\n", p, m.RecordsDLQ)
			if m.DLQFileCount >= 0 {
				fmt.Fprintf(w, "etl_dlq_file_count{pipeline=\"%s\"} %d\n", p, m.DLQFileCount)
			}
			fmt.Fprintf(w, "etl_dlq_replay_total{pipeline=\"%s\"} %d\n", p, m.DLQReplayCount)
			fmt.Fprintf(w, "etl_dlq_delete_total{pipeline=\"%s\"} %d\n", p, m.DLQDeleteCount)
			fmt.Fprintf(w, "etl_checkpoint_age_seconds{pipeline=\"%s\"} %d\n", p, m.CheckpointAgeSeconds)
			fmt.Fprintf(w, "etl_checkpoint_fenced_total{pipeline=\"%s\"} %d\n", p, m.CheckpointFencedTotal)
			fmt.Fprintf(w, "etl_source_read_latency_ms{pipeline=\"%s\"} %.2f\n", p, m.SourceReadLatencyMs)
			fmt.Fprintf(w, "etl_sink_write_latency_ms{pipeline=\"%s\"} %.2f\n", p, m.SinkWriteLatencyMs)
			writePipelineResourceMetrics(w, p, EscapePrometheusLabel(m.ID), m.ResourceBudget)
			fmt.Fprintf(w, "etl_last_batch_size{pipeline=\"%s\"} %d\n", p, m.LastBatchSize)
			fmt.Fprintf(w, "etl_avg_batch_size{pipeline=\"%s\"} %d\n", p, m.AvgBatchSize)
			fmt.Fprintf(w, "etl_batch_count_total{pipeline=\"%s\"} %d\n", p, m.BatchCount)
			if m.CDCLagMs > 0 {
				fmt.Fprintf(w, "etl_cdc_lag_ms{pipeline=\"%s\"} %d\n", p, m.CDCLagMs)
			}
			fmt.Fprintf(w, "etl_backpressure_depth{pipeline=\"%s\"} %d\n", p, m.BackpressureDepth)
			fmt.Fprintf(w, "etl_backpressure_capacity{pipeline=\"%s\"} %d\n", p, m.BackpressureCapacity)
			fmt.Fprintf(w, "etl_circuit_breaker_state{pipeline=\"%s\"} %d\n", p, m.CircuitBreakerState)
			fmt.Fprintf(w, "etl_unavailable_shards{pipeline=\"%s\"} %d\n", p, m.UnavailableShards)
			fmt.Fprintf(w, "etl_unavailable_shard_ratio{pipeline=\"%s\"} %g\n", p, m.UnavailableShardRatio)
			fmt.Fprintf(w, "etl_max_unavailable_shard_ratio{pipeline=\"%s\"} %g\n", p, m.MaxUnavailableShardRatio)
			thresholdExceeded := 0
			if m.ShardThresholdExceeded {
				thresholdExceeded = 1
			}
			fmt.Fprintf(w, "etl_shard_threshold_exceeded{pipeline=\"%s\"} %d\n", p, thresholdExceeded)
			drainTimedOut := 0
			if m.ShardDrainTimedOut {
				drainTimedOut = 1
			}
			fmt.Fprintf(w, "etl_shard_drain_timed_out{pipeline=\"%s\"} %d\n", p, drainTimedOut)
			health := DerivePipelineHealth(PipelineHealthInput{
				UnavailableShards:      m.UnavailableShards,
				ShardThresholdExceeded: m.ShardThresholdExceeded,
				Status:                 m.Status,
				RecordsFailed:          m.RecordsFailed,
				RecordsDLQ:             m.RecordsDLQ,
				DLQFileCount:           m.DLQFileCount,
				LastError:              m.LastError,
				CheckpointAgeSeconds:   m.CheckpointAgeSeconds,
				CDCLagMs:               m.CDCLagMs,
				SourceReadLatencyMs:    m.SourceReadLatencyMs,
				SinkWriteLatencyMs:     m.SinkWriteLatencyMs,
				CircuitBreakerState:    m.CircuitBreakerState,
			}, DefaultHealthThresholds())
			healthyVal := 0
			if health == PipelineHealthy {
				healthyVal = 1
			}
			fmt.Fprintf(w, "etl_pipeline_health{pipeline=\"%s\",health=\"%s\"} %d\n", p, EscapePrometheusLabel(string(health)), healthyVal)
			// Per-sink metrics
			for _, sm := range m.SinkMetrics {
				sink := EscapePrometheusLabel(sm.SinkName)
				fmt.Fprintf(w, "etl_sink_rows_written_total{pipeline=\"%s\",sink=\"%s\"} %d\n", p, sink, sm.RowsWritten)
				fmt.Fprintf(w, "etl_sink_batches_sent_total{pipeline=\"%s\",sink=\"%s\"} %d\n", p, sink, sm.BatchesSent)
				fmt.Fprintf(w, "etl_sink_write_latency_ms_per_sink{pipeline=\"%s\",sink=\"%s\"} %.2f\n", p, sink, sm.WriteLatency)
			}
			for _, sm := range m.StateMetrics {
				node := EscapePrometheusLabel(sm.Node)
				fmt.Fprintf(w, "etl_state_keys{pipeline=\"%s\",node=\"%s\"} %d\n", p, node, sm.Keys)
				fmt.Fprintf(w, "etl_state_bytes{pipeline=\"%s\",node=\"%s\"} %d\n", p, node, sm.Bytes)
				if !sm.UpdatedAt.IsZero() {
					fmt.Fprintf(w, "etl_state_updated_timestamp_seconds{pipeline=\"%s\",node=\"%s\"} %d\n", p, node, sm.UpdatedAt.Unix())
				}
			}
			for _, tm := range m.TransformMetrics {
				node := EscapePrometheusLabel(tm.Node)
				tr := EscapePrometheusLabel(tm.Transform)
				for metric, value := range tm.Counters {
					fmt.Fprintf(w, "etl_transform_metric_total{pipeline=\"%s\",node=\"%s\",transform=\"%s\",metric=\"%s\"} %d\n",
						p, node, tr, EscapePrometheusLabel(metric), value)
				}
			}
		}
		// Global process counters that are not per-pipeline.
		fmt.Fprintf(w, "etl_alert_dropped_total %d\n", DefaultRegistry.Counter("alert_dropped_total").Value())
		fmt.Fprintf(w, "etl_dlq_evicted_total %d\n", DefaultRegistry.Counter("dlq_evicted_total").Value())
	}
}

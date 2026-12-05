package telemetry

import (
	"fmt"
	"io"

	"github.com/a8851625/openetl-go/internal/etl/diagnostics"
	"github.com/a8851625/openetl-go/internal/etl/resourcebudget"
)

type ResourceMetrics struct {
	Diagnostics    diagnostics.Snapshot             `json:"diagnostics"`
	Admission      resourcebudget.AdmissionSnapshot `json:"admission"`
	HeapAllocBytes uint64                           `json:"process_heap_alloc_bytes"`
	HeapSysBytes   uint64                           `json:"process_heap_sys_bytes"`
}

func writeResourceMetrics(w io.Writer, metrics ResourceMetrics) {
	writeDiagnosticMetrics(w, metrics.Diagnostics)
	for _, item := range []struct {
		name  string
		value uint64
		kind  string
	}{
		{"etl_resource_active_pipelines", uint64(metrics.Admission.Active), "gauge"},
		{"etl_resource_max_running_pipelines", uint64(metrics.Admission.Limit), "gauge"},
		{"etl_resource_admission_waiting_pipelines", uint64(metrics.Admission.Waiting), "gauge"},
		{"etl_resource_admission_rejected_total", uint64(metrics.Admission.RejectedTotal), "counter"},
		{"etl_process_heap_alloc_bytes", metrics.HeapAllocBytes, "gauge"},
		{"etl_process_heap_sys_bytes", metrics.HeapSysBytes, "gauge"},
	} {
		fmt.Fprintf(w, "# TYPE %s %s\n%s %d\n", item.name, item.kind, item.name, item.value)
	}
}

func writePipelineResourceMetrics(w io.Writer, label, id string, snapshot *resourcebudget.Snapshot) {
	if snapshot == nil {
		return
	}
	for _, item := range []struct {
		name  string
		value int64
	}{
		{"etl_inflight_records", snapshot.InFlightRecords},
		{"etl_inflight_bytes", snapshot.InFlightBytes},
		{"etl_inflight_records_high_water", snapshot.HighWaterRecords},
		{"etl_inflight_bytes_high_water", snapshot.HighWaterBytes},
		{"etl_backpressure_waiters", snapshot.Waiters},
		{"etl_backpressure_wait_count", snapshot.WaitCount},
		{"etl_backpressure_wait_nanoseconds", snapshot.WaitNanos},
		{"etl_resource_rejected_total", snapshot.Rejected},
		{"etl_max_inflight_records", snapshot.Limits.MaxInFlightRecords},
		{"etl_max_inflight_bytes", snapshot.Limits.MaxInFlightBytes},
		{"etl_max_batch_records", int64(snapshot.Limits.MaxBatchRecords)},
		{"etl_max_batch_bytes", snapshot.Limits.MaxBatchBytes},
	} {
		fmt.Fprintf(w, "%s{pipeline=\"%s\",pipeline_id=\"%s\"} %d\n", item.name, label, id, item.value)
	}
}

func writePipelineResourceHeaders(w io.Writer) {
	for _, name := range []string{"etl_inflight_records", "etl_inflight_bytes", "etl_inflight_records_high_water", "etl_inflight_bytes_high_water", "etl_backpressure_waiters", "etl_max_inflight_records", "etl_max_inflight_bytes", "etl_max_batch_records", "etl_max_batch_bytes"} {
		fmt.Fprintf(w, "# TYPE %s gauge\n", name)
	}
	for _, name := range []string{"etl_backpressure_wait_count", "etl_backpressure_wait_nanoseconds", "etl_resource_rejected_total"} {
		fmt.Fprintf(w, "# TYPE %s counter\n", name)
	}
}

func writeDiagnosticMetrics(w io.Writer, s diagnostics.Snapshot) {
	for _, m := range []struct {
		name  string
		value uint64
		kind  string
	}{
		{"etl_diagnostic_enqueued_total", s.Enqueued, "counter"}, {"etl_diagnostic_saved_total", s.Saved, "counter"}, {"etl_diagnostic_sampled_out_total", s.Sampled, "counter"}, {"etl_diagnostic_dropped_total", s.Dropped, "counter"}, {"etl_diagnostic_invalid_total", s.Invalid, "counter"}, {"etl_diagnostic_save_failed_total", s.SaveFailed, "counter"}, {"etl_diagnostic_purge_failed_total", s.PurgeFailed, "counter"}, {"etl_diagnostic_queue", uint64(s.Queue), "gauge"}, {"etl_diagnostic_queue_capacity", uint64(s.Capacity), "gauge"},
	} {
		fmt.Fprintf(w, "# TYPE %s %s\n%s %d\n", m.name, m.kind, m.name, m.value)
	}
	fmt.Fprintln(w, "# TYPE etl_diagnostic_events_total counter")
	for _, kind := range diagnostics.Kinds {
		fmt.Fprintf(w, "etl_diagnostic_events_total{kind=%q} %d\n", kind, s.ByKind[kind])
	}
}

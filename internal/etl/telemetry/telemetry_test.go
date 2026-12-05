package telemetry

import (
	"github.com/a8851625/openetl-go/internal/etl/resourcebudget"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestPrometheusHandlerEmitsStateMetrics(t *testing.T) {
	updatedAt := time.Unix(1700000000, 0)
	handler := PrometheusHandler(func() []PipelineMetrics {
		return []PipelineMetrics{{
			Name: "orders-wide",
			StateMetrics: []StateMetric{{
				Node:      "window-orders",
				Keys:      7,
				Bytes:     512,
				UpdatedAt: updatedAt,
			}},
			TransformMetrics: []TransformMetric{{
				Node:      "join-orders",
				Transform: "join",
				Counters:  map[string]int64{"hit": 3},
			}},
		}}
	})

	req := httptest.NewRequest("GET", "/metrics", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	body := rec.Body.String()

	for _, want := range []string{
		`etl_state_keys{pipeline="orders-wide",node="window-orders"} 7`,
		`etl_state_bytes{pipeline="orders-wide",node="window-orders"} 512`,
		`etl_state_updated_timestamp_seconds{pipeline="orders-wide",node="window-orders"} 1700000000`,
		`etl_transform_metric_total{pipeline="orders-wide",node="join-orders",transform="join",metric="hit"} 3`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics output missing %q\n%s", want, body)
		}
	}
}

func TestPrometheusResourceBudgetsAndAdmission(t *testing.T) {
	snapshot := resourcebudget.Snapshot{InFlightRecords: 2, InFlightBytes: 900, WaitCount: 3, Waiters: 1, Limits: resourcebudget.Limits{MaxInFlightRecords: 2, MaxInFlightBytes: 1024, MaxBatchRecords: 1, MaxBatchBytes: 512}}
	recorder := httptest.NewRecorder()
	PrometheusHandler(func() []PipelineMetrics {
		return []PipelineMetrics{{Name: "same-name", ID: "instance-1", ResourceBudget: &snapshot}, {Name: "same-name", ID: "instance-2", ResourceBudget: &snapshot}}
	}, func() ResourceMetrics {
		return ResourceMetrics{Admission: resourcebudget.AdmissionSnapshot{Active: 1, Limit: 1, RejectedTotal: 2, Waiting: 1}, HeapAllocBytes: 1000}
	})(recorder, httptest.NewRequest("GET", "/metrics", nil))
	body := recorder.Body.String()
	for _, want := range []string{`etl_inflight_records{pipeline="same-name",pipeline_id="instance-1"} 2`, `etl_inflight_records{pipeline="same-name",pipeline_id="instance-2"} 2`, `etl_resource_admission_rejected_total 2`, `etl_process_heap_alloc_bytes 1000`} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing %s", want)
		}
	}
	if strings.Count(body, "# TYPE etl_inflight_records gauge") != 1 {
		t.Fatal("duplicated metric descriptors")
	}
}

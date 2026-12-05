package server

import (
	"encoding/json"
	"net/http"
	"runtime"

	"github.com/a8851625/openetl-go/internal/etl/telemetry"
)

func (s *Server) resourceMetrics() telemetry.ResourceMetrics {
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	return telemetry.ResourceMetrics{Diagnostics: s.diagnostics.Snapshot(), Admission: s.admissions.Snapshot(), HeapAllocBytes: memory.HeapAlloc, HeapSysBytes: memory.HeapSys}
}
func (s *Server) handleResources(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.resourceMetrics())
}
func (s *Server) admissionHealth() telemetry.ComponentHealth {
	snapshot := s.admissions.Snapshot()
	if snapshot.Waiting > 0 {
		return telemetry.ComponentHealth{Name: "resource_admission", Status: telemetry.HealthDegraded, Level: telemetry.HealthDegraded, Detail: "Pipeline start requests are waiting for the configured running-pipeline budget; retry after capacity becomes available."}
	}
	return telemetry.ComponentHealth{Name: "resource_admission", Status: telemetry.HealthOK, Level: telemetry.HealthOK}
}

package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/diagnostics"
	"github.com/a8851625/openetl-go/internal/etl/storage"
	"github.com/a8851625/openetl-go/internal/etl/telemetry"
	"github.com/google/uuid"
)

func diagnosticConfig(ctx context.Context) (diagnostics.Config, error) {
	c := diagnostics.DefaultConfig()
	var err error
	c.Retention, err = time.ParseDuration(configString(ctx, "ETL_DIAGNOSTICS_RETENTION", "etl.diagnostics.retention", "24h"))
	if err != nil {
		return c, fmt.Errorf("invalid diagnostic retention")
	}
	for _, v := range []struct {
		env, key, def string
		target        *int
	}{
		{"ETL_DIAGNOSTICS_MAX_ROWS", "etl.diagnostics.maxRows", "10000", &c.MaxRows},
		{"ETL_DIAGNOSTICS_QUEUE_SIZE", "etl.diagnostics.queueSize", "256", &c.QueueSize},
		{"ETL_DIAGNOSTICS_SAMPLE_EVERY", "etl.diagnostics.sampleEvery", "10", &c.SampleEvery},
	} {
		*v.target, err = strconv.Atoi(configString(ctx, v.env, v.key, v.def))
		if err != nil {
			return c, fmt.Errorf("invalid diagnostic configuration %s", v.env)
		}
	}
	return c, c.Validate()
}

func (s *Server) diagnosticBinding(id string) *diagnostics.Binding {
	if v, ok := s.diagnosticRuns.Load(id); ok {
		return v.(*diagnostics.Binding)
	}
	return s.diagnostics.Bind(id, 0)
}
func (s *Server) diagnosticHealth() telemetry.ComponentHealth {
	h := telemetry.ComponentHealth{Name: "diagnostics", Status: telemetry.HealthOK, Level: telemetry.HealthOK}
	if s.diagnostics != nil && s.diagnostics.Snapshot().Degraded {
		h.Status = telemetry.HealthDegraded
		h.Level = telemetry.HealthDegraded
		h.Detail = "Diagnostic events are incomplete; inspect queue/drop/save/purge counters. Business delivery boundaries are unchanged."
	}
	return h
}
func (s *Server) handleDiagnosticEvents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	id := r.URL.Query().Get("pipeline_id")
	_, err := uuid.Parse(id)
	after := int64(0)
	limit := 100
	if raw := r.URL.Query().Get("after"); raw != "" {
		after, err = strconv.ParseInt(raw, 10, 64)
		if err != nil {
			after = -1
		}
	}
	if raw := r.URL.Query().Get("limit"); raw != "" {
		limit, err = strconv.Atoi(raw)
		if err != nil {
			limit = 0
		}
	}
	if _, err = uuid.Parse(id); err != nil || len(id) != 36 || after < 0 || limit < 1 || limit > 1000 {
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(map[string]any{"error": "pipeline_id UUID, after>=0 and limit 1..1000 required"})
		return
	}
	items, err := s.diagnostics.List(r.Context(), id, after, limit)
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		json.NewEncoder(w).Encode(map[string]any{"code": "diagnostics_unavailable", "error": "Diagnostic storage query failed"})
		return
	}
	next := after
	if len(items) > 0 {
		next = items[len(items)-1].ID
	}
	json.NewEncoder(w).Encode(map[string]any{"items": items, "next_after": next, "has_more": len(items) == limit, "best_effort": true, "observer": s.diagnostics.Snapshot(), "retention_seconds": s.diagnostics.Config().Retention.Seconds(), "max_rows_per_pipeline": s.diagnostics.Config().MaxRows, "sample_every": s.diagnostics.Config().SampleEvery})
}

func replayDiagnosticLink(pipeline string, item storage.DeadLetter) string {
	hash := item.RecordHash
	if hash == "" {
		hash, _ = storage.RecordHash(item.Record)
	}
	return diagnostics.Link(pipeline, hash)
}

type replayDiagnosticKey struct{}

func (s *Server) replayDiagnosticBinding(ctx context.Context, id string) *diagnostics.Binding {
	if b, ok := ctx.Value(replayDiagnosticKey{}).(*diagnostics.Binding); ok {
		return b
	}
	return s.diagnostics.Bind(id, 0)
}
func (s *Server) emitReplayDiagnostic(ctx context.Context, item storage.DeadLetter, kind, outcome, code string, attempt int) {
	s.replayDiagnosticBinding(ctx, item.JobName).Emit(ctx, kind, outcome, code, 1, attempt, "", replayDiagnosticLink(item.JobName, item), "")
}

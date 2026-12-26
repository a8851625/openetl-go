package server

import (
	"encoding/json"
	"net/http"
	"strconv"

	"github.com/a8851625/openetl-go/internal/etl/diagnostics"
	"github.com/a8851625/openetl-go/internal/etl/storage"
)

const recoveryInspectionLimit = 500
const diagnosticInspectionLimit = 1000

type runRecoveryLinks struct {
	PipelineID        string                   `json:"pipeline_id"`
	RunID             string                   `json:"run_id"`
	Events            []*storage.RecoveryEvent `json:"events"`
	Diagnostics       []*diagnostics.Event     `json:"diagnostics"`
	Method            string                   `json:"method"`
	Reason            string                   `json:"reason"`
	BestEffort        bool                     `json:"best_effort"`
	DiagnosticsLimit  int                      `json:"diagnostics_limit"`
	RecoveryLimit     int                      `json:"recovery_limit"`
	DiagnosticsMore   bool                     `json:"diagnostics_has_more"`
	RecoveryMore      bool                     `json:"recovery_has_more"`
	UnmatchedCaptures bool                     `json:"unmatched_captures"`
}

// The link is emitted only after the adapter receives the committed recovery
// UUID. Neither repeated record hashes, time proximity nor error text is used.
func (s *Server) handleRunRecovery(w http.ResponseWriter, r *http.Request, id string) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	query := r.URL.Query()
	raw := query.Get("run_id")
	runID, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || runID <= 0 || strconv.FormatInt(runID, 10) != raw || len(query) != 1 || len(query["run_id"]) != 1 {
		writeSubmissionFailure(w, 400, "invalid_run_identity", "one positive decimal run_id is required")
		return
	}
	runs, err := s.store.ListRunHistory(r.Context(), id, 20)
	if err != nil {
		writeSubmissionFailure(w, 503, "history_unavailable", "cannot read retained run history")
		return
	}
	found := false
	for _, run := range runs {
		found = found || run.ID == runID
	}
	if !found {
		writeSubmissionFailure(w, 404, "run_not_retained", "run is not in this pipeline's latest 20 retained rows")
		return
	}
	recovery, ok := s.recoveryStore()
	if !ok || s.diagnostics == nil {
		writeSubmissionFailure(w, 503, "recovery_association_unavailable", "cannot read recovery association")
		return
	}
	items, err := s.diagnostics.List(r.Context(), id, 0, diagnosticInspectionLimit)
	if err != nil {
		writeSubmissionFailure(w, 503, "diagnostics_unavailable", "cannot read retained diagnostics")
		return
	}
	events, err := recovery.ListRecoveryEvents(r.Context(), storage.RecoveryFilter{PipelineID: id, Limit: recoveryInspectionLimit})
	if err != nil {
		writeSubmissionFailure(w, 503, "recovery_unavailable", "cannot read recovery records")
		return
	}
	out := runRecoveryLinks{PipelineID: id, RunID: raw, Events: []*storage.RecoveryEvent{}, Diagnostics: []*diagnostics.Event{},
		Method: "persisted_capture_identity", Reason: "capture_association_unknown", BestEffort: true,
		DiagnosticsLimit: diagnosticInspectionLimit, RecoveryLimit: recoveryInspectionLimit,
		DiagnosticsMore: len(items) == diagnosticInspectionLimit, RecoveryMore: len(events) == recoveryInspectionLimit}
	links := map[string]bool{}
	for _, item := range items {
		if item.PipelineID != id || item.RunHistoryID != runID {
			continue
		}
		out.Diagnostics = append(out.Diagnostics, item)
		if item.Kind == "recovery" && item.Outcome == "success" && item.LinkedID != "" {
			links[item.LinkedID] = true
		}
	}
	for _, event := range events {
		link := diagnostics.Link(id, event.ID)
		if event.PipelineID == id && links[link] {
			out.Events = append(out.Events, event)
			delete(links, link)
		}
	}
	out.UnmatchedCaptures = len(links) > 0
	if len(out.Events) > 0 {
		out.Reason = "retained_capture_links"
	}
	json.NewEncoder(w).Encode(out)
}

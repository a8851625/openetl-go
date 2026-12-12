package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/storage"
	"github.com/google/uuid"
)

func writeSubmissionFailure(w http.ResponseWriter, code int, reason, message string) {
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": message, "code": reason})
}

func (s *Server) submissionForRequest(w http.ResponseWriter, r *http.Request, key string, spec json.RawMessage) (*storage.SubmissionReceipt, bool) {
	id, err := uuid.Parse(key)
	if err != nil || id.Version() != 4 {
		writeSubmissionFailure(w, 400, "invalid_submission_key", "submission_key must be a UUID v4")
		return nil, true
	}
	decoder := json.NewDecoder(bytes.NewReader(spec))
	decoder.UseNumber()
	var normalized any
	if err := decoder.Decode(&normalized); err != nil {
		writeSubmissionFailure(w, 400, "invalid_spec", "invalid spec")
		return nil, true
	}
	canonical, err := json.Marshal(normalized)
	if err != nil {
		writeSubmissionFailure(w, 400, "invalid_spec", "invalid spec")
		return nil, true
	}
	now := time.Now().UTC()
	proposed := &storage.SubmissionReceipt{KeyHash: storage.SubmissionHash([]byte(id.String())), SpecHash: storage.SubmissionHash(canonical), CreatedAt: now, ExpiresAt: now.Add(7 * 24 * time.Hour)}
	existing, err := s.specStore.GetSubmission(r.Context(), proposed.KeyHash)
	if err != nil {
		writeSubmissionFailure(w, 503, "submission_unavailable", "cannot determine submission outcome; retry with the same key")
		return nil, true
	}
	if existing != nil {
		if !now.Before(existing.ExpiresAt) {
			s.writeSubmissionReceipt(w, r, existing, http.StatusGone)
			return nil, true
		}
		matches, matchErr := s.specStore.SubmissionMatches(existing, proposed.SpecHash)
		if matchErr != nil {
			writeSubmissionFailure(w, 503, "submission_unavailable", "saved submission comparison is unavailable; retain the key and inspect the original task")
			return nil, true
		}
		if !matches {
			writeSubmissionFailure(w, 409, "submission_conflict", storage.ErrSubmissionConflict.Error())
			return nil, true
		}
		s.writeSubmissionReceipt(w, r, existing, 200)
		return nil, true
	}
	return proposed, false
}

func (s *Server) persistCreatedSubmission(r *http.Request, id, name, specYAML string, receipt *storage.SubmissionReceipt) (*storage.SubmissionReceipt, bool, error) {
	if receipt == nil {
		return nil, false, s.specStore.SaveWithID(r.Context(), id, name, specYAML, "created")
	}
	receipt.PipelineID = id
	return s.specStore.SaveWithSubmission(r.Context(), id, name, specYAML, receipt)
}

func writeSubmissionSaveError(w http.ResponseWriter, err error) bool {
	if errors.Is(err, storage.ErrSubmissionConflict) {
		writeSubmissionFailure(w, 409, "submission_conflict", storage.ErrSubmissionConflict.Error())
		return true
	}
	if errors.Is(err, storage.ErrSubmissionExpired) {
		writeSubmissionFailure(w, 410, "submission_expired", storage.ErrSubmissionExpired.Error())
		return true
	}
	return false
}

func (s *Server) writeSubmissionReceipt(w http.ResponseWriter, r *http.Request, receipt *storage.SubmissionReceipt, status int) {
	row, err := s.store.GetPipeline(r.Context(), receipt.PipelineID)
	if err != nil {
		writeSubmissionFailure(w, 503, "submission_unavailable", "saved task state is unavailable; retry with the same key")
		return
	}
	if row != nil && row.ID != receipt.PipelineID {
		row = nil
	}
	if row == nil {
		status = http.StatusGone
	}
	body := map[string]any{"id": receipt.PipelineID, "replayed": true, "saved_at": receipt.CreatedAt, "expires_at": receipt.ExpiresAt}
	if row != nil {
		body["name"] = row.Name
		body["status"] = row.ObservedState
		body["generation"] = row.Generation
	}
	if status == http.StatusGone {
		body["code"] = "submission_expired_or_deleted"
		body["error"] = "original submission expired or task was deleted; inspect the original task before creating another"
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func (s *Server) handleSubmissionLookup(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var request struct {
		Key string `json:"submission_key"`
	}
	if json.NewDecoder(r.Body).Decode(&request) != nil {
		writeSubmissionFailure(w, 400, "invalid_body", "invalid body")
		return
	}
	id, err := uuid.Parse(request.Key)
	if err != nil || id.Version() != 4 {
		writeSubmissionFailure(w, 400, "invalid_submission_key", "submission_key must be a UUID v4")
		return
	}
	receipt, err := s.specStore.GetSubmission(r.Context(), storage.SubmissionHash([]byte(id.String())))
	if err != nil {
		writeSubmissionFailure(w, 503, "submission_unavailable", "cannot determine submission outcome; retry with the same key")
		return
	}
	if receipt == nil {
		writeSubmissionFailure(w, 404, "submission_not_found", "no committed submission receipt found")
		return
	}
	status := 200
	if !time.Now().Before(receipt.ExpiresAt) {
		status = 410
	}
	s.writeSubmissionReceipt(w, r, receipt, status)
}

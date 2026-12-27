package diagnostics

import (
	"context"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// Event deliberately has no free-form message/config/payload field.
// ID is the insertion cursor, not proof of business ordering or completeness.
type Event struct {
	ID             int64     `json:"id"`
	PipelineID     string    `json:"pipeline_id"`
	RunID          string    `json:"run_id"`
	RunHistoryID   int64     `json:"run_history_id,omitempty"`
	BatchID        string    `json:"batch_id,omitempty"`
	LinkedID       string    `json:"linked_id,omitempty"`
	Kind           string    `json:"kind"`
	Outcome        string    `json:"outcome"`
	Code           string    `json:"code,omitempty"`
	Records        int64     `json:"records"`
	Attempt        int       `json:"attempt,omitempty"`
	PositionSHA256 string    `json:"position_sha256,omitempty"`
	TargetSHA256   string    `json:"target_sha256,omitempty"`
	CreatedAt      time.Time `json:"created_at"`
}

var Kinds = []string{"start", "end", "pause", "resume", "stop", "checkpoint", "checkpoint_reset", "sink_ack", "sink_write", "retry", "dlq", "replay", "recovery"}

func ValidateEvent(e *Event) error {
	if e == nil {
		return fmt.Errorf("diagnostic event required")
	}
	for _, id := range []string{e.PipelineID, e.RunID} {
		if _, err := uuid.Parse(id); err != nil || len(id) != 36 {
			return fmt.Errorf("diagnostic identity must be UUID")
		}
	}
	if e.BatchID != "" {
		if _, err := uuid.Parse(e.BatchID); err != nil || len(e.BatchID) != 36 {
			return fmt.Errorf("diagnostic batch must be UUID")
		}
	}
	for _, hash := range []string{e.LinkedID, e.PositionSHA256, e.TargetSHA256} {
		if hash != "" {
			if len(hash) != 64 {
				return fmt.Errorf("diagnostic digest must be SHA256")
			}
			if b, err := hex.DecodeString(hash); err != nil || len(b) != 32 {
				return fmt.Errorf("diagnostic digest must be SHA256")
			}
		}
	}
	valid := false
	for _, kind := range Kinds {
		valid = valid || e.Kind == kind
	}
	if !valid {
		return fmt.Errorf("unsupported diagnostic kind")
	}
	if e.Outcome != "success" && e.Outcome != "failure" {
		return fmt.Errorf("unsupported diagnostic outcome")
	}
	switch e.Code {
	case "", "source_read_failed", "startup_failed", "sink_write_failed", "checkpoint_save_failed", "checkpoint_ack_failed", "dlq_persistence_failed", "replay_failed", "failed", "completed", "stopped", "paused", "running":
	default:
		return fmt.Errorf("unsupported diagnostic code")
	}
	if e.Records < 0 || e.Attempt < 0 || e.RunHistoryID < 0 || e.CreatedAt.IsZero() {
		return fmt.Errorf("invalid diagnostic counts/time")
	}
	return nil
}

type Store interface {
	WriteDiagnosticEvent(context.Context, *Event, time.Duration, int) error
	ListDiagnosticEvents(context.Context, string, int64, int, time.Time) ([]*Event, error)
	PurgeDiagnosticEvents(context.Context, time.Time, int) (int64, error)
	WriteDiagnosticEventFidelity(context.Context, *Event) error
}

package storage

import (
	"context"
	"encoding/json"
	"time"
)

// VerificationSummary is the latest bounded control-plane summary for one
// pipeline. Its payload must contain only counts, scope, methods and identity;
// callers must exclude business values, query errors, credentials and digests.
type VerificationSummary struct {
	PipelineID string          `json:"pipeline_id"`
	FinishedAt time.Time       `json:"finished_at"`
	Summary    json.RawMessage `json:"summary"`
}

type VerificationStore interface {
	GetVerification(context.Context, string) (*VerificationSummary, error)
	SaveVerification(context.Context, *VerificationSummary) (bool, error)
}

const MaxVerificationBytes = 256 << 10

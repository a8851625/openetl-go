package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/storage"
)

const verificationColumns = "pipeline_id,finished_at,summary_json"

func VerificationTableDDL() string {
	return `CREATE TABLE IF NOT EXISTS verification_summaries (
pipeline_id VARCHAR(128) PRIMARY KEY, finished_at VARCHAR(64) NOT NULL, summary_json TEXT NOT NULL
)`
}

func (s *Store) GetVerification(ctx context.Context, id string) (*storage.VerificationSummary, error) {
	if err := s.injectFailure("verification.read"); err != nil {
		return nil, err
	}
	query := "SELECT " + verificationColumns + " FROM verification_summaries WHERE pipeline_id=?"
	var row *sql.Row
	if tx := s.txFromContext(ctx); tx != nil {
		row = tx.QueryRowContext(ctx, s.dialect.Bind(query), id)
	} else {
		row = s.db.QueryRowContext(ctx, s.dialect.Bind(query), id)
	}
	v := new(storage.VerificationSummary)
	var payload string
	var finished string
	err := row.Scan(&v.PipelineID, &finished, &payload)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if len(payload) > storage.MaxVerificationBytes || !json.Valid([]byte(payload)) {
		return nil, fmt.Errorf("invalid stored verification summary")
	}
	v.Summary = json.RawMessage(payload)
	v.FinishedAt, err = time.Parse(time.RFC3339Nano, finished)
	if err != nil {
		return nil, fmt.Errorf("invalid verification finish time")
	}
	return v, nil
}

func (s *Store) SaveVerification(ctx context.Context, v *storage.VerificationSummary) (bool, error) {
	if v == nil || v.PipelineID == "" || v.FinishedAt.IsZero() || len(v.Summary) > storage.MaxVerificationBytes || !json.Valid(v.Summary) {
		return false, fmt.Errorf("invalid verification summary")
	}
	saved := false
	err := s.withReferenceGuard(ctx, func(txCtx context.Context) error {
		if err := s.injectFailure("verification.save"); err != nil {
			return err
		}
		old, err := s.GetVerification(txCtx, v.PipelineID)
		if err != nil {
			return err
		}
		if old != nil && !old.FinishedAt.Before(v.FinishedAt) {
			return nil
		}
		if _, err := s.exec(txCtx, "DELETE FROM verification_summaries WHERE pipeline_id=?", v.PipelineID); err != nil {
			return err
		}
		if err := s.WriteVerificationFidelity(txCtx, v); err != nil {
			return err
		}
		saved = true
		return nil
	})
	return saved && err == nil, err
}

func (s *Store) WriteVerificationFidelity(ctx context.Context, v *storage.VerificationSummary) error {
	if v == nil || len(v.Summary) > storage.MaxVerificationBytes || !json.Valid(v.Summary) {
		return fmt.Errorf("invalid verification summary")
	}
	return s.insertBackupRow(ctx, "verification_summaries", verificationColumns, v.PipelineID, v.FinishedAt.UTC().Format(time.RFC3339Nano), string(v.Summary))
}

package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/storage"
)

const submissionColumns = "key_hash,spec_hash,pipeline_id,created_at,expires_at"

func SubmissionTableDDL() string {
	return `CREATE TABLE IF NOT EXISTS submission_receipts (
key_hash CHAR(64) PRIMARY KEY, spec_hash TEXT NOT NULL,
pipeline_id VARCHAR(128) NOT NULL, created_at TIMESTAMP NOT NULL, expires_at TIMESTAMP NOT NULL
)`
}

func (s *Store) GetSubmission(ctx context.Context, keyHash string) (*storage.SubmissionReceipt, error) {
	if err := s.injectFailure("submission.read"); err != nil {
		return nil, err
	}
	query := "SELECT " + submissionColumns + " FROM submission_receipts WHERE key_hash=?"
	// Always use the write database: a stale replica must not report a committed submission missing.
	var row *sql.Row
	if tx := s.txFromContext(ctx); tx != nil {
		row = tx.QueryRowContext(ctx, s.dialect.Bind(query), keyHash)
	} else {
		row = s.db.QueryRowContext(ctx, s.dialect.Bind(query), keyHash)
	}
	r := new(storage.SubmissionReceipt)
	err := row.Scan(&r.KeyHash, &r.SpecHash, &r.PipelineID, &r.CreatedAt, &r.ExpiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return r, err
}

// The existing reference guard serializes the receipt/current/version commit across processes.
func (s *Store) SavePipelineWithSubmission(ctx context.Context, row *storage.PipelineRow, specYAML string, proposed *storage.SubmissionReceipt) (*storage.SubmissionReceipt, bool, error) {
	if row == nil || proposed == nil || len(proposed.KeyHash) != 64 || row.ID == "" || row.ID != proposed.PipelineID {
		return nil, false, fmt.Errorf("invalid submission receipt")
	}
	proposedDigest, err := storage.DecodeSubmissionDigest(proposed.SpecHash, s.referenceCipher.Load())
	if err != nil {
		return nil, false, err
	}
	var receipt *storage.SubmissionReceipt
	replayed := false
	err = s.withReferenceGuard(ctx, func(txCtx context.Context) error {
		existing, err := s.GetSubmission(txCtx, proposed.KeyHash)
		if err != nil {
			return err
		}
		if existing != nil {
			receipt, replayed = existing, true
			if !time.Now().Before(existing.ExpiresAt) {
				return storage.ErrSubmissionExpired
			}
			existingDigest, err := storage.DecodeSubmissionDigest(existing.SpecHash, s.referenceCipher.Load())
			if err != nil {
				return err
			}
			if existingDigest != proposedDigest {
				return storage.ErrSubmissionConflict
			}
			return nil
		}
		if err := s.savePipelineWithVersionOnce(txCtx, row, specYAML, false); err != nil {
			return err
		}
		if err := s.injectFailure("submission.save"); err != nil {
			return err
		}
		_, err = s.exec(txCtx, "INSERT INTO submission_receipts ("+submissionColumns+") VALUES (?,?,?,?,?)", proposed.KeyHash, proposed.SpecHash, proposed.PipelineID, proposed.CreatedAt, proposed.ExpiresAt)
		if err == nil {
			copy := *proposed
			receipt = &copy
		}
		return err
	})
	return receipt, replayed, err
}

func (s *Store) WriteSubmissionFidelity(ctx context.Context, r *storage.SubmissionReceipt) error {
	if r == nil || len(r.KeyHash) != 64 || (len(r.SpecHash) != 64 && !strings.HasPrefix(r.SpecHash, "enc:")) || r.PipelineID == "" || !r.ExpiresAt.After(r.CreatedAt) {
		return fmt.Errorf("invalid restored submission receipt")
	}
	return s.insertBackupRow(ctx, "submission_receipts", submissionColumns, r.KeyHash, r.SpecHash, r.PipelineID, r.CreatedAt, r.ExpiresAt)
}

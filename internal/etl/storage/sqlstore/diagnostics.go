package sqlstore

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/storage"
)

const diagnosticColumns = "id,pipeline_id,run_id,run_history_id,batch_id,linked_id,kind,outcome,code,records,attempt,position_sha256,target_sha256,created_at"

// DiagnosticTableDDL is shared by all three version-36 migrations.
func DiagnosticTableDDL(primaryKey string) string {
	return `CREATE TABLE IF NOT EXISTS diagnostic_events (
 id ` + primaryKey + `, pipeline_id VARCHAR(36) NOT NULL, run_id VARCHAR(36) NOT NULL,
 run_history_id BIGINT NOT NULL DEFAULT 0, batch_id VARCHAR(36) NOT NULL DEFAULT '',
 linked_id VARCHAR(64) NOT NULL DEFAULT '', kind VARCHAR(32) NOT NULL,
 outcome VARCHAR(16) NOT NULL, code VARCHAR(32) NOT NULL DEFAULT '',
 records BIGINT NOT NULL DEFAULT 0, attempt INTEGER NOT NULL DEFAULT 0,
 position_sha256 VARCHAR(64) NOT NULL DEFAULT '', target_sha256 VARCHAR(64) NOT NULL DEFAULT '',
 created_at TIMESTAMP NOT NULL
)`
}

func diagnosticValues(e *storage.DiagnosticEvent) []any {
	// SQLite compares timestamp text and PostgreSQL uses TIMESTAMP without a
	// zone here. Normalize the instant before writing so local caller offsets
	// cannot extend TTL or change fidelity on another backend.
	return []any{e.PipelineID, e.RunID, e.RunHistoryID, e.BatchID, e.LinkedID, e.Kind, e.Outcome, e.Code, e.Records, e.Attempt, e.PositionSHA256, e.TargetSHA256, e.CreatedAt.UTC()}
}

func (s *Store) WriteDiagnosticEvent(ctx context.Context, e *storage.DiagnosticEvent, ttl time.Duration, maxRows int) error {
	if err := storage.ValidateDiagnosticEvent(e); err != nil {
		return err
	}
	if ttl <= 0 || maxRows < 1 {
		return fmt.Errorf("invalid diagnostic retention")
	}
	if err := s.injectFailure("diagnostics.save"); err != nil {
		return err
	}
	return s.WithTx(ctx, func(txCtx context.Context) error {
		// Coordinate cap pruning even when two runtimes share metadata storage.
		return s.withReferenceGuard(txCtx, func(txCtx context.Context) error {
			query := `INSERT INTO diagnostic_events (pipeline_id,run_id,run_history_id,batch_id,linked_id,kind,outcome,code,records,attempt,position_sha256,target_sha256,created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)`
			if s.dialect.RunHistoryInsertReturningID() {
				if err := s.queryRow(txCtx, query+" RETURNING id", diagnosticValues(e)...).Scan(&e.ID); err != nil {
					return err
				}
			} else {
				res, err := s.exec(txCtx, query, diagnosticValues(e)...)
				if err != nil {
					return err
				}
				e.ID, err = res.LastInsertId()
				if err != nil {
					return err
				}
			}
			if _, err := s.exec(txCtx, "DELETE FROM diagnostic_events WHERE pipeline_id=? AND created_at<=?", e.PipelineID, time.Now().UTC().Add(-ttl)); err != nil {
				return err
			}
			var boundary int64
			err := s.queryRow(txCtx, "SELECT id FROM diagnostic_events WHERE pipeline_id=? ORDER BY id DESC LIMIT 1 OFFSET ?", e.PipelineID, maxRows).Scan(&boundary)
			if err == sql.ErrNoRows {
				return nil
			}
			if err != nil {
				return err
			}
			_, err = s.exec(txCtx, "DELETE FROM diagnostic_events WHERE pipeline_id=? AND id<=?", e.PipelineID, boundary)
			return err
		})
	})
}

func scanDiagnosticEvent(row interface{ Scan(...any) error }) (*storage.DiagnosticEvent, error) {
	e := new(storage.DiagnosticEvent)
	err := row.Scan(&e.ID, &e.PipelineID, &e.RunID, &e.RunHistoryID, &e.BatchID, &e.LinkedID, &e.Kind, &e.Outcome, &e.Code, &e.Records, &e.Attempt, &e.PositionSHA256, &e.TargetSHA256, &e.CreatedAt)
	return e, err
}

func (s *Store) ListDiagnosticEvents(ctx context.Context, pipeline string, after int64, limit int, cutoff time.Time) ([]*storage.DiagnosticEvent, error) {
	if limit < 1 || limit > 1000 || after < 0 {
		return nil, fmt.Errorf("invalid diagnostic cursor/limit")
	}
	rows, err := s.query(ctx, "SELECT "+diagnosticColumns+" FROM diagnostic_events WHERE pipeline_id=? AND id>? AND created_at>? ORDER BY id ASC LIMIT ?", pipeline, after, cutoff, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]*storage.DiagnosticEvent, 0, limit)
	for rows.Next() {
		e, err := scanDiagnosticEvent(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, e)
	}
	return result, rows.Err()
}
func (s *Store) PurgeDiagnosticEvents(ctx context.Context, cutoff time.Time, maxRows int) (purged int64, err error) {
	if maxRows < 1 {
		return 0, fmt.Errorf("invalid diagnostic row cap")
	}
	if err = s.injectFailure("diagnostics.purge"); err != nil {
		return 0, err
	}
	err = s.withReferenceGuard(ctx, func(txCtx context.Context) error {
		for _, query := range []struct {
			sql  string
			args []any
		}{
			{"DELETE FROM diagnostic_events WHERE created_at<=?", []any{cutoff}},
			// The materialized window subquery is portable across SQLite/MySQL8/PG.
			// It also applies a lowered policy to idle or restored pipelines.
			{"DELETE FROM diagnostic_events WHERE id IN (SELECT id FROM (SELECT id,ROW_NUMBER() OVER (PARTITION BY pipeline_id ORDER BY id DESC) AS ordinal FROM diagnostic_events) AS ranked WHERE ordinal>?)", []any{maxRows}},
		} {
			res, err := s.exec(txCtx, query.sql, query.args...)
			if err != nil {
				return err
			}
			n, err := res.RowsAffected()
			if err != nil {
				return err
			}
			purged += n
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return purged, nil
}

func (s *Store) WriteDiagnosticEventFidelity(ctx context.Context, e *storage.DiagnosticEvent) error {
	if err := storage.ValidateDiagnosticEvent(e); err != nil {
		return err
	}
	if e.ID < 1 {
		return fmt.Errorf("diagnostic fidelity ID required")
	}
	return s.insertBackupRow(ctx, "diagnostic_events", diagnosticColumns, append([]any{e.ID}, diagnosticValues(e)...)...)
}

func (s *Store) EnsureDiagnosticIndexes(ctx context.Context) error {
	for _, q := range []string{"CREATE INDEX idx_diagnostic_pipeline_cursor ON diagnostic_events(pipeline_id,id)", "CREATE INDEX idx_diagnostic_time ON diagnostic_events(created_at)"} {
		if _, err := s.exec(ctx, q); err != nil {
			msg := strings.ToLower(err.Error())
			if !strings.Contains(msg, "already exists") && !strings.Contains(msg, "duplicate key name") {
				return err
			}
		}
	}
	return nil
}

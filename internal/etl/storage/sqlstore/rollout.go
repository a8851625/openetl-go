package sqlstore

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/a8851625/openetl-go/internal/etl/storage"
)

// SavePipelineRollout commits the current spec, new version, old-version proof,
// lifecycle fence and optional checkpoint restore/reset in one SQL transaction.
func (s *Store) SavePipelineRollout(ctx context.Context, row *storage.PipelineRow, spec string, rollout storage.PipelineRollout) error {
	if row == nil || row.ID == "" || rollout.ExpectedVersion < 1 || rollout.CutoverCheckpoint == "" {
		return fmt.Errorf("prepared pipeline rollout requires identity, version and cutover proof")
	}
	for _, cp := range rollout.Checkpoints {
		if cp == nil {
			return fmt.Errorf("nil cutover checkpoint")
		}
	}
	return s.withReferenceGuard(ctx, func(txCtx context.Context) error {
		var generation int64
		if err := s.queryRow(txCtx, `SELECT generation FROM pipelines WHERE id=?`, row.ID).Scan(&generation); err != nil {
			return err
		}
		if generation != rollout.ExpectedGeneration {
			return fmt.Errorf("%w: rollout generation changed", storage.ErrPipelineGenerationFenced)
		}
		var version sql.NullInt64
		if err := s.queryRow(txCtx, `SELECT MAX(version) FROM pipeline_versions WHERE pipeline=?`, row.ID).Scan(&version); err != nil {
			return err
		}
		if !version.Valid || version.Int64 != int64(rollout.ExpectedVersion) {
			return fmt.Errorf("%w: rollout version changed", storage.ErrPipelineGenerationFenced)
		}
		if err := s.injectFailure("pipeline.cutover"); err != nil {
			return fmt.Errorf("save cutover checkpoint: %w", err)
		}
		if _, err := s.exec(txCtx, `UPDATE pipeline_versions SET cutover_checkpoint=? WHERE pipeline=? AND version=?`, rollout.CutoverCheckpoint, row.ID, rollout.ExpectedVersion); err != nil {
			return err
		}
		if err := s.SavePipelineWithVersion(txCtx, row, spec); err != nil {
			return err
		}
		observed, desired := "stopped", "stopped"
		if row.Status == "scheduled" {
			observed, desired = "scheduled", "running"
		}
		result, err := s.exec(txCtx, `UPDATE pipelines SET generation=generation+1, desired_state=?, observed_state=?, status=? WHERE id=? AND generation=?`, desired, observed, observed, row.ID, generation)
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if count != 1 {
			return storage.ErrPipelineGenerationFenced
		}
		if rollout.ResetCheckpoint || rollout.RestoreCheckpoint {
			if err := s.injectFailure("checkpoint.delete"); err != nil {
				return err
			}
			for _, key := range rollout.CheckpointKeys {
				if _, err := s.exec(txCtx, `DELETE FROM checkpoints WHERE job_name=?`, key); err != nil {
					return err
				}
			}
		}
		if rollout.RestoreCheckpoint {
			for _, cp := range rollout.Checkpoints {
				restored := *cp
				restored.PipelineID, restored.Generation = row.ID, generation+1
				if err := s.SaveCheckpoint(txCtx, &restored); err != nil {
					return fmt.Errorf("restore cutover checkpoint: %w", err)
				}
			}
		}
		return nil
	})
}

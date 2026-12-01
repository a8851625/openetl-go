package pipeline

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/a8851625/openetl-go/internal/etl/core"
)

func TestRunnerRecoveryCommitUsesFreshContext(t *testing.T) {
	for _, backend := range []string{"context-aware", "sqlite"} {
		t.Run(backend, func(t *testing.T) {
			t.Parallel()
			var store core.CheckpointStore = &contextAwareCheckpointStore{newMemoryCPStore()}
			if backend == "sqlite" {
				db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "checkpoint.db"))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if err := db.Close(); err != nil {
						t.Errorf("close SQLite: %v", err)
					}
				})
				if _, err := db.Exec("CREATE TABLE checkpoints (job_name TEXT PRIMARY KEY, source TEXT, position TEXT)"); err != nil {
					t.Fatal(err)
				}
				store = &sqlContextCheckpointStore{memoryCPStore: newMemoryCPStore(), db: db}
			}
			r := newCheckpointWriteBatchRunner(t, nil, store, &captureDLQ{})
			r.sink = &batchDeadlineSink{}
			r.retryConfig.MaxAttempts = 1
			r.writeBatch(context.Background(), checkpointTestBatch())
			cp, err := store.Load(context.Background(), r.spec.Name)
			if err != nil || cp == nil {
				t.Fatalf("isolated successes did not commit with healthy %s: cp=%#v err=%v stats=%#v", backend, cp, err, r.Stats())
			}
			r.sink = &recordingSink{}
			r.writeBatch(context.Background(), checkpointTestBatch())
			r.mu.RLock()
			blocked := r.checkpointBlocked
			r.mu.RUnlock()
			if blocked || r.Stats().RecordsWritten != 4 || r.Stats().RecordsDLQ != 0 {
				t.Fatalf("recovery stalled or routed writable data to DLQ: blocked=%v stats=%#v", blocked, r.Stats())
			}
		})
	}
}

func TestRunnerCheckpointSaveFailureFailsRunWithoutAdvancing(t *testing.T) {
	store := &saveFailureCheckpointStore{memoryCPStore: newMemoryCPStore()}
	r := newCheckpointWriteBatchRunner(t, nil, store, &captureDLQ{})
	cancelled := false
	r.cancel = func() { cancelled = true }
	r.retryConfig.MaxAttempts = 1
	r.writeBatch(context.Background(), checkpointTestBatch())
	if r.Status() != StatusFailed || r.Stats().LastErrorCode != "checkpoint_save_failed" {
		t.Fatalf("real Save failure must be actionable failed state: status=%s stats=%#v", r.Status(), r.Stats())
	}
	if !cancelled {
		t.Fatal("Save failure left the source loop running")
	}
	cp, err := store.Load(context.Background(), r.spec.Name)
	if err != nil || cp != nil {
		t.Fatalf("Save failure advanced checkpoint: cp=%#v err=%v", cp, err)
	}
}

func TestDurableCommitContextHonorsCallerAndShutdownDeadlines(t *testing.T) {
	callerDeadline := time.Now().Add(20 * time.Second)
	caller, cancel := context.WithDeadline(context.Background(), callerDeadline)
	cancel() // cancellation must not abandon an already-read durable batch
	r := &Runner{}
	ctx, commitCancel := r.durableCommitContext(caller)
	defer commitCancel()
	deadline, ok := ctx.Deadline()
	if !ok || !deadline.Equal(callerDeadline) || ctx.Err() != nil {
		t.Fatalf("caller deadline/cancellation contract changed: deadline=%v err=%v", deadline, ctx.Err())
	}
	shutdownDeadline := time.Now().Add(time.Second)
	r.shutdownCommitDeadline = shutdownDeadline
	ctx, shutdownCancel := r.durableCommitContext(caller)
	defer shutdownCancel()
	deadline, _ = ctx.Deadline()
	if !deadline.Equal(shutdownDeadline) {
		t.Fatalf("fresh stage extended shutdown: %v != %v", deadline, shutdownDeadline)
	}
	r.shutdownCommitDeadline = time.Now().Add(-time.Second)
	ctx, expiredCancel := r.durableCommitContext(context.Background())
	defer expiredCancel()
	if ctx.Err() == nil {
		t.Fatal("expired shutdown drain received a fresh unbounded extension")
	}
}

func TestRunnerRecoveryCommitDoesNotExtendExpiredCallerDeadline(t *testing.T) {
	store := &contextAwareCheckpointStore{newMemoryCPStore()}
	r := newCheckpointWriteBatchRunner(t, nil, store, &captureDLQ{})
	r.sink = &batchDeadlineSink{}
	r.retryConfig.MaxAttempts = 1
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	r.writeBatch(ctx, checkpointTestBatch())
	if checkpointSaved(t, store.memoryCPStore, r.spec.Name) {
		t.Fatal("recovery extended an explicit caller deadline")
	}
}

type contextAwareCheckpointStore struct{ *memoryCPStore }

func (s *contextAwareCheckpointStore) Save(ctx context.Context, cp core.Checkpoint) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.memoryCPStore.Save(ctx, cp)
}

type sqlContextCheckpointStore struct {
	*memoryCPStore
	db *sql.DB
}

func (s *sqlContextCheckpointStore) Save(ctx context.Context, cp core.Checkpoint) error {
	_, err := s.db.ExecContext(ctx, "INSERT INTO checkpoints (job_name, source, position) VALUES (?, ?, ?) ON CONFLICT(job_name) DO UPDATE SET source=excluded.source, position=excluded.position", cp.JobName, cp.Source, string(cp.Position))
	return err
}
func (s *sqlContextCheckpointStore) Load(ctx context.Context, job string) (*core.Checkpoint, error) {
	var cp core.Checkpoint
	var position string
	err := s.db.QueryRowContext(ctx, "SELECT job_name, source, position FROM checkpoints WHERE job_name=?", job).Scan(&cp.JobName, &cp.Source, &position)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	cp.Position = json.RawMessage(position)
	return &cp, nil
}

type saveFailureCheckpointStore struct{ *memoryCPStore }

func (*saveFailureCheckpointStore) Save(context.Context, core.Checkpoint) error {
	return errors.New("injected durable store outage")
}

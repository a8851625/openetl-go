package storage_test

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/storage"
	"github.com/a8851625/openetl-go/internal/etl/storage/backup"
	"github.com/a8851625/openetl-go/internal/etl/storage/sqlite"
)

func TestVerificationStorage(t *testing.T) {
	for name, factory := range map[string]func(*testing.T) (storage.Storage, func()){"sqlite": newSQLiteStore, "mysql": newMySQLStore, "postgres": newPostgresStore} {
		t.Run(name, func(t *testing.T) {
			s, cleanup := factory(t)
			defer cleanup()
			ctx := context.Background()
			v := s.(storage.VerificationStore)
			base := time.Now().UTC()
			var wg sync.WaitGroup
			failures := make(chan error, 20)
			for i := 0; i < 20; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					_, err := v.SaveVerification(ctx, &storage.VerificationSummary{PipelineID: "task", FinishedAt: base.Add(time.Duration(i) * time.Nanosecond), Summary: []byte(`{"verdict":"match"}`)})
					if err != nil {
						failures <- err
					}
				}(i)
			}
			wg.Wait()
			close(failures)
			for err := range failures {
				t.Fatal(err)
			}
			latest, err := v.GetVerification(ctx, "task")
			if err != nil || latest == nil || !latest.FinishedAt.Equal(base.Add(19*time.Nanosecond)) {
				t.Fatal("older query replaced latest", latest, err)
			}
			faults := s.(interface{ SetFailureInjector(func(string) error) })
			faults.SetFailureInjector(func(op string) error {
				if op == "verification.save" {
					return errors.New("controlled failure")
				}
				return nil
			})
			if _, err := v.SaveVerification(ctx, &storage.VerificationSummary{PipelineID: "task", FinishedAt: base.Add(time.Hour), Summary: []byte(`{}`)}); err == nil {
				t.Fatal("save error hidden")
			}
			faults.SetFailureInjector(nil)
			unchanged, err := v.GetVerification(ctx, "task")
			if err != nil || !unchanged.FinishedAt.Equal(latest.FinishedAt) {
				t.Fatal("failed save changed latest")
			}
			snap, err := backup.Export(ctx, s, backup.Options{})
			if err != nil {
				t.Fatal(err)
			}
			if snap.FormatVersion != 6 || len(snap.VerificationSummaries) != 1 || snap.Counts.VerificationSummaries != 1 {
				t.Fatal("backup lost summary")
			}
			if err := backup.Restore(ctx, s, snap, backup.Options{ClearBeforeRestore: true}); err != nil {
				t.Fatal(err)
			}
			restored, err := v.GetVerification(ctx, "task")
			if err != nil || !restored.FinishedAt.Equal(latest.FinishedAt) || string(restored.Summary) != string(latest.Summary) {
				t.Fatal("restore changed summary")
			}
			legacy := *snap
			legacy.FormatVersion = 5
			legacy.VerificationSummaries = nil
			if err := backup.Restore(ctx, s, &legacy, backup.Options{ClearBeforeRestore: true}); err != nil {
				t.Fatal("format 5 unreadable", err)
			}
			if row, err := v.GetVerification(ctx, "task"); err != nil || row != nil {
				t.Fatal("legacy invented summary")
			}
		})
	}
}

func TestVerificationReopenAndMigration(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "metadata.db")
	s, err := sqlite.New(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().Exec("DROP TABLE verification_summaries"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().Exec("DELETE FROM _schema_version WHERE version=40"); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s, err = sqlite.New(path)
	if err != nil {
		t.Fatal(err)
	}
	v := &storage.VerificationSummary{PipelineID: "task", FinishedAt: time.Now().UTC(), Summary: []byte(`{"verdict":"error"}`)}
	if _, err := s.SaveVerification(ctx, v); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s, err = sqlite.New(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	got, err := s.GetVerification(ctx, "task")
	if err != nil || got == nil || string(got.Summary) != string(v.Summary) {
		t.Fatal("reopen lost summary", err)
	}
}

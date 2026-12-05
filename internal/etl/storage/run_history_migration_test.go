package storage_test

import (
	"context"
	"testing"

	"github.com/a8851625/openetl-go/internal/etl/storage"
)

// Drop only the new columns to recreate a pre-H1 row, then reopen twice.
// The shared backend factory/reopener uses owned throwaway test databases.
func testRunHistoryLegacyMigration(t *testing.T, newStore func(*testing.T) (storage.Storage, func())) {
	s, cleanup := newStore(t)
	defer cleanup()
	ctx := context.Background()
	id, err := s.RecordRunStart(ctx, "legacy-history")
	if err != nil {
		t.Fatal(err)
	}
	if err = s.RecordRunEnd(ctx, id, "failed", 10, 0, 10, 10, 100); err != nil {
		t.Fatal(err)
	}
	db, reopen, _ := recoveryReopener(t, s)
	for _, column := range []string{"last_error", "last_error_code", "last_error_remediation"} {
		if _, err = db.Exec("ALTER TABLE run_history DROP COLUMN " + column); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = db.Exec("DELETE FROM _schema_version WHERE version>=33 AND version<=35"); err != nil {
		t.Fatal(err)
	}
	for attempt := 0; attempt < 2; attempt++ {
		restored := reopen()
		runs, err := restored.ListRunHistory(ctx, "legacy-history", 10)
		if err != nil || len(runs) != 1 || runs[0].ID != id || runs[0].Status != "failed" || runs[0].LastError != "" || runs[0].LastErrorCode != "" || runs[0].LastErrorRemediation != "" {
			t.Fatalf("legacy runs=%+v err=%v", runs, err)
		}
		restored.Close()
	}
}

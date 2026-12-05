package storage_test

import (
	"context"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/diagnostics"
	"github.com/a8851625/openetl-go/internal/etl/storage"
	"github.com/google/uuid"
)

func testDiagnostics(t *testing.T, newStore func(*testing.T) (storage.Storage, func())) {
	s, cleanup := newStore(t)
	defer cleanup()
	d := s.(storage.DiagnosticStore)
	ctx := context.Background()
	id, other, run := uuid.NewString(), uuid.NewString(), uuid.NewString()
	var wg sync.WaitGroup
	for i := 0; i < 40; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			e := &storage.DiagnosticEvent{PipelineID: id, RunID: run, Kind: "retry", Outcome: "failure", Code: "sink_write_failed", Records: 3, Attempt: 2, CreatedAt: time.Now().UTC()}
			if err := d.WriteDiagnosticEvent(ctx, e, 24*time.Hour, 10); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	e := &storage.DiagnosticEvent{PipelineID: other, RunID: run, Kind: "start", Outcome: "success", CreatedAt: time.Now().UTC()}
	if err := d.WriteDiagnosticEvent(ctx, e, 24*time.Hour, 10); err != nil {
		t.Fatal(err)
	}
	first, err := d.ListDiagnosticEvents(ctx, id, 0, 6, time.Time{})
	if err != nil || len(first) != 6 {
		t.Fatalf("first=%v err=%v", first, err)
	}
	second, err := d.ListDiagnosticEvents(ctx, id, first[5].ID, 6, time.Time{})
	if err != nil || len(second) != 4 {
		t.Fatalf("cap/pagination=%v err=%v", second, err)
	}
	for _, r := range second {
		if r.ID <= first[5].ID || r.PipelineID != id || r.RunID != run {
			t.Fatal("cursor/pipeline isolation broken")
		}
	}
	isolated, _ := d.ListDiagnosticEvents(ctx, other, 0, 10, time.Time{})
	if len(isolated) != 1 {
		t.Fatal("cap leaked across pipelines")
	}
	old := *e
	old.ID = 0
	old.CreatedAt = time.Now().Add(-25 * time.Hour)
	if err := d.WriteDiagnosticEvent(ctx, &old, 24*time.Hour, 10); err != nil {
		t.Fatal(err)
	}
	rows, _ := d.ListDiagnosticEvents(ctx, other, 0, 10, time.Time{})
	if len(rows) != 1 {
		t.Fatal("expired event not pruned")
	}
	db, reopen, _ := recoveryReopener(t, s)
	restored := reopen()
	defer restored.Close()
	live, err := restored.(storage.DiagnosticStore).ListDiagnosticEvents(ctx, id, 0, 100, time.Time{})
	if err != nil || !reflect.DeepEqual(append(first, second...), live) {
		t.Fatalf("reopen fidelity: %v", err)
	}
	cfg := diagnostics.DefaultConfig()
	cfg.MaxRows = 5
	stream, _ := diagnostics.New(d, cfg)
	stream.Purge()
	stream.Close(ctx)
	capped, err := d.ListDiagnosticEvents(ctx, id, 0, 100, time.Time{})
	if err != nil || len(capped) != 5 {
		t.Fatalf("idle policy change retains %d rows, want 5; err=%v", len(capped), err)
	}
	if _, err := db.Exec("DROP TABLE diagnostic_events"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("DELETE FROM _schema_version WHERE version IN (36,37)"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		migrated := reopen()
		rows, err := migrated.(storage.DiagnosticStore).ListDiagnosticEvents(ctx, id, 0, 10, time.Time{})
		if err != nil || len(rows) != 0 {
			t.Fatalf("legacy migration=%v %v", rows, err)
		}
		migrated.Close()
	}
}

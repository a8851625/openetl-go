package storage_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/storage"
)

// runConformanceSuite exercises the full storage.Storage contract against a
// backend. Each subtest receives a fresh, empty store from the factory so they
// are independent. This is the single source of truth for the Storage contract;
// per-backend tests must not duplicate these assertions (SPEC §3.3, ROADMAP A10).
func runConformanceSuite(t *testing.T, newStore func(t *testing.T) (storage.Storage, func())) {
	t.Helper()

	t.Run("PipelineCRUD", func(t *testing.T) { testPipelineCRUD(t, newStore) })
	t.Run("PipelineDuplicateNamesUseID", func(t *testing.T) { testPipelineDuplicateNamesUseID(t, newStore) })
	t.Run("PipelineStatus", func(t *testing.T) { testPipelineStatus(t, newStore) })
	t.Run("PipelineRestoreState", func(t *testing.T) { testPipelineRestoreState(t, newStore) })
	t.Run("PipelineLifecycleFence", func(t *testing.T) { testPipelineLifecycleFence(t, newStore) })
	t.Run("PipelineVersions", func(t *testing.T) { testPipelineVersions(t, newStore) })
	t.Run("PipelineAtomicLifecycle", func(t *testing.T) { testPipelineAtomicLifecycle(t, newStore) })
	t.Run("CheckpointCRUD", func(t *testing.T) { testCheckpointCRUD(t, newStore) })
	t.Run("CheckpointConcurrent", func(t *testing.T) { testCheckpointConcurrent(t, newStore) })
	t.Run("DLQ", func(t *testing.T) { testDLQ(t, newStore) })
	t.Run("DLQFilteredCount", func(t *testing.T) { testDLQFilteredCount(t, newStore) })
	t.Run("DLQTTLPurge", func(t *testing.T) { testDLQTTLPurge(t, newStore) })
	t.Run("Audit", func(t *testing.T) { testAudit(t, newStore) })
	t.Run("Diagnostics", func(t *testing.T) { testDiagnostics(t, newStore) })
	t.Run("RunHistory", func(t *testing.T) { testRunHistory(t, newStore) })
	t.Run("RunHistoryLegacyMigration", func(t *testing.T) { testRunHistoryLegacyMigration(t, newStore) })
	t.Run("WorkerRegistry", func(t *testing.T) { testWorkerRegistry(t, newStore) })
	t.Run("Tasks", func(t *testing.T) { testTasks(t, newStore) })
	t.Run("Plugins", func(t *testing.T) { testPlugins(t, newStore) })
	t.Run("Connections", func(t *testing.T) { testConnections(t, newStore) })
	t.Run("ConnectionReferences", func(t *testing.T) { testConnectionReferences(t, newStore) })
	t.Run("Recovery", func(t *testing.T) { testRecovery(t, newStore) })
	t.Run("RecoveryLegacyMigration", func(t *testing.T) { testRecoveryLegacyMigration(t, newStore) })
	t.Run("Settings", func(t *testing.T) { testSettings(t, newStore) })
	t.Run("SecretFields", func(t *testing.T) { testSecretFields(t, newStore) })
}

func testDLQFilteredCount(t *testing.T, newStore func(t *testing.T) (storage.Storage, func())) {
	s, cleanup := newStore(t)
	defer cleanup()
	counter, ok := s.(storage.FilteredDLQCounter)
	if !ok {
		t.Fatal("advertised SQL backend does not provide filtered DLQ counts")
	}
	ctx := context.Background()
	for i := 0; i < 120; i++ {
		class, node, value := "sink", "node-a", "literal_%!"
		if i%2 != 0 {
			class, node, value = "schema", "node-b", "ordinary"
		}
		if err := s.WriteDeadLetter(ctx, &storage.DLQRecord{JobName: "filtered-count", ErrorClass: class, DAGNode: node,
			Record: core.Record{Operation: core.OpInsert, Data: map[string]any{"id": i, "value": value}}, CreatedAt: time.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.WriteDeadLetter(ctx, &storage.DLQRecord{JobName: "other-count", ErrorClass: "sink", Record: core.Record{Operation: core.OpInsert, Data: map[string]any{"id": -1}}, CreatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		filter storage.DLQFilter
		want   int64
	}{
		{storage.DLQFilter{JobName: "filtered-count", Limit: 1, Offset: 100}, 120},
		{storage.DLQFilter{JobName: "filtered-count", ErrorClass: "schema", Limit: 2, Offset: 40}, 60},
		{storage.DLQFilter{JobName: "filtered-count", DAGNode: "node-a", Contains: "literal_%!", Limit: 1}, 60},
		{storage.DLQFilter{JobName: "filtered-count", ErrorClass: "schema", DAGNode: "node-a"}, 0},
		{storage.DLQFilter{JobName: "other-count"}, 1},
	} {
		got, err := counter.CountDeadLettersFiltered(ctx, tc.filter)
		if err != nil || got != tc.want {
			t.Fatalf("count %+v = %d err=%v, want %d", tc.filter, got, err, tc.want)
		}
	}
}

// ── Pipeline definitions ─────────────────────────────────────────────

func testPipelineCRUD(t *testing.T, newStore func(t *testing.T) (storage.Storage, func())) {
	s, cleanup := newStore(t)
	defer cleanup()
	ctx := context.Background()

	row := &storage.PipelineRow{
		Name:     "my-pipe",
		SpecYAML: "name: my-pipe\nsource:\n  type: file\n",
		Status:   "loaded",
	}
	if err := s.SavePipeline(ctx, row); err != nil {
		t.Fatalf("save: %v", err)
	}

	loaded, err := s.GetPipeline(ctx, "my-pipe")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if loaded == nil || loaded.Name != "my-pipe" || loaded.Status != "loaded" {
		t.Fatalf("unexpected pipeline: %+v", loaded)
	}
	if loaded.SpecYAML != row.SpecYAML {
		t.Errorf("spec yaml mismatch: got %q", loaded.SpecYAML)
	}

	list, err := s.ListPipelines(ctx)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(list) != 1 {
		t.Errorf("list len = %d, want 1", len(list))
	}

	// Upsert: saving the same name replaces.
	row.SpecYAML = "name: my-pipe\nsource:\n  type: kafka\n"
	row.Status = "running"
	if err := s.SavePipeline(ctx, row); err != nil {
		t.Fatalf("upsert: %v", err)
	}
	updated, _ := s.GetPipeline(ctx, "my-pipe")
	if updated.Status != "running" {
		t.Errorf("upsert status = %q, want running", updated.Status)
	}
	if updated.SpecYAML != row.SpecYAML {
		t.Errorf("upsert spec not applied")
	}
	list2, _ := s.ListPipelines(ctx)
	if len(list2) != 1 {
		t.Errorf("after upsert list len = %d, want 1", len(list2))
	}

	// Get missing → nil, not error.
	missing, err := s.GetPipeline(ctx, "does-not-exist")
	if err != nil {
		t.Errorf("get missing should not error: %v", err)
	}
	if missing != nil {
		t.Errorf("get missing should return nil")
	}

	if err := s.DeletePipeline(ctx, "my-pipe"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if got, _ := s.GetPipeline(ctx, "my-pipe"); got != nil {
		t.Error("expected nil after delete")
	}
}

func testPipelineDuplicateNamesUseID(t *testing.T, newStore func(t *testing.T) (storage.Storage, func())) {
	s, cleanup := newStore(t)
	defer cleanup()
	ctx := context.Background()

	first := &storage.PipelineRow{ID: "11111111-1111-4111-8111-111111111111", Name: "same-name", SpecYAML: "name: same-name\n", Status: "stopped"}
	second := &storage.PipelineRow{ID: "22222222-2222-4222-8222-222222222222", Name: "same-name", SpecYAML: "name: same-name\n", Status: "loaded"}
	if err := s.SavePipeline(ctx, first); err != nil {
		t.Fatalf("save first: %v", err)
	}
	if err := s.SavePipeline(ctx, second); err != nil {
		t.Fatalf("save second with duplicate name: %v", err)
	}

	gotFirst, err := s.GetPipeline(ctx, first.ID)
	if err != nil {
		t.Fatalf("get first by id: %v", err)
	}
	gotSecond, err := s.GetPipeline(ctx, second.ID)
	if err != nil {
		t.Fatalf("get second by id: %v", err)
	}
	if gotFirst == nil || gotSecond == nil {
		t.Fatalf("pipelines not found by id: first=%+v second=%+v", gotFirst, gotSecond)
	}
	if gotFirst.ID == gotSecond.ID || gotFirst.Name != gotSecond.Name {
		t.Fatalf("duplicate name instances not preserved: first=%+v second=%+v", gotFirst, gotSecond)
	}

	list, err := s.ListPipelines(ctx)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(list) != 2 {
		t.Fatalf("list len = %d, want 2 duplicate-name instances", len(list))
	}
}

func testPipelineStatus(t *testing.T, newStore func(t *testing.T) (storage.Storage, func())) {
	s, cleanup := newStore(t)
	defer cleanup()
	ctx := context.Background()

	if err := s.SavePipeline(ctx, &storage.PipelineRow{Name: "p", SpecYAML: "x", Status: "stopped"}); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdatePipelineStatus(ctx, "p", "running"); err != nil {
		t.Fatalf("update status: %v", err)
	}
	got, _ := s.GetPipeline(ctx, "p")
	if got.Status != "running" {
		t.Errorf("status = %q, want running", got.Status)
	}
}

func testPipelineRestoreState(t *testing.T, newStore func(t *testing.T) (storage.Storage, func())) {
	s, cleanup := newStore(t)
	defer cleanup()
	ctx := context.Background()

	row := &storage.PipelineRow{ID: "restore-state-id", Name: "restore-state", SpecYAML: "name: restore-state\n", Status: "paused"}
	if err := s.SavePipeline(ctx, row); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SavePipelineVersion(ctx, row.ID, row.SpecYAML); err != nil {
		t.Fatalf("save version: %v", err)
	}
	wantPosition := json.RawMessage(`{"offset":17}`)
	if err := s.SaveCheckpoint(ctx, &storage.CheckpointRecord{
		JobName:   row.ID,
		Source:    "file",
		Position:  wantPosition,
		Timestamp: time.Date(2026, time.September, 4, 12, 0, 0, 0, time.UTC),
	}); err != nil {
		t.Fatalf("save checkpoint: %v", err)
	}
	checkpointBefore, err := s.LoadCheckpoint(ctx, row.ID)
	if err != nil || checkpointBefore == nil {
		t.Fatalf("load checkpoint baseline: cp=%+v err=%v", checkpointBefore, err)
	}

	updater, ok := s.(storage.PipelineRestoreStateStore)
	if !ok {
		t.Fatalf("%T does not expose PipelineRestoreStateStore", s)
	}
	const diagnostic = `{"stage":"runner_build","code":"pipeline_restore.runner_build"}`
	if err := updater.UpdatePipelineRestoreState(ctx, row.ID, "restore_failed", diagnostic); err != nil {
		t.Fatalf("update restore state: %v", err)
	}
	got, err := s.GetPipeline(ctx, row.ID)
	if err != nil {
		t.Fatalf("get restore state: %v", err)
	}
	if got == nil || got.Status != "restore_failed" || got.RestoreError != diagnostic {
		t.Fatalf("restore state = %+v", got)
	}
	versions, err := s.ListPipelineVersions(ctx, row.ID)
	if err != nil || len(versions) != 1 {
		t.Fatalf("versions changed by restore state update: len=%d err=%v", len(versions), err)
	}
	cp, err := s.LoadCheckpoint(ctx, row.ID)
	if err != nil || cp == nil || !reflect.DeepEqual(cp.Position, checkpointBefore.Position) || !cp.Timestamp.Equal(checkpointBefore.Timestamp) {
		t.Fatalf("checkpoint changed by restore state update: cp=%+v err=%v", cp, err)
	}

	row.Status = "paused"
	row.RestoreError = ""
	if err := s.SavePipeline(ctx, row); err != nil {
		t.Fatalf("save repaired pipeline: %v", err)
	}
	got, err = s.GetPipeline(ctx, row.ID)
	if err != nil || got == nil || got.RestoreError != "" || got.Status != "paused" {
		t.Fatalf("repaired pipeline did not clear restore state: row=%+v err=%v", got, err)
	}
}

func testPipelineLifecycleFence(t *testing.T, newStore func(t *testing.T) (storage.Storage, func())) {
	s, cleanup := newStore(t)
	defer cleanup()
	ctx := context.Background()
	row := &storage.PipelineRow{
		ID:       "lifecycle-fence-id",
		Name:     "lifecycle-fence",
		SpecYAML: "name: lifecycle-fence\n",
		Status:   "stopped",
	}
	if err := s.SavePipeline(ctx, row); err != nil {
		t.Fatal(err)
	}
	loaded, err := s.GetPipeline(ctx, row.ID)
	if err != nil || loaded == nil {
		t.Fatalf("load lifecycle row: row=%+v err=%v", loaded, err)
	}
	if loaded.DesiredState != storage.PipelineDesiredStopped || loaded.ObservedState != storage.PipelineDesiredStopped || loaded.Generation != 0 {
		t.Fatalf("legacy lifecycle normalization = %+v", loaded)
	}

	lifecycle, ok := s.(storage.PipelineLifecycleStore)
	if !ok {
		t.Fatalf("%T does not expose PipelineLifecycleStore", s)
	}
	if err := lifecycle.UpdatePipelineDesiredState(ctx, row.ID, storage.PipelineDesiredRunning); err != nil {
		t.Fatalf("set desired running: %v", err)
	}
	generation1, err := lifecycle.BeginPipelineGeneration(ctx, row.ID)
	if err != nil || generation1 != 1 {
		t.Fatalf("begin generation: generation=%d err=%v", generation1, err)
	}
	adapter := storage.NewCheckpointStoreAdapter(s)
	run1ctx := storage.WithCheckpointFence(ctx, row.ID, generation1)
	if err := adapter.Save(run1ctx, core.Checkpoint{
		JobName: row.ID, Source: "file", Position: json.RawMessage(`{"offset":1}`),
	}); err != nil {
		t.Fatalf("save current generation checkpoint: %v", err)
	}
	if err := lifecycle.UpdatePipelineObservedState(ctx, row.ID, generation1, "running"); err != nil {
		t.Fatalf("mark observed running: %v", err)
	}
	if _, err := lifecycle.ResetPipelineCheckpoint(ctx, row.ID); !errors.Is(err, storage.ErrPipelineNotQuiescent) {
		t.Fatalf("running reset err=%v, want ErrPipelineNotQuiescent", err)
	}
	if err := lifecycle.UpdatePipelineDesiredState(ctx, row.ID, storage.PipelineDesiredPaused); err != nil {
		t.Fatalf("set desired paused: %v", err)
	}
	generation2, err := lifecycle.ResetPipelineCheckpoint(ctx, row.ID)
	if err != nil || generation2 != 2 {
		t.Fatalf("reset checkpoint: generation=%d err=%v", generation2, err)
	}
	if err := adapter.Save(run1ctx, core.Checkpoint{
		JobName: row.ID, Source: "file", Position: json.RawMessage(`{"offset":2}`),
	}); !errors.Is(err, core.ErrCheckpointFenced) {
		t.Fatalf("stale checkpoint save err=%v, want ErrCheckpointFenced", err)
	}
	if cp, err := adapter.Load(ctx, row.ID); err != nil || cp != nil {
		t.Fatalf("stale checkpoint reappeared after reset: cp=%+v err=%v", cp, err)
	}
	if err := lifecycle.UpdatePipelineObservedState(ctx, row.ID, generation1, "completed"); !errors.Is(err, storage.ErrPipelineGenerationFenced) {
		t.Fatalf("stale observed update err=%v, want generation fence", err)
	}
	admin := &storage.CheckpointRecord{
		JobName: row.ID, Source: "file", Position: json.RawMessage(`{"offset":9}`),
		Timestamp: time.Date(2026, time.September, 5, 0, 0, 0, 0, time.UTC),
	}
	generation3, err := lifecycle.SetPipelineCheckpoint(ctx, row.ID, admin)
	if err != nil || generation3 != 3 {
		t.Fatalf("set checkpoint: generation=%d err=%v", generation3, err)
	}
	cp, err := s.LoadCheckpoint(ctx, row.ID)
	var gotPosition, wantAdminPosition any
	if cp != nil {
		_ = json.Unmarshal(cp.Position, &gotPosition)
	}
	_ = json.Unmarshal(admin.Position, &wantAdminPosition)
	if err != nil || cp == nil || cp.Generation != generation3 || !reflect.DeepEqual(gotPosition, wantAdminPosition) {
		t.Fatalf("admin checkpoint after set: cp=%+v err=%v", cp, err)
	}
}

func testPipelineVersions(t *testing.T, newStore func(t *testing.T) (storage.Storage, func())) {
	s, cleanup := newStore(t)
	defer cleanup()
	ctx := context.Background()

	v1, err := s.SavePipelineVersion(ctx, "p", "yaml-1")
	if err != nil {
		t.Fatalf("save v1: %v", err)
	}
	if v1 != 1 {
		t.Errorf("v1 = %d, want 1", v1)
	}
	v2, _ := s.SavePipelineVersion(ctx, "p", "yaml-2")
	if v2 != 2 {
		t.Errorf("v2 = %d, want 2", v2)
	}

	got, err := s.GetPipelineVersion(ctx, "p", 1)
	if err != nil || got == nil || got.Version != 1 || got.SpecYAML != "yaml-1" {
		t.Fatalf("get version 1: err=%v got=%+v", err, got)
	}

	list, err := s.ListPipelineVersions(ctx, "p")
	if err != nil {
		t.Fatalf("list versions: %v", err)
	}
	if len(list) != 2 {
		t.Errorf("versions = %d, want 2", len(list))
	}
	// Most-recent first.
	if list[0].Version != 2 {
		t.Errorf("first version = %d, want 2 (most recent first)", list[0].Version)
	}
}

func testPipelineAtomicLifecycle(t *testing.T, newStore func(t *testing.T) (storage.Storage, func())) {
	s, cleanup := newStore(t)
	defer cleanup()
	ctx := context.Background()
	atomicSave, ok := s.(interface {
		SavePipelineWithVersion(context.Context, *storage.PipelineRow, string) error
	})
	if !ok {
		t.Fatal("built-in storage backend does not implement atomic pipeline/version save")
	}
	atomicDelete, ok := s.(interface {
		DeletePipelineWithCheckpoint(context.Context, string) error
	})
	if !ok {
		t.Fatal("built-in storage backend does not implement atomic pipeline lifecycle delete")
	}

	row := &storage.PipelineRow{ID: "atomic-conformance-id", Name: "atomic-conformance", SpecYAML: "name: atomic-conformance\n", Status: "created"}
	if err := atomicSave.SavePipelineWithVersion(ctx, row, row.SpecYAML); err != nil {
		t.Fatalf("atomic save: %v", err)
	}
	loaded, err := s.GetPipeline(ctx, row.ID)
	if err != nil || loaded == nil || loaded.SpecYAML != row.SpecYAML {
		t.Fatalf("atomic current row: loaded=%#v err=%v", loaded, err)
	}
	versions, err := s.ListPipelineVersions(ctx, row.ID)
	if err != nil || len(versions) != 1 || versions[0].SpecYAML != row.SpecYAML {
		t.Fatalf("atomic versions: versions=%#v err=%v", versions, err)
	}
	if err := s.SaveCheckpoint(ctx, &storage.CheckpointRecord{JobName: row.ID, Source: "file", Position: json.RawMessage(`{"offset":1}`), Timestamp: time.Now()}); err != nil {
		t.Fatalf("save checkpoint: %v", err)
	}
	if err := atomicDelete.DeletePipelineWithCheckpoint(ctx, row.ID); err != nil {
		t.Fatalf("atomic delete: %v", err)
	}
	if got, err := s.GetPipeline(ctx, row.ID); err != nil || got != nil {
		t.Fatalf("pipeline survived atomic delete: row=%#v err=%v", got, err)
	}
	if got, err := s.ListPipelineVersions(ctx, row.ID); err != nil || len(got) != 0 {
		t.Fatalf("versions survived atomic delete: versions=%#v err=%v", got, err)
	}
	if got, err := s.LoadCheckpoint(ctx, row.ID); err != nil || got != nil {
		t.Fatalf("checkpoint survived atomic delete: checkpoint=%#v err=%v", got, err)
	}
}

// ── Checkpoints ──────────────────────────────────────────────────────

func testCheckpointCRUD(t *testing.T, newStore func(t *testing.T) (storage.Storage, func())) {
	s, cleanup := newStore(t)
	defer cleanup()
	ctx := context.Background()

	rec := &storage.CheckpointRecord{
		JobName:   "test-job",
		Source:    "mysql_cdc",
		Position:  []byte(`{"binlog_file":"mysql-bin.000001","binlog_pos":1234}`),
		Timestamp: time.Now(),
	}
	if err := s.SaveCheckpoint(ctx, rec); err != nil {
		t.Fatalf("save: %v", err)
	}
	loaded, err := s.LoadCheckpoint(ctx, "test-job")
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if loaded == nil || loaded.Source != "mysql_cdc" {
		t.Fatalf("unexpected: %+v", loaded)
	}
	if string(loaded.Position) == "" {
		t.Error("empty position")
	}

	cps, err := s.ListCheckpoints(ctx)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(cps) != 1 {
		t.Errorf("len = %d, want 1", len(cps))
	}

	// Upsert: same job name replaces. Compare parsed JSON (not raw bytes)
	// because backends may store position in a JSON column that canonicalizes
	// key order (e.g. MySQL JSON type).
	rec.Position = []byte(`{"binlog_file":"mysql-bin.000002","binlog_pos":5678}`)
	if err := s.SaveCheckpoint(ctx, rec); err != nil {
		t.Fatalf("upsert: %v", err)
	}
	loaded2, _ := s.LoadCheckpoint(ctx, "test-job")
	if !jsonEqual(loaded2.Position, rec.Position) {
		t.Errorf("upsert not applied: got %s, want %s", loaded2.Position, rec.Position)
	}
	cps2, _ := s.ListCheckpoints(ctx)
	if len(cps2) != 1 {
		t.Errorf("after upsert len = %d, want 1", len(cps2))
	}

	if err := s.DeleteCheckpoint(ctx, "test-job"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if got, _ := s.LoadCheckpoint(ctx, "test-job"); got != nil {
		t.Error("expected nil after delete")
	}
}

// testCheckpointConcurrent verifies two concurrent writers to the same
// checkpoint key do not corrupt state: both saves succeed and the final
// load returns a valid (last-writer-wins) value. (SPEC §5.3, ROADMAP A10)
func testCheckpointConcurrent(t *testing.T, newStore func(t *testing.T) (storage.Storage, func())) {
	s, cleanup := newStore(t)
	defer cleanup()
	ctx := context.Background()

	const workers = 10
	const iters = 20
	var wg sync.WaitGroup
	errs := make(chan error, workers*iters)
	for w := 0; w < workers; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				err := s.SaveCheckpoint(ctx, &storage.CheckpointRecord{
					JobName:   "concurrent-job",
					Source:    "mysql_cdc",
					Position:  []byte(`{"w":` + itoa(w) + `,"i":` + itoa(i) + `}`),
					Timestamp: time.Now(),
				})
				if err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent save failed: %v", err)
	}

	// After all writes, exactly one checkpoint exists and is readable.
	cps, err := s.ListCheckpoints(ctx)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(cps) != 1 {
		t.Fatalf("expected 1 checkpoint after concurrent writes, got %d", len(cps))
	}
	loaded, err := s.LoadCheckpoint(ctx, "concurrent-job")
	if err != nil || loaded == nil || len(loaded.Position) == 0 {
		t.Fatalf("final load: err=%v loaded=%+v", err, loaded)
	}
}

// ── Dead letters ─────────────────────────────────────────────────────

// replayHash computes the storage-level record hash for a DLQ record, matching
// what WriteDeadLetter derives when RecordHash is empty.
func replayHash(t *testing.T, rec *storage.DLQRecord) string {
	t.Helper()
	raw, err := json.Marshal(rec.Record)
	if err != nil {
		t.Fatalf("marshal record for hash: %v", err)
	}
	return storage.RecordHashJSON(raw)
}

func testDLQ(t *testing.T, newStore func(t *testing.T) (storage.Storage, func())) {
	s, cleanup := newStore(t)
	defer cleanup()
	ctx := context.Background()

	for i := 0; i < 5; i++ {
		rec := &storage.DLQRecord{
			JobName: "test-pipe",
			Record: core.Record{Operation: core.OpInsert, Data: map[string]any{"id": i}, Metadata: core.Metadata{
				Database: "source_db", Table: "orders", Key: fmt.Sprintf(`{"id":%d}`, i),
				PrimaryKeyColumns: []string{"id"}, FormatContractID: core.FormatContractCanalJSONV1,
			}},
			Error:      "schema mismatch: unknown column",
			ErrorClass: "schema",
			IdentityContext: core.NewDLQIdentityContext(core.Record{Operation: core.OpInsert, Data: map[string]any{"id": i}, Metadata: core.Metadata{
				Database: "source_db", Table: "orders", Key: fmt.Sprintf(`{"id":%d}`, i), PrimaryKeyColumns: []string{"id"},
			}}, "schema mismatch", "target_db", "ods_orders"),
			Attempt:         1,
			PipelineVersion: i + 1,
			DAGNode:         "sink-clickhouse",
		}
		if err := s.WriteDeadLetter(ctx, rec); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}

	items, err := s.ListDeadLetters(ctx, storage.DLQFilter{JobName: "test-pipe", Limit: 10})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(items) != 5 {
		t.Errorf("count = %d, want 5", len(items))
	}
	if items[0].RecordHash == "" {
		t.Fatal("record_hash is empty")
	}

	// Re-writing the same failed record (source replay / restart / rebalance)
	// must refresh the existing row and bump attempt instead of appending a
	// duplicate. This is the (job_name, record_hash) unique key.
	replay := &storage.DLQRecord{
		JobName: "test-pipe",
		Record: core.Record{Operation: core.OpInsert, Data: map[string]any{"id": 0}, Metadata: core.Metadata{
			Database: "source_db", Table: "orders", Key: `{"id":0}`,
			PrimaryKeyColumns: []string{"id"}, FormatContractID: core.FormatContractCanalJSONV1,
		}},
		Error:      "schema mismatch: unknown column (retry)",
		ErrorClass: "schema",
		Attempt:    1,
	}
	if err := s.WriteDeadLetter(ctx, replay); err != nil {
		t.Fatalf("rewrite duplicate: %v", err)
	}
	afterDedup, err := s.ListDeadLetters(ctx, storage.DLQFilter{JobName: "test-pipe", Limit: 10})
	if err != nil {
		t.Fatalf("list after dedup: %v", err)
	}
	if len(afterDedup) != 5 {
		t.Fatalf("duplicate DLQ write created a new row: count = %d, want 5", len(afterDedup))
	}
	var deduped *storage.DLQRecord
	for _, item := range afterDedup {
		if item.RecordHash == replayHash(t, replay) {
			deduped = item
			break
		}
	}
	if deduped == nil {
		t.Fatal("deduplicated row not found by record hash")
	}
	if deduped.Attempt != 2 {
		t.Fatalf("attempt = %d, want 2 after a repeated capture", deduped.Attempt)
	}
	if !strings.Contains(deduped.Error, "retry") {
		t.Fatalf("error not refreshed on duplicate capture: %q", deduped.Error)
	}
	byID, err := s.GetDeadLetterByID(ctx, "test-pipe", items[0].ID)
	if err != nil {
		t.Fatalf("get by id: %v", err)
	}
	if byID == nil || byID.ID != items[0].ID {
		t.Fatalf("get by id returned %+v, want id %d", byID, items[0].ID)
	}
	if byID.RecordHash != items[0].RecordHash || byID.PipelineVersion == 0 || byID.DAGNode != "sink-clickhouse" {
		t.Fatalf("dlq metadata not preserved: %+v", byID)
	}
	if byID.IdentityContext.TargetDatabase != "target_db" || byID.IdentityContext.TargetTable != "ods_orders" || byID.IdentityContext.ReplayProvenance != core.DLQReplayProvenanceNormalFlow {
		t.Fatalf("dlq identity context not preserved: %+v", byID.IdentityContext)
	}
	byID.IdentityContext.ReplayState = core.DLQReplayStateSinkAcked
	byID.IdentityContext.ReplayAttempt = 1
	if err := s.UpdateDeadLetter(ctx, byID); err != nil {
		t.Fatalf("update replay checkpoint: %v", err)
	}
	updated, err := s.GetDeadLetterByID(ctx, "test-pipe", byID.ID)
	if err != nil || updated == nil || updated.IdentityContext.ReplayState != core.DLQReplayStateSinkAcked || updated.IdentityContext.ReplayAttempt != 1 {
		t.Fatalf("updated replay checkpoint = %+v err=%v", updated, err)
	}

	// Count.
	count, err := s.CountDeadLetters(ctx, "test-pipe")
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 5 {
		t.Errorf("count = %d, want 5", count)
	}

	// Filter by error class.
	filtered, _ := s.ListDeadLetters(ctx, storage.DLQFilter{JobName: "test-pipe", ErrorClass: "schema", Limit: 10})
	if len(filtered) != 5 {
		t.Errorf("filtered by class = %d, want 5", len(filtered))
	}

	// Filter by error text contains.
	contains, _ := s.ListDeadLetters(ctx, storage.DLQFilter{JobName: "test-pipe", ErrorContains: "mismatch", Limit: 10})
	if len(contains) != 5 {
		t.Errorf("contains = %d, want 5", len(contains))
	}

	// Limit.
	limited, _ := s.ListDeadLetters(ctx, storage.DLQFilter{JobName: "test-pipe", Limit: 2})
	if len(limited) != 2 {
		t.Errorf("limit = %d, want 2", len(limited))
	}

	// Delete by ID.
	if err := s.DeleteDeadLetterByID(ctx, "test-pipe", items[0].ID); err != nil {
		t.Fatalf("delete by id: %v", err)
	}
	rest, _ := s.ListDeadLetters(ctx, storage.DLQFilter{JobName: "test-pipe", Limit: 10})
	if len(rest) != 4 {
		t.Errorf("after delete by id = %d, want 4", len(rest))
	}

	// Delete by filter.
	n, err := s.DeleteDeadLettersByFilter(ctx, storage.DLQFilter{JobName: "test-pipe", ErrorClass: "schema"})
	if err != nil {
		t.Fatalf("delete by filter: %v", err)
	}
	if n != 4 {
		t.Errorf("deleted = %d, want 4", n)
	}

	// Delete all.
	for i := 0; i < 3; i++ {
		_ = s.WriteDeadLetter(ctx, &storage.DLQRecord{
			JobName: "test-pipe",
			Record:  core.Record{Data: map[string]any{"k": i}},
		})
	}
	if err := s.DeleteAllDeadLetters(ctx, "test-pipe"); err != nil {
		t.Fatalf("delete all: %v", err)
	}
	remaining, _ := s.ListDeadLetters(ctx, storage.DLQFilter{JobName: "test-pipe", Limit: 10})
	if len(remaining) != 0 {
		t.Errorf("remaining = %d, want 0", len(remaining))
	}
}

// testDLQTTLPurge verifies the Until filter purges records at-or-before a cutoff
// and leaves newer records intact. (SPEC §1.5 data retention, ROADMAP A10)
func testDLQTTLPurge(t *testing.T, newStore func(t *testing.T) (storage.Storage, func())) {
	s, cleanup := newStore(t)
	defer cleanup()
	ctx := context.Background()

	for i := 0; i < 3; i++ {
		if err := s.WriteDeadLetter(ctx, &storage.DLQRecord{
			JobName:    "ttl-pipe",
			Record:     core.Record{Data: map[string]any{"id": i}},
			ErrorClass: "transient",
		}); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}

	// Purge with a cutoff in the past → deletes nothing (all records newer).
	past := time.Now().Add(-1 * time.Hour)
	n, err := s.DeleteDeadLettersByFilter(ctx, storage.DLQFilter{JobName: "ttl-pipe", Until: past})
	if err != nil {
		t.Fatalf("past purge: %v", err)
	}
	if n != 0 {
		t.Errorf("past purge deleted %d, want 0", n)
	}
	remaining, _ := s.ListDeadLetters(ctx, storage.DLQFilter{JobName: "ttl-pipe", Limit: 10})
	if len(remaining) != 3 {
		t.Errorf("after past purge = %d, want 3", len(remaining))
	}

	// Purge with cutoff = now → deletes all (all created_at <= now).
	now := time.Now()
	n2, err := s.DeleteDeadLettersByFilter(ctx, storage.DLQFilter{JobName: "ttl-pipe", Until: now})
	if err != nil {
		t.Fatalf("now purge: %v", err)
	}
	if n2 != 3 {
		t.Errorf("now purge deleted %d, want 3", n2)
	}
}

// ── Audit ────────────────────────────────────────────────────────────

func testAudit(t *testing.T, newStore func(t *testing.T) (storage.Storage, func())) {
	s, cleanup := newStore(t)
	defer cleanup()
	ctx := context.Background()

	for i := 0; i < 3; i++ {
		if err := s.WriteAudit(ctx, &storage.AuditEntry{
			Action: "pipeline.start", Method: "POST",
			Path: "/api/v2/pipelines/test/start", Target: "test",
		}); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	entries, err := s.ListAudit(ctx, 10)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(entries) != 3 {
		t.Errorf("count = %d, want 3", len(entries))
	}
	// Default limit.
	def, _ := s.ListAudit(ctx, 0)
	if len(def) != 3 {
		t.Errorf("default limit count = %d, want 3", len(def))
	}
}

// ── Run history ──────────────────────────────────────────────────────

func testRunHistory(t *testing.T, newStore func(t *testing.T) (storage.Storage, func())) {
	s, cleanup := newStore(t)
	defer cleanup()
	ctx := context.Background()

	runID, err := s.RecordRunStart(ctx, "test-pipe")
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	if runID == 0 {
		t.Error("expected non-zero run ID")
	}
	if err := s.RecordRunEnd(ctx, runID, "completed", 100, 95, 5, 0, 5000); err != nil {
		t.Fatalf("end: %v", err)
	}
	runs, err := s.ListRunHistory(ctx, "test-pipe", 10)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(runs) != 1 {
		t.Fatalf("runs = %d, want 1", len(runs))
	}
	r := runs[0]
	if r.Status != "completed" || r.RecordsRead != 100 || r.RecordsWritten != 95 ||
		r.RecordsFailed != 5 || r.RecordsDLQ != 0 || r.DurationMs != 5000 {
		t.Errorf("unexpected run: %+v", r)
	}
	if r.FinishedAt == nil {
		t.Error("expected non-nil finished_at")
	}
	detail := storage.RunError{LastError: "target unavailable", LastErrorCode: "sink_write_failed", LastErrorRemediation: "Restore the target, then replay the DLQ."}
	fixed := time.Date(2026, 12, 5, 2, 0, 0, 123000000, time.UTC)
	detail.CompletedAt = &fixed
	failedID, err := s.RecordRunStart(ctx, "test-pipe")
	if err != nil {
		t.Fatal(err)
	}
	if err = s.RecordRunEnd(ctx, failedID, "failed", 5, 0, 5, 5, 125, detail); err != nil {
		t.Fatal(err)
	}
	if err = s.RecordRunEnd(ctx, failedID, "failed", 5, 0, 5, 5, 125, detail); err != nil {
		t.Fatalf("idempotent completion retry: %v", err)
	}
	nextID, err := s.RecordRunStart(ctx, "test-pipe")
	if err != nil {
		t.Fatal(err)
	}
	if err = s.RecordRunEnd(ctx, nextID, "completed", 5, 5, 0, 0, 50); err != nil {
		t.Fatal(err)
	}
	runs, err = s.ListRunHistory(ctx, "test-pipe", 10)
	if err != nil || len(runs) != 3 {
		t.Fatalf("runs=%+v err=%v", runs, err)
	}
	if runs[0].ID != nextID || runs[0].LastError != "" || runs[1].ID != failedID || runs[1].LastError != detail.LastError || runs[1].LastErrorCode != detail.LastErrorCode || runs[1].LastErrorRemediation != detail.LastErrorRemediation {
		t.Fatalf("run identity/errors lost: %+v / %+v", runs[0], runs[1])
	}
	if err = s.RecordRunEnd(ctx, -1, "failed", 0, 0, 0, 0, 0, detail); err == nil {
		t.Fatal("missing run completion silently accepted")
	}

}

// ── Worker registry ──────────────────────────────────────────────────

func testWorkerRegistry(t *testing.T, newStore func(t *testing.T) (storage.Storage, func())) {
	s, cleanup := newStore(t)
	defer cleanup()
	ctx := context.Background()

	w := &storage.WorkerInfo{
		ID:    "worker-1",
		Host:  "10.0.0.1",
		Port:  9001,
		Slots: 4,
	}
	if err := s.RegisterWorker(ctx, w); err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := s.Heartbeat(ctx, "worker-1"); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	workers, err := s.ListWorkers(ctx)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(workers) != 1 || workers[0].ID != "worker-1" {
		t.Errorf("unexpected: %+v", workers)
	}

	// Re-register = upsert (same ID replaces).
	w2 := &storage.WorkerInfo{
		ID:     "worker-1",
		Host:   "10.0.0.2",
		Port:   9002,
		Slots:  8,
		Labels: map[string]string{"zone": "us-east"},
	}
	if err := s.RegisterWorker(ctx, w2); err != nil {
		t.Fatalf("re-register: %v", err)
	}
	workers, _ = s.ListWorkers(ctx)
	if len(workers) != 1 || workers[0].Host != "10.0.0.2" || workers[0].Slots != 8 {
		t.Errorf("upsert failed: %+v", workers[0])
	}
	if workers[0].Labels["zone"] != "us-east" {
		t.Errorf("labels not persisted: %+v", workers[0].Labels)
	}

	if err := s.DeregisterWorker(ctx, "worker-1"); err != nil {
		t.Fatalf("deregister: %v", err)
	}
	workers, _ = s.ListWorkers(ctx)
	if len(workers) != 0 {
		t.Errorf("after deregister = %d, want 0", len(workers))
	}
}

// ── Task assignments ─────────────────────────────────────────────────

func testTasks(t *testing.T, newStore func(t *testing.T) (storage.Storage, func())) {
	s, cleanup := newStore(t)
	defer cleanup()
	ctx := context.Background()

	task := &storage.TaskAssignment{
		TaskID:   "t-1",
		Pipeline: "p-1",
		WorkerID: "w-1",
		Status:   "pending",
	}
	if err := s.CreateTask(ctx, task); err != nil {
		t.Fatalf("create: %v", err)
	}
	started := time.Now()
	if err := s.UpdateTask(ctx, &storage.TaskAssignment{
		TaskID: "t-1", Status: "running", WorkerID: "w-1", StartedAt: &started,
	}); err != nil {
		t.Fatalf("update: %v", err)
	}
	list, err := s.ListTasks(ctx, "p-1")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(list) != 1 || list[0].Status != "running" {
		t.Errorf("unexpected: %+v", list)
	}

	// PR-D1.2: claim + CAS fencing must be available on every backend.
	if err := s.CreateTask(ctx, &storage.TaskAssignment{
		TaskID: "t-claim", Pipeline: "p-2", Status: "pending",
	}); err != nil {
		t.Fatalf("create claim task: %v", err)
	}
	claimed, err := s.ClaimTask(ctx, "w-claim", nil, time.Second)
	if err != nil || claimed == nil || claimed.TaskID != "t-claim" {
		t.Fatalf("claim: task=%v err=%v", claimed, err)
	}
	if claimed.Generation != 1 || claimed.Attempt != 1 {
		t.Fatalf("claim gen/attempt = %d/%d", claimed.Generation, claimed.Attempt)
	}
	claimed.Status = "completed"
	fin := time.Now()
	claimed.FinishedAt = &fin
	if err := s.CASUpdateTask(ctx, claimed); err != nil {
		t.Fatalf("cas complete: %v", err)
	}
	got, err := s.GetTask(ctx, "t-claim")
	if err != nil || got == nil || got.Status != "completed" {
		t.Fatalf("get after cas: %+v err=%v", got, err)
	}
}

// ── Plugins ──────────────────────────────────────────────────────────

func testPlugins(t *testing.T, newStore func(t *testing.T) (storage.Storage, func())) {
	s, cleanup := newStore(t)
	defer cleanup()
	ctx := context.Background()

	p := &storage.PluginEntry{
		Name: "echo", Kind: "transform",
		WASMPath: "/data/echo.wasm", Version: "1.0.0", Enabled: true,
	}
	if err := s.SavePlugin(ctx, p); err != nil {
		t.Fatalf("save: %v", err)
	}
	got, err := s.GetPlugin(ctx, "echo")
	if err != nil || got == nil || !got.Enabled || got.Kind != "transform" {
		t.Fatalf("get: err=%v got=%+v", err, got)
	}
	list, err := s.ListPlugins(ctx)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(list) != 1 {
		t.Errorf("list len = %d, want 1", len(list))
	}
	// Upsert.
	p2 := &storage.PluginEntry{Name: "echo", Kind: "sink", WASMPath: "/data/echo2.wasm", Version: "2.0.0", Enabled: false}
	if err := s.SavePlugin(ctx, p2); err != nil {
		t.Fatalf("upsert: %v", err)
	}
	got2, _ := s.GetPlugin(ctx, "echo")
	if got2.Kind != "sink" || got2.Version != "2.0.0" || got2.Enabled {
		t.Errorf("upsert not applied: %+v", got2)
	}
	if err := s.DeletePlugin(ctx, "echo"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if got3, _ := s.GetPlugin(ctx, "echo"); got3 != nil {
		t.Error("expected nil after delete")
	}
}

// ── Connection catalog ───────────────────────────────────────────────

func testConnections(t *testing.T, newStore func(t *testing.T) (storage.Storage, func())) {
	s, cleanup := newStore(t)
	defer cleanup()
	ctx := context.Background()

	c := &storage.ConnectionEntry{
		Name: "orders-kafka",
		Kind: "source",
		Type: "kafka",
		Config: map[string]any{
			"brokers":  []any{"redpanda:9092"},
			"topic":    "orders",
			"password": "secret",
		},
	}
	if err := s.SaveConnection(ctx, c); err != nil {
		t.Fatalf("save: %v", err)
	}
	got, err := s.GetConnection(ctx, "orders-kafka")
	if err != nil || got == nil {
		t.Fatalf("get: err=%v got=%+v", err, got)
	}
	if got.Kind != "source" || got.Type != "kafka" || got.Config["topic"] != "orders" {
		t.Fatalf("unexpected connection: %+v", got)
	}
	list, err := s.ListConnections(ctx)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(list) != 1 {
		t.Fatalf("list len = %d, want 1", len(list))
	}

	// Upsert replaces connector config but preserves catalog identity.
	c2 := &storage.ConnectionEntry{
		Name: "orders-kafka",
		Kind: "source",
		Type: "kafka",
		Config: map[string]any{
			"brokers": []any{"redpanda:9092"},
			"topic":   "orders.v2",
		},
	}
	if err := s.SaveConnection(ctx, c2); err != nil {
		t.Fatalf("upsert: %v", err)
	}
	got2, _ := s.GetConnection(ctx, "orders-kafka")
	if got2.Config["topic"] != "orders.v2" {
		t.Fatalf("upsert not applied: %+v", got2)
	}

	testedAt := time.Now().UTC().Truncate(time.Millisecond)
	if err := s.UpdateConnectionHealth(ctx, "orders-kafka", "ok", "", testedAt); err != nil {
		t.Fatalf("update health: %v", err)
	}
	healthy, _ := s.GetConnection(ctx, "orders-kafka")
	if healthy.LastStatus != "ok" || healthy.LastTestedAt == nil {
		t.Fatalf("health not applied: %+v", healthy)
	}

	if err := s.DeleteConnection(ctx, "orders-kafka"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if missing, err := s.GetConnection(ctx, "orders-kafka"); err != nil || missing != nil {
		t.Fatalf("expected nil after delete, err=%v got=%+v", err, missing)
	}
}

// ── Settings ─────────────────────────────────────────────────────────

func testSettings(t *testing.T, newStore func(t *testing.T) (storage.Storage, func())) {
	s, cleanup := newStore(t)
	defer cleanup()
	ctx := context.Background()

	// Missing key → empty, no error.
	val, err := s.GetSetting(ctx, "missing")
	if err != nil {
		t.Fatalf("get missing: %v", err)
	}
	if val != "" {
		t.Errorf("expected empty, got %q", val)
	}
	if err := s.SetSetting(ctx, "k1", "v1"); err != nil {
		t.Fatalf("set: %v", err)
	}
	val, _ = s.GetSetting(ctx, "k1")
	if val != "v1" {
		t.Errorf("got %q", val)
	}
	// Update.
	if err := s.SetSetting(ctx, "k1", "v2"); err != nil {
		t.Fatalf("update: %v", err)
	}
	val, _ = s.GetSetting(ctx, "k1")
	if val != "v2" {
		t.Errorf("got %q after update", val)
	}
	all, err := s.ListSettings(ctx)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if all["k1"] != "v2" {
		t.Errorf("list = %+v", all)
	}
}

// testSecretFields verifies field-level secret encryption when the backend is
// wrapped with SecretFieldStore. Raw backends without a cipher keep plaintext
// for development compatibility; the assertion still proves round-trip.
func testSecretFields(t *testing.T, newStore func(t *testing.T) (storage.Storage, func())) {
	raw, cleanup := newStore(t)
	defer cleanup()
	ctx := context.Background()

	key := make([]byte, 32)
	for i := range key {
		key[i] = 9
	}
	// Encode without importing encoding/base64 into this file's existing imports set
	// by using SpecCipher's Generate helper + explicit override via NewSpecCipher
	// with a known base64 key produced below.
	const keyB64 = "CQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQk=" // 32 x 0x09
	cipher, err := storage.NewSpecCipher("conformance", keyB64, "")
	if err != nil {
		t.Fatalf("NewSpecCipher: %v", err)
	}
	s := storage.NewSecretFieldStore(raw, cipher)

	const secret = "conformance-secret-value"
	if err := s.SaveConnection(ctx, &storage.ConnectionEntry{
		Name:   "secret-conn",
		Kind:   "source",
		Type:   "kafka",
		Config: map[string]any{"password": secret, "topic": "t"},
	}); err != nil {
		t.Fatalf("SaveConnection: %v", err)
	}
	got, err := s.GetConnection(ctx, "secret-conn")
	if err != nil || got == nil || got.Config["password"] != secret {
		t.Fatalf("GetConnection decrypted: err=%v got=%+v", err, got)
	}
	if err := s.SetSetting(ctx, "llm_api_key", secret); err != nil {
		t.Fatalf("SetSetting: %v", err)
	}
	val, err := s.GetSetting(ctx, "llm_api_key")
	if err != nil || val != secret {
		t.Fatalf("GetSetting decrypted: err=%v val=%q", err, val)
	}

	// Direct raw store should not expose plaintext when the wrapper wrote ciphertext.
	rawConn, err := raw.GetConnection(ctx, "secret-conn")
	if err != nil || rawConn == nil {
		t.Fatalf("raw GetConnection: err=%v", err)
	}
	rawPW, _ := rawConn.Config["password"].(string)
	if rawPW == secret || !stringsHasPrefix(rawPW, "enc:v1:conformance:") {
		t.Fatalf("raw password not encrypted: %q", rawPW)
	}
	rawSetting, err := raw.GetSetting(ctx, "llm_api_key")
	if err != nil {
		t.Fatalf("raw GetSetting: %v", err)
	}
	if rawSetting == secret || !stringsHasPrefix(rawSetting, "enc:v1:conformance:") {
		t.Fatalf("raw setting not encrypted: %q", rawSetting)
	}
}

func stringsHasPrefix(s, prefix string) bool {
	return len(s) >= len(prefix) && s[:len(prefix)] == prefix
}

// jsonEqual reports whether two raw JSON documents are semantically equal,
// ignoring key order and whitespace. Needed because backends that store
// position in a JSON column (MySQL JSON type) canonicalize key order.
func jsonEqual(a, b []byte) bool {
	var ja, jb any
	if err := json.Unmarshal(a, &ja); err != nil {
		return false
	}
	if err := json.Unmarshal(b, &jb); err != nil {
		return false
	}
	return reflect.DeepEqual(ja, jb)
}

// itoa is a local strconv.Itoa to avoid pulling strconv into every subtest file.
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

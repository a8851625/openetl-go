package storage_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/storage"
	"github.com/a8851625/openetl-go/internal/etl/storage/backup"
)

func TestPipelineRolloutBackends(t *testing.T) {
	for _, backend := range []struct {
		name string
		open func(*testing.T) (storage.Storage, func())
	}{
		{"sqlite", newSQLiteStore}, {"mysql", newMySQLStore}, {"postgres", newPostgresStore},
	} {
		t.Run(backend.name, func(t *testing.T) {
			t.Run("restore_backup_cipher_scope", func(t *testing.T) { testPipelineRollout(t, backend.open) })
			t.Run("migration41_reopen", func(t *testing.T) { testPipelineCutoverMigration(t, backend.open) })
			t.Run("backup_sql_null_empty_and_proof", func(t *testing.T) { testCutoverBackupSQLFidelity(t, backend.open) })
			for _, point := range []string{"pipeline.cutover", "pipeline.current", "pipeline.version", "checkpoint.delete", "checkpoint.save"} {
				t.Run("atomic_fault_"+point, func(t *testing.T) { testPipelineRolloutFault(t, backend.open, point) })
			}
		})
	}
}

func testCutoverBackupSQLFidelity(t *testing.T, open func(*testing.T) (storage.Storage, func())) {
	s, view, keys := rolloutFixture(t, open)
	ctx := context.Background()
	if err := view.SaveRollout(ctx, "c7-rollout", "cutover", rolloutNewSpec, "updated", keys, false, 0, storage.RolloutExpectation{Version: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SavePipelineVersion(ctx, "c7-rollout", "name: empty-proof"); err != nil {
		t.Fatal(err)
	}
	db, _, _ := recoveryReopener(t, s)
	if _, err := db.Exec("UPDATE pipeline_versions SET cutover_checkpoint='' WHERE pipeline='c7-rollout' AND version=3"); err != nil {
		t.Fatal(err)
	}
	read := func() map[int]sql.NullString {
		t.Helper()
		rows, err := db.Query("SELECT version,cutover_checkpoint FROM pipeline_versions WHERE pipeline='c7-rollout' ORDER BY version")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		values := map[int]sql.NullString{}
		for rows.Next() {
			var version int
			var proof sql.NullString
			if err := rows.Scan(&version, &proof); err != nil {
				t.Fatal(err)
			}
			values[version] = proof
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return values
	}
	before := read()
	if !before[1].Valid || !strings.HasPrefix(before[1].String, "enc:") || before[2].Valid || !before[3].Valid || before[3].String != "" {
		t.Fatal("invalid encrypted/NULL/empty fixture", before)
	}
	snapshot, err := backup.Export(ctx, s, backup.Options{})
	if err != nil {
		t.Fatal(err)
	}
	var encoded bytes.Buffer
	if err := backup.WriteJSON(&encoded, snapshot); err != nil {
		t.Fatal(err)
	}
	decoded, err := backup.ReadJSON(&encoded)
	if err != nil {
		t.Fatal(err)
	}
	if err := backup.Restore(ctx, s, decoded, backup.Options{ClearBeforeRestore: true}); err != nil {
		t.Fatal(err)
	}
	if after := read(); !reflect.DeepEqual(before, after) {
		t.Fatal("portable backup changed raw SQL proof states", before, after)
	}
	bad := *decoded
	bad.Versions = append([]*storage.PipelineVersion(nil), decoded.Versions...)
	for i, version := range bad.Versions {
		if version.Version == 1 {
			copyVersion := *version
			copyVersion.BackupCutoverCheckpointNull = true
			bad.Versions[i] = &copyVersion
		}
	}
	if err := backup.Restore(ctx, s, &bad, backup.Options{ClearBeforeRestore: true}); err == nil {
		t.Fatal("conflicting proof/NULL marker was accepted")
	}
	if after := read(); !reflect.DeepEqual(before, after) {
		t.Fatal("invalid restore changed retained proof", before, after)
	}
}

const rolloutOldSpec = "name: cutover\nsource:\n  type: file\nsink:\n  type: file\n  config:\n    path: old-target\n"
const rolloutNewSpec = "name: cutover\nsource:\n  type: file\nsink:\n  type: file\n  config:\n    path: new-target\n"

func rolloutFixture(t *testing.T, open func(*testing.T) (storage.Storage, func())) (storage.Storage, *storage.PipelineSpecStore, []string) {
	t.Helper()
	s, cleanup := open(t)
	t.Cleanup(cleanup)
	key := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{71}, 32))
	cipher, err := storage.NewSpecCipher("c7-test", key, "")
	if err != nil {
		t.Fatal(err)
	}
	p := storage.NewPipelineSpecStore(s, cipher)
	if err := p.SaveWithID(context.Background(), "c7-rollout", "cutover", rolloutOldSpec, "stopped"); err != nil {
		t.Fatal(err)
	}
	keys := []string{"c7-rollout", "c7-rollout.shard-0", "c7-rollout.shard-1"}
	if err := s.SaveCheckpoint(context.Background(), &storage.CheckpointRecord{JobName: keys[1], Source: "file", Position: json.RawMessage(`{"offset":12,"private":"checkpoint-only"}`), Timestamp: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	return s, p, keys
}

func testPipelineRollout(t *testing.T, open func(*testing.T) (storage.Storage, func())) {
	s, p, keys := rolloutFixture(t, open)
	ctx := context.Background()
	old, _ := s.LoadCheckpoint(ctx, keys[1])
	if err := s.SaveCheckpoint(ctx, &storage.CheckpointRecord{JobName: "another.shard-0", Source: "file", Position: json.RawMessage(`{"offset":99}`), Timestamp: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	if err := p.SaveRollout(ctx, "c7-rollout", "cutover", rolloutNewSpec, "updated", keys, false, 0, storage.RolloutExpectation{Generation: 0, Version: 1}); err != nil {
		t.Fatal(err)
	}
	v, err := p.GetVersion(ctx, "c7-rollout", 1)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(v.CutoverCheckpoint, "enc:v1:c7-test:") || strings.Contains(v.CutoverCheckpoint, "checkpoint-only") {
		t.Fatal("private cutover was not encrypted")
	}
	proof, err := p.ReadCutover(v, "c7-rollout")
	if err != nil || len(proof.Checkpoints) != 1 || !rolloutJSONEqual(proof.Checkpoints[0].Position, old.Position) {
		t.Fatalf("proof=%v err=%v", proof, err)
	}
	copyVersion := *v
	copyVersion.Version++
	if _, err := p.ReadCutover(&copyVersion, "c7-rollout"); !errors.Is(err, storage.ErrCutoverCheckpointUnavailable) {
		t.Fatal("swapped version proof accepted")
	}
	if _, err := p.ReadCutover(v, "another"); !errors.Is(err, storage.ErrCutoverCheckpointUnavailable) {
		t.Fatal("swapped pipeline proof accepted")
	}
	badProof := *proof
	badProof.Keys = append(append([]string(nil), proof.Keys...), "another.shard-0")
	badRaw, _ := json.Marshal(badProof)
	badKey := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{71}, 32))
	badCipher, _ := storage.NewSpecCipher("c7-test", badKey, "")
	badVersion := *v
	badVersion.CutoverCheckpoint, _ = badCipher.Encrypt(string(badRaw))
	if _, err := p.ReadCutover(&badVersion, "c7-rollout"); !errors.Is(err, storage.ErrCutoverCheckpointUnavailable) {
		t.Fatal("cross-pipeline checkpoint proof accepted", err)
	}
	missing, _ := storage.NewSpecCipher("c7-test", "", "")
	if _, err := p.WithCipher(missing).ReadCutover(v, "c7-rollout"); !errors.Is(err, storage.ErrSpecEncryptionKeyUnavailable) {
		t.Fatal("missing cutover key did not fail closed", err)
	}
	nextKey := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{72}, 32))
	rotated, _ := storage.NewSpecCipher("next", nextKey, "c7-test="+badKey)
	if _, err := p.WithCipher(rotated).ReadCutover(v, "c7-rollout"); err != nil {
		t.Fatal("previous cutover key not readable", err)
	}
	p = p.WithCipher(p.Cipher())
	for _, key := range keys[1:] {
		if err := s.SaveCheckpoint(ctx, &storage.CheckpointRecord{JobName: key, Source: "file", Position: json.RawMessage(`{"offset":123}`), Timestamp: time.Now().UTC()}); err != nil {
			t.Fatal(err)
		}
	}
	// A backup carries exact stored bytes; a restored process can still read proof.
	snap, err := backup.Export(ctx, s, backup.Options{})
	if err != nil {
		t.Fatal(err)
	}
	// Restore into the same owned backend, covering its fidelity writer and
	// successful rollback path rather than only exporting it into SQLite.
	restored := s
	if err := backup.Restore(ctx, restored, snap, backup.Options{ClearBeforeRestore: true}); err != nil {
		t.Fatal(err)
	}
	stored, err := restored.GetPipelineVersion(ctx, "c7-rollout", 1)
	if err != nil || stored.CutoverCheckpoint != v.CutoverCheckpoint {
		t.Fatal("backup changed cutover ciphertext", err)
	}
	restoreView := storage.NewPipelineSpecStore(restored)
	// Use the same existing cipher policy after process restart.
	key := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{71}, 32))
	cipher, _ := storage.NewSpecCipher("c7-test", key, "")
	restoreView = restoreView.WithCipher(cipher)
	if err := restoreView.SaveRollout(ctx, "c7-rollout", "cutover", rolloutOldSpec, "rollback", keys, false, 1, storage.RolloutExpectation{Generation: 1, Version: 2}); err != nil {
		t.Fatal(err)
	}
	cp, err := restored.LoadCheckpoint(ctx, keys[1])
	if err != nil || !rolloutJSONEqual(cp.Position, old.Position) || cp.Generation != 2 {
		t.Fatalf("restored=%v err=%v", cp, err)
	}
	if cp, err := restored.LoadCheckpoint(ctx, keys[2]); err != nil || cp != nil {
		t.Fatal("new-only shard checkpoint survived rollback", cp, err)
	}
	if cp, err := restored.LoadCheckpoint(ctx, "another.shard-0"); err != nil || cp == nil {
		t.Fatal("unrelated checkpoint changed", err)
	}
	row, _ := restored.GetPipeline(ctx, "c7-rollout")
	if row.Generation != 2 || row.DesiredState != "stopped" {
		t.Fatalf("row=%v", row)
	}
	// Generation/version competition cannot silently commit another mutation.
	if err := restoreView.SaveRollout(ctx, "c7-rollout", "cutover", rolloutNewSpec, "updated", keys, false, 0, storage.RolloutExpectation{Generation: 1, Version: 2}); !errors.Is(err, storage.ErrPipelineGenerationFenced) {
		t.Fatal("stale rollout accepted", err)
	}
	var portable bytes.Buffer
	snap.FormatVersion = 6
	for _, version := range snap.Versions {
		version.CutoverCheckpoint = ""
	}
	if err := backup.WriteJSON(&portable, snap); err != nil {
		t.Fatal(err)
	}
	if _, err := backup.ReadJSON(&portable); err != nil {
		t.Fatal("legacy format6 rejected", err)
	}
	if err := backup.Restore(ctx, restored, snap, backup.Options{ClearBeforeRestore: true}); err != nil {
		t.Fatal("legacy format6 restore rejected", err)
	}
}

func testPipelineCutoverMigration(t *testing.T, open func(*testing.T) (storage.Storage, func())) {
	s, cleanup := open(t)
	defer cleanup()
	db, reopen, _ := recoveryReopener(t, s)
	ctx := context.Background()
	if _, err := db.Exec("ALTER TABLE pipeline_versions DROP COLUMN cutover_checkpoint"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("DELETE FROM _schema_version WHERE version=41"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		migrated := reopen()
		if _, err := migrated.ListPipelineVersions(ctx, "migration-check"); err != nil {
			migrated.Close()
			t.Fatal("migration/reopen did not restore private column", err)
		}
		migrated.Close()
	}
	// A legacy upgrade can retain an applied DDL while its migration marker
	// is absent. Reopening must preserve the already stored private proof.
	migrated := reopen()
	version, err := migrated.SavePipelineVersion(ctx, "migration-check", "name: migration-check")
	if err != nil {
		t.Fatal(err)
	}
	migrated.Close()
	if _, err := db.Exec("UPDATE pipeline_versions SET cutover_checkpoint='retained-private-proof' WHERE pipeline='migration-check'"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("DELETE FROM _schema_version WHERE version=41"); err != nil {
		t.Fatal(err)
	}
	migrated = reopen()
	defer migrated.Close()
	retained, err := migrated.GetPipelineVersion(ctx, "migration-check", version)
	if err != nil || retained == nil || retained.CutoverCheckpoint != "retained-private-proof" {
		t.Fatal("reapplied migration lost existing private proof", retained, err)
	}
}

func testPipelineRolloutFault(t *testing.T, open func(*testing.T) (storage.Storage, func()), point string) {
	s, p, keys := rolloutFixture(t, open)
	ctx := context.Background()
	if err := p.SaveRollout(ctx, "c7-rollout", "cutover", rolloutNewSpec, "updated", keys, false, 0, storage.RolloutExpectation{Version: 1}); err != nil {
		t.Fatal(err)
	}
	beforeRow, _ := s.GetPipeline(ctx, "c7-rollout")
	beforeVersions, _ := s.ListPipelineVersions(ctx, "c7-rollout")
	beforeCP, _ := s.ListCheckpoints(ctx)
	injector := s.(interface{ SetFailureInjector(func(string) error) })
	injector.SetFailureInjector(func(op string) error {
		if op == point {
			return errors.New("c7 injected failure")
		}
		return nil
	})
	err := p.SaveRollout(ctx, "c7-rollout", "cutover", rolloutOldSpec, "rollback", keys, false, 1, storage.RolloutExpectation{Generation: 1, Version: 2})
	injector.SetFailureInjector(nil)
	if err == nil {
		t.Fatal("injected rollout passed")
	}
	row, _ := s.GetPipeline(ctx, "c7-rollout")
	versions, _ := s.ListPipelineVersions(ctx, "c7-rollout")
	cp, _ := s.ListCheckpoints(ctx)
	if !reflect.DeepEqual(row, beforeRow) || !reflect.DeepEqual(versions, beforeVersions) || !reflect.DeepEqual(cp, beforeCP) {
		t.Fatal("failed transaction changed current/version/proof/checkpoint/fence")
	}
}

func TestPipelineRolloutProofLimitsAndLegacy(t *testing.T) {
	s, p, keys := rolloutFixture(t, newSQLiteStore)
	ctx := context.Background()
	if err := s.SaveCheckpoint(ctx, &storage.CheckpointRecord{JobName: keys[1], Source: "file", Position: json.RawMessage(`{"data":"` + strings.Repeat("x", storage.MaxCutoverCheckpointBytes) + `"}`), Timestamp: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	err := p.SaveRollout(ctx, "c7-rollout", "cutover", rolloutNewSpec, "updated", keys, false, 0, storage.RolloutExpectation{Version: 1})
	if err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatal("oversized checkpoint accepted", err)
	}
	if versions, _ := p.Versions(ctx, "c7-rollout"); len(versions) != 1 {
		t.Fatal("oversized proof changed current version")
	}
	if _, err := s.SavePipelineVersion(ctx, "c7-rollout", rolloutNewSpec); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteCheckpoint(ctx, keys[1]); err != nil {
		t.Fatal(err)
	}
	if err := p.SaveRollout(ctx, "c7-rollout", "cutover", rolloutOldSpec, "rollback", keys, false, 1, storage.RolloutExpectation{Version: 2}); !errors.Is(err, storage.ErrCutoverCheckpointUnavailable) {
		t.Fatal("legacy target rollback accepted without proof", err)
	}
}

func rolloutJSONEqual(left, right []byte) bool {
	var a, b any
	first, second := json.NewDecoder(bytes.NewReader(left)), json.NewDecoder(bytes.NewReader(right))
	first.UseNumber()
	second.UseNumber()
	return first.Decode(&a) == nil && second.Decode(&b) == nil && reflect.DeepEqual(a, b)
}

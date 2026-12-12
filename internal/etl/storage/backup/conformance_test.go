package backup_test

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/storage"
	"github.com/a8851625/openetl-go/internal/etl/storage/backup"
	"github.com/a8851625/openetl-go/internal/etl/storage/mysql"
	"github.com/a8851625/openetl-go/internal/etl/storage/postgres"
	"github.com/a8851625/openetl-go/internal/etl/storage/sqlite"
	"github.com/a8851625/openetl-go/internal/etl/storage/sqlstore"
	"github.com/google/uuid"
)

type restoreBackend interface {
	storage.Storage
	SetFailureInjector(func(string) error)
	SavePipelineWithVersion(context.Context, *storage.PipelineRow, string) error
}

// Dedicated DSNs must name empty throwaway databases. The e2e scripts start
// fresh containers; a populated database is refused before any destructive test.
func TestBackupRestoreConformance(t *testing.T) {
	for _, backend := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			ctx := context.Background()
			var s restoreBackend
			var err error
			switch backend {
			case "sqlite":
				s, err = sqlite.New(filepath.Join(t.TempDir(), "restore.db"))
			case "mysql", "postgres":
				dsn := os.Getenv("BACKUP_TEST_" + strings.ToUpper(backend) + "_DSN")
				if dsn == "" {
					if os.Getenv("BACKUP_TEST_REQUIRED") == backend {
						t.Fatal("required backup conformance DSN is missing")
					}
					t.Skip("dedicated BACKUP_TEST_" + strings.ToUpper(backend) + "_DSN is not set")
				}
				if backend == "mysql" {
					s, err = mysql.New(dsn)
				} else {
					s, err = postgres.New(ctx, dsn)
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Close() })
			counts, err := s.(storage.RetentionPurger).CountObjects(ctx)
			if err != nil || counts != (storage.ObjectCounts{}) {
				t.Fatalf("refusing nonempty backup test database: counts=%+v err=%v", counts, err)
			}
			reset := func(t *testing.T) {
				t.Helper()
				s.SetFailureInjector(nil)
				if err := backup.Restore(ctx, s, &backup.Snapshot{FormatVersion: 2}, backup.Options{ClearBeforeRestore: true}); err != nil {
					t.Fatal(err)
				}
			}

			t.Run("diagnostic_fidelity_and_atomic_restore", func(t *testing.T) {
				reset(t)
				d := s.(storage.DiagnosticStore)
				event := &storage.DiagnosticEvent{ID: 9001, PipelineID: uuid.NewString(), RunID: uuid.NewString(), RunHistoryID: 42, BatchID: uuid.NewString(), Kind: "checkpoint", Outcome: "success", PositionSHA256: strings.Repeat("a", 64), CreatedAt: time.Now().UTC().Truncate(time.Millisecond)}
				if err := s.(interface {
					WithTx(context.Context, func(context.Context) error) error
				}).WithTx(ctx, func(txCtx context.Context) error { return d.WriteDiagnosticEventFidelity(txCtx, event) }); err != nil {
					t.Fatal(err)
				}
				snap, err := backup.Export(ctx, s, backup.Options{})
				if err != nil || snap.FormatVersion != backup.FormatVersion || snap.Counts.DiagnosticEvents != 1 {
					t.Fatalf("export=%+v err=%v", snap, err)
				}
				var out strings.Builder
				if err = backup.WriteJSON(&out, snap); err != nil {
					t.Fatal(err)
				}
				decoded, err := backup.ReadJSON(strings.NewReader(out.String()))
				if err != nil {
					t.Fatal(err)
				}
				if err = backup.Restore(ctx, s, decoded, backup.Options{ClearBeforeRestore: true}); err != nil {
					t.Fatal(err)
				}
				after, err := backup.Export(ctx, s, backup.Options{})
				if err != nil || !reflect.DeepEqual(after.DiagnosticEvents, snap.DiagnosticEvents) {
					t.Fatalf("fidelity=%+v err=%v", after.DiagnosticEvents, err)
				}
				for _, failAt := range []string{"backup.wipe.diagnostic_events", "backup.restore.diagnostic_events"} {
					s.SetFailureInjector(func(op string) error {
						if op == failAt {
							return errors.New("injected diagnostic restore")
						}
						return nil
					})
					err = backup.Restore(ctx, s, decoded, backup.Options{ClearBeforeRestore: true})
					s.SetFailureInjector(nil)
					if err == nil {
						t.Fatal("restore fault ignored")
					}
					after, err = backup.Export(ctx, s, backup.Options{})
					if err != nil || !reflect.DeepEqual(after.DiagnosticEvents, snap.DiagnosticEvents) {
						t.Fatal("failed restore changed diagnostic rows")
					}
				}
				next := *event
				next.ID = 0
				next.BatchID = uuid.NewString()
				if err = d.WriteDiagnosticEvent(ctx, &next, 24*time.Hour, 10000); err != nil || next.ID <= 9001 {
					t.Fatalf("sequence=%d err=%v", next.ID, err)
				}
				if err = backup.Restore(ctx, s, &backup.Snapshot{FormatVersion: 3}, backup.Options{ClearBeforeRestore: true}); err != nil {
					t.Fatal(err)
				}
				after, err = backup.Export(ctx, s, backup.Options{})
				if err != nil || len(after.DiagnosticEvents) != 0 {
					t.Fatal("legacy backup compatibility")
				}
				legacy4 := *snap
				legacy4.FormatVersion = 4
				blob, err := json.Marshal(&legacy4)
				if err != nil {
					t.Fatal(err)
				}
				decoded, err = backup.ReadJSON(strings.NewReader(string(blob)))
				if err != nil {
					t.Fatal("format 4 cannot be read", err)
				}
				if err := backup.Restore(ctx, s, decoded, backup.Options{ClearBeforeRestore: true}); err != nil {
					t.Fatal(err)
				}
				after, err = backup.Export(ctx, s, backup.Options{})
				if err != nil || !reflect.DeepEqual(after.DiagnosticEvents, snap.DiagnosticEvents) {
					t.Fatal("format 4 diagnostic fidelity")
				}
			})

			t.Run("recovery_sql_null_and_json_shape_fidelity", func(t *testing.T) {
				reset(t)
				db := s.(interface{ DB() *sql.DB }).DB()
				var dialect sqlstore.Dialect = sqlstore.SQLiteDialect{}
				if backend == "mysql" {
					dialect = sqlstore.MySQLDialect{}
				} else if backend == "postgres" {
					dialect = sqlstore.PostgresDialect{}
				}
				cases := []struct {
					context, tracking any
				}{
					{nil, nil}, // Pre-migration rows, with no invented association.
					{`{}`, ""},
					{`null`, ""}, // Stored JSON null is distinct from SQL NULL.
					{`{"connection_known":false}`, nil},
					{`{"endpoint":"sink","connection_known":true,"connection_name":"warehouse","legacy_extra":"retained"}`, "bookkeeping failure"},
				}
				for i, c := range cases {
					job := fmt.Sprintf("recovery-sql-%d", i)
					if err := s.WriteDeadLetter(ctx, &storage.DLQRecord{JobName: job, Record: core.Record{Data: map[string]any{"id": i}}}); err != nil {
						t.Fatal(err)
					}
					if _, err := db.ExecContext(ctx, dialect.Bind("UPDATE dead_letters SET recovery_context_json=?,recovery_tracking_error=? WHERE job_name=?"), c.context, c.tracking, job); err != nil {
						t.Fatal(err)
					}
				}
				type rawRecovery struct {
					context, tracking sql.NullString
				}
				readRaw := func() []rawRecovery {
					t.Helper()
					var out []rawRecovery
					for i := range cases {
						var row rawRecovery
						if err := db.QueryRowContext(ctx, dialect.Bind("SELECT recovery_context_json,recovery_tracking_error FROM dead_letters WHERE job_name=?"), fmt.Sprintf("recovery-sql-%d", i)).Scan(&row.context, &row.tracking); err != nil {
							t.Fatal(err)
						}
						out = append(out, row)
					}
					return out
				}
				before := readRaw()
				file := filepath.Join(t.TempDir(), "recovery-null-v3.json")
				if _, err := backup.ExportFile(ctx, s, file, backup.Options{}); err != nil {
					t.Fatal(err)
				}
				snap, err := backup.ReadFile(file)
				if err != nil {
					t.Fatal(err)
				}
				if err := backup.Restore(ctx, s, snap, backup.Options{ClearBeforeRestore: true}); err != nil {
					t.Fatal(err)
				}
				if got := readRaw(); !reflect.DeepEqual(before, got) {
					t.Fatalf("raw recovery SQL changed: before=%+v after=%+v", before, got)
				}
				// Conflicting backup metadata must fail atomically, not erase a
				// known recovery context or a retained tracking error.
				for _, mutate := range []func(*storage.DLQRecord){
					func(r *storage.DLQRecord) { r.BackupRecoveryContextNull = true },
					func(r *storage.DLQRecord) { r.BackupRecoveryContextJSON = json.RawMessage(`{}`) },
					func(r *storage.DLQRecord) { r.BackupRecoveryTrackingErrorNull = true },
				} {
					bad := *snap
					bad.DeadLetters = append([]*storage.DLQRecord(nil), snap.DeadLetters...)
					last := *bad.DeadLetters[len(bad.DeadLetters)-1]
					mutate(&last)
					bad.DeadLetters[len(bad.DeadLetters)-1] = &last
					if err := backup.Restore(ctx, s, &bad, backup.Options{ClearBeforeRestore: true}); err == nil {
						t.Fatal("conflicting recovery backup metadata accepted")
					}
					if got := readRaw(); !reflect.DeepEqual(before, got) {
						t.Fatal("failed restore changed raw recovery SQL")
					}
				}
			})

			t.Run("recovery_v3_streaming_fidelity_and_failure_atomicity", func(t *testing.T) {
				reset(t)
				snap := fidelityFixture()
				snap.FormatVersion = 3
				start := snap.Pipelines[0].CreatedAt
				end := snap.Pipelines[0].UpdatedAt
				eventID := "a9c53bc1-d2e3-4c28-9716-c85ea039f08a"
				opID := "b3799575-65aa-4f91-8c80-738b37e84511"
				snap.DeadLetters[0].RecoveryEventID = eventID
				snap.DeadLetters[0].RecoveryOperationID = opID
				snap.DeadLetters[0].RecoveryContext = core.RecoveryCaptureContext{Endpoint: "dag_node", NodeID: "write-orders", ConnectionName: "warehouse", ConnectionKnown: true, SpecVersion: 7}
				snap.RecoveryEvents = []*storage.RecoveryEvent{
					{ID: eventID, ScopeKey: strings.Repeat("1", 64), PipelineID: "pipeline-42", PipelineName: "orders", Endpoint: "dag_node", NodeID: "write-orders", ConnectionName: "warehouse", ConnectionKnown: true, SpecVersion: 7, ErrorClass: "transient", FirstError: "sink unavailable", State: "replaying", OpenedAt: start, AttemptCount: 4, RecordCount: 2, ReplayedRows: 1},
					{ID: "c76db805-e613-48fd-be7e-9d29293073e5", ScopeKey: strings.Repeat("2", 64), PipelineID: "deleted-pipeline", PipelineName: "removed display", Endpoint: "sink", State: "abandoned", OpenedAt: start, ClosedAt: &end, AttemptCount: 1, RecordCount: 1, AbandonedRows: 1},
				}
				snap.RecoveryOperations = []*storage.RecoveryOperation{
					{ID: opID, EventID: eventID, PipelineID: "pipeline-42", DLQRowID: 71, RecordHash: "retained-hash", Kind: "replay", State: "acked", StartedAt: start, AcknowledgedAt: &end},
					{ID: "c9ae947a-406b-490b-a517-a2c0aa8d06e2", EventID: eventID, PipelineID: "pipeline-42", DLQRowID: 70, RecordHash: "prior-row", Kind: "replay", State: "failed", Error: "historical outage", StartedAt: start, FinishedAt: &end},
					{ID: "d8d414bd-e74d-4d06-967a-5ef3088c66e6", PipelineID: "deleted-pipeline", DLQRowID: 68, RecordHash: "unknown-row", Kind: "retention", State: "abandoned", StartedAt: start, FinishedAt: &end},
				}
				opts := backup.Options{ClearBeforeRestore: true, PluginsDir: t.TempDir()}
				if err := backup.Restore(ctx, s, snap, opts); err != nil {
					t.Fatal(err)
				}
				file := filepath.Join(t.TempDir(), "recovery-v3.json")
				counts, err := backup.ExportFile(ctx, s, file, backup.Options{})
				if err != nil || counts != backup.CountSnapshot(snap) {
					t.Fatalf("streamed counts=%+v err=%v", counts, err)
				}
				streamed, err := backup.ReadFile(file)
				if err != nil {
					t.Fatal(err)
				}
				assertSnapshotPayload(t, snap, streamed)
				if err := backup.Restore(ctx, s, streamed, opts); err != nil {
					t.Fatal(err)
				}
				restored := exportForRestoreTest(t, s)
				assertSnapshotPayload(t, streamed, restored)
				record, err := s.(storage.RecoveryStore).GetRecoveryEvent(ctx, eventID)
				if err != nil || record.DLQOpenRows != 1 || record.State != "replaying" {
					t.Fatalf("restored live association=%+v err=%v", record, err)
				}
				for _, failAt := range []string{"backup.wipe.recovery_events", "backup.restore.recovery_operations"} {
					s.SetFailureInjector(func(point string) error {
						if point == failAt {
							return errors.New("fixture recovery restore failure")
						}
						return nil
					})
					err := backup.Restore(ctx, s, streamed, opts)
					s.SetFailureInjector(nil)
					if err == nil {
						t.Fatalf("%s did not fail", failAt)
					}
					assertSnapshotPayload(t, restored, exportForRestoreTest(t, s))
				}
			})

			t.Run("encrypted_connection_references_after_restore", func(t *testing.T) {
				reset(t)
				cipher, err := storage.NewSpecCipher("refs", resolverKey(4), "")
				if err != nil {
					t.Fatal(err)
				}
				if err := s.SaveConnection(ctx, &storage.ConnectionEntry{Name: "restore-target", Kind: "sink", Type: "mysql"}); err != nil {
					t.Fatal(err)
				}
				if err := storage.NewPipelineSpecStore(s, cipher).SaveWithID(ctx, "restore-ref", "restore ref", "sink: {type: mysql, connection: restore-target}", "stopped"); err != nil {
					t.Fatal(err)
				}
				snap := exportForRestoreTest(t, s)
				if err := backup.Restore(ctx, s, snap, backup.Options{ClearBeforeRestore: true}); err != nil {
					t.Fatal(err)
				}
				assertSnapshotPayload(t, snap, exportForRestoreTest(t, s))
				report, err := s.(storage.ConnectionReferenceStore).ConnectionReferences(ctx, "restore-target")
				if err != nil || !report.Known || len(report.References) != 1 || report.References[0].PipelineID != "restore-ref" {
					t.Fatalf("restored reference = %+v, err=%v", report, err)
				}
				if err := s.DeleteConnection(ctx, "restore-target"); !errors.Is(err, storage.ErrConnectionReferenceConflict) {
					t.Fatalf("restore lost deletion protection: %v", err)
				}
			})

			t.Run("id_keyed_and_legacy_history_export", func(t *testing.T) {
				reset(t)
				p := &storage.PipelineRow{ID: "pipeline-42", Name: "orders", Status: "stopped", SpecYAML: "name: orders"}
				for i := 0; i < 2; i++ {
					if err := s.SavePipelineWithVersion(ctx, p, p.SpecYAML); err != nil {
						t.Fatal(err)
					}
				}
				for _, key := range []string{p.Name, "deleted-pipeline"} {
					if _, err := s.SavePipelineVersion(ctx, key, "historical YAML"); err != nil {
						t.Fatal(err)
					}
				}
				snap := exportForRestoreTest(t, s)
				if len(snap.Versions) != 4 {
					t.Fatalf("lost ID-keyed, legacy or orphaned history: %+v", snap.Versions)
				}
				if err := backup.Restore(ctx, s, snap, backup.Options{ClearBeforeRestore: true}); err != nil {
					t.Fatal(err)
				}
				assertSnapshotPayload(t, snap, exportForRestoreTest(t, s))
			})

			for _, wrapped := range []bool{false, true} {
				t.Run(fmt.Sprintf("fidelity_and_rollback/wrapped=%t", wrapped), func(t *testing.T) {
					reset(t)
					var view storage.Storage = s
					if wrapped {
						cipher, err := storage.NewSpecCipher("k1", resolverKey(3), "")
						if err != nil {
							t.Fatal(err)
						}
						view = storage.NewSecretFieldStore(s, cipher)
					}
					snap := fidelityFixture()
					opts := backup.Options{ClearBeforeRestore: true, PluginsDir: t.TempDir()}
					if err := backup.Restore(ctx, view, snap, opts); err != nil {
						t.Fatal(err)
					}
					before := exportForRestoreTest(t, view)
					assertSnapshotPayload(t, snap, before)
					oldPath := before.Plugins[0].WASMPath
					assertRestoredArtifact(t, opts.PluginsDir, oldPath, snap.PluginArtifacts["parser"])
					if snap.Plugins[0].WASMPath != "/old-host/parser.wasm" {
						t.Fatal("restore mutated the input snapshot")
					}

					// Abort after some DELETEs, early INSERTs, and late INSERTs.
					// A failed SQL operation must retain every old row and artifact.
					for _, failAt := range []string{"backup.wipe.pipelines", "backup.restore.checkpoints", "backup.restore.connections"} {
						t.Run(failAt, func(t *testing.T) {
							injected := errors.New("injected restore failure")
							hit := false
							s.SetFailureInjector(func(op string) error {
								if op == failAt {
									hit = true
									return injected
								}
								return nil
							})
							bad := fidelityFixture()
							bad.Pipelines[0].SpecYAML = "replacement that must roll back"
							bad.PluginArtifacts["parser"] = base64.StdEncoding.EncodeToString([]byte("replacement WASM"))
							err := backup.Restore(ctx, view, bad, opts)
							s.SetFailureInjector(nil)
							if !hit || !errors.Is(err, injected) {
								t.Fatalf("failure hook not reached: hit=%t err=%v", hit, err)
							}
							after := exportForRestoreTest(t, view)
							assertSnapshotPayload(t, before, after)
							if after.Plugins[0].WASMPath != oldPath {
								t.Fatal("failed restore switched live artifact path")
							}
							assertRestoredArtifact(t, opts.PluginsDir, oldPath, snap.PluginArtifacts["parser"])
						})
					}
					// Exercise a real backend constraint failure, not only hooks.
					bad := fidelityFixture()
					bad.Versions = append(bad.Versions, bad.Versions[0])
					if err := backup.Restore(ctx, view, bad, opts); err == nil {
						t.Fatal("duplicate historical ID was silently accepted")
					}
					assertSnapshotPayload(t, before, exportForRestoreTest(t, view))
					if err := backup.Restore(ctx, view, snap, opts); err != nil {
						t.Fatalf("retry: %v", err)
					}
					assertSnapshotPayload(t, snap, exportForRestoreTest(t, view))
					assertNextGeneratedIDs(t, s, snap)
				})
			}

			t.Run("legacy_v1_and_unversioned", func(t *testing.T) {
				for _, version := range []int{0, 1} {
					reset(t)
					snap := fidelityFixture()
					snap.FormatVersion = version
					snap.PluginArtifacts = nil
					snap.Pipelines[0].DesiredState = ""
					snap.Pipelines[0].ObservedState = ""
					blob, err := json.Marshal(snap)
					if err != nil {
						t.Fatal(err)
					}
					decoded, err := backup.ReadJSON(strings.NewReader(string(blob)))
					if err != nil {
						t.Fatal(err)
					}
					dir := t.TempDir()
					opts := backup.Options{ClearBeforeRestore: true, PluginsDir: dir}
					if err := backup.Restore(ctx, s, decoded, opts); err == nil {
						t.Fatal("v1 without its original WASM files must fail before mutation")
					}
					if err := os.WriteFile(filepath.Join(dir, "parser.wasm"), []byte("\x00asm\x01\x00\x00\x00"), 0o600); err != nil {
						t.Fatal(err)
					}
					if err := backup.Restore(ctx, s, decoded, opts); err != nil {
						t.Fatalf("v%d: %v", version, err)
					}
					got := exportForRestoreTest(t, s)
					if got.Pipelines[0].DesiredState != "running" || got.Pipelines[0].ObservedState != "failed" {
						t.Fatalf("legacy lifecycle mapping: %+v", got.Pipelines[0])
					}
					if got.Versions[1].ID != 47 || got.Versions[1].Version != 7 {
						t.Fatalf("v1 version gaps/IDs changed: %+v", got.Versions)
					}
				}
			})
		})
	}
}

func fidelityFixture() *backup.Snapshot {
	// Millisecond precision is representable by all three advertised schemas.
	start := time.Date(2026, 8, 7, 12, 13, 14, 123000000, time.UTC)
	end := start.Add(4321 * time.Millisecond)
	return &backup.Snapshot{
		FormatVersion: 2,
		Pipelines:     []*storage.PipelineRow{{ID: "pipeline-42", Name: "orders", SpecYAML: "name: orders\n", Status: "failed", DesiredState: "running", ObservedState: "failed", Generation: 12, RestoreError: "historical recovery error", CreatedAt: start, UpdatedAt: end}},
		Versions: []*storage.PipelineVersion{
			{ID: 41, Pipeline: "pipeline-42", Version: 3, SpecYAML: "first retained YAML", CreatedAt: start},
			{ID: 47, Pipeline: "pipeline-42", Version: 7, SpecYAML: "latest retained YAML", CreatedAt: end},
		},
		Checkpoints: []*storage.CheckpointRecord{{JobName: "pipeline-42", Source: "mysql_cdc", Generation: 12, Position: json.RawMessage(`{"name":"binlog.000123","pos":98765}`), Timestamp: start, UpdatedAt: end}},
		DeadLetters: []*storage.DLQRecord{{ID: 71, JobName: "pipeline-42", Record: core.Record{Operation: core.OpUpdate, Data: map[string]any{"id": "order-23", "amount": 15}, Metadata: core.Metadata{Table: "orders", PrimaryKeyColumns: []string{"id"}}}, Error: "sink unavailable", ErrorClass: "sink", Attempt: 4, RecordHash: "retained-hash", PipelineVersion: 7, DAGNode: "write-orders", CreatedAt: start, IdentityContext: core.DLQIdentityContext{RawPayload: `{"id":"order-23","amount":15}`, PayloadEncoding: core.DLQPayloadEncodingSourceBytes, PrimaryKeyColumns: []string{"id"}, SourceTable: "orders", TargetTable: "ods_orders", ReplayProvenance: core.DLQReplayProvenanceNormalFlow, ReplayState: core.DLQReplayStateSinkAcked, ReplayAttempt: 2, SinkAcknowledgedAt: &end}}},
		AuditLogs:   []*storage.AuditEntry{{ID: 83, Action: "pipeline.start", Method: "POST", Path: "/api/v2/pipelines/orders/start", Target: "pipeline-42", Remote: "127.0.0.1", CreatedAt: start}},
		RunHistory: []*storage.RunRecord{
			{ID: 91, RunError: storage.RunError{LastError: "sink unavailable", LastErrorCode: "sink_write_failed", LastErrorRemediation: "Repair and replay."}, JobName: "pipeline-42", Status: "failed", StartedAt: start, FinishedAt: &end, DurationMs: 4321, RecordsRead: 111, RecordsWritten: 105, RecordsFailed: 6, RecordsDLQ: 4},
			{ID: 96, JobName: "deleted-pipeline", Status: "running", StartedAt: end},
		},
		Workers:         []*storage.WorkerInfo{{ID: "worker-a", Host: "127.0.0.1", Port: 9000, Slots: 3, Status: "offline", Labels: map[string]string{"zone": "a"}, LastHeartbeat: start, RegisteredAt: start}},
		Tasks:           []*storage.TaskAssignment{{ID: 107, TaskID: "task-a", Pipeline: "pipeline-42", WorkerID: "worker-a", Status: "failed", ShardIndex: 1, ShardTotal: 3, Generation: 5, Attempt: 2, LeaseExpiresAt: &end, LastError: "lease expired", RequiredLabels: map[string]string{"zone": "a"}, AssignedAt: &start, StartedAt: &start, FinishedAt: &end}},
		Plugins:         []*storage.PluginEntry{{Name: "parser", Kind: "transform", WASMPath: "/old-host/parser.wasm", Version: "1.2.3", ABI: "openetl:v1", MinRuntimeVersion: "0.2.0", ManifestJSON: `{"name":"parser"}`, ManifestValidated: false, Enabled: true, InstalledAt: start}},
		PluginArtifacts: map[string]string{"parser": base64.StdEncoding.EncodeToString([]byte("\x00asm\x01\x00\x00\x00"))},
		Connections:     []*storage.ConnectionEntry{{Name: "warehouse", Kind: "sink", Type: "jdbc", Config: map[string]any{"dsn": "enc:v1:retained-ciphertext", "batch_size": 123}, LastStatus: "failed", LastError: "network unavailable", LastTestedAt: &start, CreatedAt: start, UpdatedAt: end}},
		Settings:        map[string]string{"llm.api_key": "enc:v1:retained-setting", "ui.language": "zh"},
	}
}

func exportForRestoreTest(t *testing.T, s storage.Storage) *backup.Snapshot {
	t.Helper()
	snap, err := backup.Export(context.Background(), s, backup.Options{})
	if err != nil {
		t.Fatal(err)
	}
	return snap
}

func assertSnapshotPayload(t *testing.T, want, got *backup.Snapshot) {
	t.Helper()
	// Compare every persisted field; only artifact paths change on relocation.
	canonical := func(snap *backup.Snapshot) map[string]any {
		blob, err := json.Marshal(snap)
		if err != nil {
			t.Fatal(err)
		}
		var value map[string]any
		if err := json.Unmarshal(blob, &value); err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{"created_at", "backend", "schema_versions", "counts", "format_version"} {
			delete(value, key)
		}
		for key, items := range value {
			// v1/in-memory snapshots may encode an empty table as null;
			// the streaming writer emits [] (or {} for settings).
			if items == nil {
				if key == "settings" {
					value[key] = map[string]any{}
				} else {
					value[key] = []any{}
				}
				continue
			}
			if rows, ok := items.([]any); ok {
				for _, row := range rows {
					// PostgreSQL timestamptz returns the same instant in the
					// client's timezone. Compare actual timestamps, not offsets.
					fields := row.(map[string]any)
					for _, field := range []string{"created_at", "updated_at", "timestamp", "started_at", "finished_at", "registered_at", "last_heartbeat", "assigned_at", "lease_expires_at", "last_tested_at", "installed_at", "opened_at", "closed_at", "sink_acknowledged_at"} {
						if encoded, ok := fields[field].(string); ok {
							instant, err := time.Parse(time.RFC3339Nano, encoded)
							if err != nil {
								t.Fatal(err)
							}
							fields[field] = instant.UTC().Format(time.RFC3339Nano)
						}
					}
					if key == "plugins" {
						delete(fields, "wasm_path")
					}
				}
				sort.Slice(rows, func(i, j int) bool {
					a, _ := json.Marshal(rows[i])
					b, _ := json.Marshal(rows[j])
					return string(a) < string(b)
				})
			}
		}
		return value
	}
	w, g := canonical(want), canonical(got)
	for table, expected := range w {
		if !reflect.DeepEqual(expected, g[table]) {
			t.Errorf("%s content changed:\nwant=%v\ngot=%v", table, expected, g[table])
		}
	}
}

func assertRestoredArtifact(t *testing.T, root, path, encoded string) {
	t.Helper()
	rel, err := filepath.Rel(root, path)
	if err != nil || filepath.IsAbs(rel) || strings.HasPrefix(rel, "..") {
		t.Fatalf("restored path escapes destination: %q", path)
	}
	b, err := os.ReadFile(path)
	if err != nil || base64.StdEncoding.EncodeToString(b) != encoded {
		t.Fatalf("restored artifact mismatch: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm()&0o077 != 0 {
		t.Fatalf("restored artifact permissions: %v %v", info, err)
	}
}

func assertNextGeneratedIDs(t *testing.T, s storage.Storage, before *backup.Snapshot) {
	t.Helper()
	ctx := context.Background()
	version, err := s.SavePipelineVersion(ctx, "pipeline-42", "new version after restore")
	if err != nil || version != 8 {
		t.Fatalf("next version=%d err=%v", version, err)
	}
	if err := s.WriteDeadLetter(ctx, &storage.DLQRecord{JobName: "pipeline-42", Record: core.Record{Data: map[string]any{"new": true}}}); err != nil {
		t.Fatal(err)
	}
	if err := s.WriteAudit(ctx, &storage.AuditEntry{Action: "after.restore"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RecordRunStart(ctx, "pipeline-42"); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateTask(ctx, &storage.TaskAssignment{TaskID: "task-after", Pipeline: "pipeline-42", Status: "pending", ShardTotal: 1}); err != nil {
		t.Fatal(err)
	}
	after := exportForRestoreTest(t, s)
	maxID := func(rows any) int64 {
		v := reflect.ValueOf(rows)
		var max int64
		for i := 0; i < v.Len(); i++ {
			id := v.Index(i).Elem().FieldByName("ID").Int()
			if id > max {
				max = id
			}
		}
		return max
	}
	for _, pair := range [][2]any{{before.Versions, after.Versions}, {before.DeadLetters, after.DeadLetters}, {before.AuditLogs, after.AuditLogs}, {before.RunHistory, after.RunHistory}, {before.Tasks, after.Tasks}} {
		if maxID(pair[1]) <= maxID(pair[0]) {
			t.Errorf("auto-ID sequence did not advance: %T", pair[0])
		}
	}
}

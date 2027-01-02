package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/storage"
)

// Dialect renders the small set of SQL differences between SQLite, MySQL, and
// PostgreSQL. Store methods use SQLite-style ? placeholders and common SQL
// fragments; the dialect converts them at execution time.
type Dialect interface {
	Bind(query string) string
	Now() string
	PipelineUpsert() string
	CheckpointUpsert() string
	FencedCheckpointUpsert() string
	WorkerUpsert() string
	PluginUpsert() string
	ConnectionUpsert() string
	SettingUpsert() string
	SettingKeyColumn() string
	// SchemaContractUpsert (CH-C2) upserts one (pipeline, version)
	// contract row; dialects differ only in upsert syntax.
	SchemaContractUpsert() string
	// InsertIgnore renders a conflict-tolerant INSERT used by restore.
	InsertIgnore(table, columns, placeholders string) string
	// DeadLetterUpsert inserts a dead-letter row and, when the same
	// (job_name, record_hash) already exists, refreshes it and increments
	// attempt instead of appending a duplicate. Requires the unique index
	// created by ensureDeadLetterHashUniqueness.
	DeadLetterUpsert() string
	BoolValue(v bool) any
	RunHistoryInsertReturningID() bool
	// SupportsDeleteLimit reports whether DELETE ... LIMIT N is legal.
	// PostgreSQL returns false and requires a ctid/subquery form.
	SupportsDeleteLimit() bool
}

// Store implements storage.Storage with one shared SQL code path.
type Store struct {
	db              *sql.DB
	readDB          *sql.DB // optional read-only connection pool (WAL concurrent reads); falls back to db when nil
	dialect         Dialect
	failureMu       sync.RWMutex
	failureInjector func(operation string) error
	referenceCipher atomic.Pointer[storage.SpecCipher]
}

func New(db *sql.DB, dialect Dialect) *Store {
	return &Store{db: db, dialect: dialect}
}

// SetReadDB attaches a separate read connection pool for SELECT queries.
// SQLite WAL mode allows concurrent readers that do not block the single
// writer; routing reads to readDB keeps checkpoint saves (writes) from
// contending with API/metrics/list queries. When readDB is nil, all queries
// fall back to db.
func (s *Store) SetReadDB(readDB *sql.DB) {
	s.readDB = readDB
}

func (s *Store) DB() *sql.DB {
	return s.db
}

// BackendName reports the logical storage backend for backup manifests.
func (s *Store) BackendName() string {
	if s == nil || s.dialect == nil {
		return "unknown"
	}
	switch s.dialect.(type) {
	case MySQLDialect:
		return "mysql"
	case PostgresDialect:
		return "postgres"
	case SQLiteDialect:
		return "sqlite"
	default:
		return "sql"
	}
}

// SetFailureInjector installs a test/diagnostic hook for persistence
// operations. It is intentionally small and nil-safe; production callers do
// not set it. The hook lets recovery tests prove that a mid-transaction error
// rolls back both the current pipeline row and its version row.
func (s *Store) SetFailureInjector(fn func(operation string) error) {
	s.failureMu.Lock()
	s.failureInjector = fn
	s.failureMu.Unlock()
}

func (s *Store) injectFailure(operation string) error {
	s.failureMu.RLock()
	fn := s.failureInjector
	s.failureMu.RUnlock()
	if fn == nil {
		return nil
	}
	return fn(operation)
}

func (s *Store) exec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	if tx := s.txFromContext(ctx); tx != nil {
		return tx.ExecContext(ctx, s.dialect.Bind(query), args...)
	}
	return s.db.ExecContext(ctx, s.dialect.Bind(query), args...)
}

func (s *Store) query(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if tx := s.txFromContext(ctx); tx != nil {
		return tx.QueryContext(ctx, s.dialect.Bind(query), args...)
	}
	rdb := s.readDB
	if rdb == nil {
		rdb = s.db
	}
	return rdb.QueryContext(ctx, s.dialect.Bind(query), args...)
}

func (s *Store) queryRow(ctx context.Context, query string, args ...any) *sql.Row {
	if tx := s.txFromContext(ctx); tx != nil {
		return tx.QueryRowContext(ctx, s.dialect.Bind(query), args...)
	}
	rdb := s.readDB
	if rdb == nil {
		rdb = s.db
	}
	return rdb.QueryRowContext(ctx, s.dialect.Bind(query), args...)
}

type txContextKey struct{ store *Store }

// WithTx runs fn inside a single database transaction. Every store write
// issued with the returned context participates in the transaction; any error
// rolls everything back (IT-3/T3.4 atomic restore). Nested WithTx calls reuse
// the outer transaction.
func (s *Store) WithTx(ctx context.Context, fn func(ctx context.Context) error) error {
	if tx := s.txFromContext(ctx); tx != nil {
		return fn(ctx)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback()
	if err := fn(context.WithValue(ctx, txContextKey{store: s}, tx)); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) txFromContext(ctx context.Context) *sql.Tx {
	if ctx == nil {
		return nil
	}
	tx, _ := ctx.Value(txContextKey{store: s}).(*sql.Tx)
	return tx
}

// WipeControlPlane empties every backup-covered table inside the given
// transaction context. Refuse autocommit to prevent a half-cleared database.
func (s *Store) WipeControlPlane(ctx context.Context) error {
	if s.txFromContext(ctx) == nil {
		return fmt.Errorf("wiping the control plane requires a transaction")
	}
	if err := s.withReferenceGuard(ctx, func(context.Context) error { return nil }); err != nil {
		return err
	}
	tables := []string{
		"verification_summaries", "submission_receipts", "diagnostic_events", "recovery_operations", "recovery_events",
		"dead_letters", "audit_logs", "run_history", "task_assignments",
		"checkpoints", "pipeline_versions", "pipelines", "workers",
		"plugins", "connections", "settings",
	}
	for _, t := range tables {
		if err := s.injectFailure("backup.wipe." + t); err != nil {
			return err
		}
		if _, err := s.exec(ctx, "DELETE FROM "+t); err != nil {
			return fmt.Errorf("wipe %s: %w", t, err)
		}
	}
	return nil
}

func (s *Store) Close() error {
	if s.readDB != nil && s.readDB != s.db {
		s.readDB.Close()
	}
	return s.db.Close()
}

func (s *Store) Ping() error {
	var v int
	return s.db.QueryRow("SELECT 1").Scan(&v)
}

func (s *Store) MigrateSQLite() error {
	return WithMigrationLock(context.Background(), s.db, s.dialect, s.migrateUnlocked)
}

// ── Migrations ───────────────────────────────────────────────────────

func (s *Store) migrate() error {
	return s.migrateUnlocked()
}

func (s *Store) migrateUnlocked() error {
	migrations := []string{
		`CREATE TABLE IF NOT EXISTS pipelines (
			id          TEXT PRIMARY KEY,
			name        TEXT NOT NULL,
			spec_yaml   TEXT NOT NULL,
			status      TEXT NOT NULL DEFAULT 'stopped',
			desired_state TEXT NOT NULL DEFAULT 'running',
			observed_state TEXT NOT NULL DEFAULT 'stopped',
			generation  INTEGER NOT NULL DEFAULT 0,
			restore_error TEXT NOT NULL DEFAULT '',
			created_at  DATETIME DEFAULT CURRENT_TIMESTAMP,
			updated_at  DATETIME DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE INDEX IF NOT EXISTS idx_pipelines_name ON pipelines(name)`,
		`CREATE TABLE IF NOT EXISTS pipeline_versions (
			id          INTEGER PRIMARY KEY AUTOINCREMENT,
			pipeline    TEXT NOT NULL,
			version     INTEGER NOT NULL,
			spec_yaml   TEXT NOT NULL,
			created_at  DATETIME DEFAULT CURRENT_TIMESTAMP,
			UNIQUE(pipeline, version)
		)`,
		`CREATE TABLE IF NOT EXISTS checkpoints (
			job_name    TEXT PRIMARY KEY,
			source      TEXT,
			position    TEXT,
			generation  INTEGER NOT NULL DEFAULT 0,
			timestamp   DATETIME,
			updated_at  DATETIME DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE TABLE IF NOT EXISTS dead_letters (
			id          INTEGER PRIMARY KEY AUTOINCREMENT,
			job_name    TEXT NOT NULL,
			record_json TEXT NOT NULL,
			error       TEXT,
			error_class TEXT,
			identity_context_json TEXT,
			attempt     INTEGER DEFAULT 0,
			created_at  DATETIME DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE INDEX IF NOT EXISTS idx_dlq_job ON dead_letters(job_name, created_at)`,
		`CREATE INDEX IF NOT EXISTS idx_dlq_class ON dead_letters(error_class)`,
		`CREATE TABLE IF NOT EXISTS audit_logs (
			id          INTEGER PRIMARY KEY AUTOINCREMENT,
			action      TEXT NOT NULL,
			method      TEXT,
			path        TEXT,
			target      TEXT,
			remote      TEXT,
			created_at  DATETIME DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE INDEX IF NOT EXISTS idx_audit_created ON audit_logs(created_at DESC)`,
		`CREATE TABLE IF NOT EXISTS run_history (
			id              INTEGER PRIMARY KEY AUTOINCREMENT,
			job_name        TEXT NOT NULL,
			status          TEXT NOT NULL,
			started_at      DATETIME,
			finished_at     DATETIME,
			records_read    INTEGER DEFAULT 0,
			records_written INTEGER DEFAULT 0,
			records_failed  INTEGER DEFAULT 0,
			records_dlq     INTEGER DEFAULT 0
		)`,
		`CREATE INDEX IF NOT EXISTS idx_run_job ON run_history(job_name, started_at DESC)`,
		`CREATE TABLE IF NOT EXISTS workers (
			id              TEXT PRIMARY KEY,
			host            TEXT NOT NULL,
			port            INTEGER NOT NULL,
			slots           INTEGER NOT NULL DEFAULT 4,
			status          TEXT NOT NULL DEFAULT 'online',
			labels          TEXT DEFAULT '{}',
			last_heartbeat  DATETIME,
			registered_at   DATETIME DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE TABLE IF NOT EXISTS task_assignments (
			id          INTEGER PRIMARY KEY AUTOINCREMENT,
			task_id     TEXT NOT NULL,
			pipeline    TEXT NOT NULL,
			worker_id   TEXT,
			status      TEXT NOT NULL DEFAULT 'pending',
			assigned_at DATETIME,
			started_at  DATETIME,
			finished_at DATETIME
		)`,
		`CREATE INDEX IF NOT EXISTS idx_task_pipeline ON task_assignments(pipeline, status)`,
		`CREATE TABLE IF NOT EXISTS plugins (
			name                  TEXT PRIMARY KEY,
			kind                  TEXT NOT NULL,
			wasm_path             TEXT NOT NULL,
			version               TEXT NOT NULL DEFAULT '1.0.0',
			abi                   TEXT NOT NULL DEFAULT '',
			min_runtime_version   TEXT NOT NULL DEFAULT '',
			manifest_json         TEXT NOT NULL DEFAULT '',
			manifest_validated    INTEGER DEFAULT 0,
			enabled               INTEGER DEFAULT 1,
			installed_at          DATETIME DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE TABLE IF NOT EXISTS connections (
			name           TEXT PRIMARY KEY,
			kind           TEXT NOT NULL,
			type           TEXT NOT NULL,
			config_json    TEXT NOT NULL,
			last_status    TEXT,
			last_error     TEXT,
			last_tested_at DATETIME,
			created_at     DATETIME DEFAULT CURRENT_TIMESTAMP,
			updated_at     DATETIME DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE TABLE IF NOT EXISTS settings (
			key    TEXT PRIMARY KEY,
			value  TEXT NOT NULL,
			updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE TABLE IF NOT EXISTS plugin_state (
			pipeline   TEXT NOT NULL,
			plugin     TEXT NOT NULL,
			key        TEXT NOT NULL,
			value      BLOB,
			updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (pipeline, plugin, key)
		)`,
	}
	for _, m := range migrations {
		if _, err := s.db.Exec(m); err != nil {
			return fmt.Errorf("migration failed [%s]: %w", firstLine(m), err)
		}
	}

	// Versioned incremental migrations (additive ALTERs)
	if err := s.runVersionedMigrations(); err != nil {
		return err
	}

	return s.EnsureReferenceGuard(context.Background())
}

// runVersionedMigrations applies incremental schema changes tracked by
// the _schema_version table. Each migration is idempotent and recorded
// so it only runs once. Failures abort before recording the version so a
// half-applied step is not treated as complete on the next startup.
func (s *Store) runVersionedMigrations() error {
	if _, err := s.db.Exec(`CREATE TABLE IF NOT EXISTS _schema_version (
		version     INTEGER PRIMARY KEY,
		description TEXT,
		applied_at  DATETIME DEFAULT CURRENT_TIMESTAMP
	)`); err != nil {
		return fmt.Errorf("create _schema_version: %w", err)
	}

	type migration struct {
		version     int
		description string
		sql         string
	}

	migrations := []migration{
		{1, "add duration_ms to run_history", "ALTER TABLE run_history ADD COLUMN duration_ms INTEGER DEFAULT 0"},
		// A11-redo: shard metadata on task_assignments so a worker knows which
		// shard to execute. SQLite cannot add multiple columns in one ALTER, so
		// each column is its own versioned migration.
		{2, "add shard_index to task_assignments", "ALTER TABLE task_assignments ADD COLUMN shard_index INTEGER DEFAULT 0"},
		{3, "add shard_total to task_assignments", "ALTER TABLE task_assignments ADD COLUMN shard_total INTEGER DEFAULT 0"},
		{4, "add record_hash to dead_letters", "ALTER TABLE dead_letters ADD COLUMN record_hash TEXT"},
		{5, "add pipeline_version to dead_letters", "ALTER TABLE dead_letters ADD COLUMN pipeline_version INTEGER DEFAULT 0"},
		{6, "add dag_node to dead_letters", "ALTER TABLE dead_letters ADD COLUMN dag_node TEXT"},
		{7, "add uuid id to pipelines", "ALTER TABLE pipelines ADD COLUMN id TEXT"},
		{8, "add required_labels to task_assignments", "ALTER TABLE task_assignments ADD COLUMN required_labels TEXT DEFAULT '{}'"},
		{9, "add abi to plugins", "ALTER TABLE plugins ADD COLUMN abi TEXT NOT NULL DEFAULT ''"},
		{10, "add min_runtime_version to plugins", "ALTER TABLE plugins ADD COLUMN min_runtime_version TEXT NOT NULL DEFAULT ''"},
		{11, "add manifest_json to plugins", "ALTER TABLE plugins ADD COLUMN manifest_json TEXT NOT NULL DEFAULT ''"},
		{12, "add manifest_validated to plugins", "ALTER TABLE plugins ADD COLUMN manifest_validated INTEGER DEFAULT 0"},
		// PR-D1.2: task ownership fencing (lease / generation / attempt history).
		{13, "add generation to task_assignments", "ALTER TABLE task_assignments ADD COLUMN generation INTEGER DEFAULT 0"},
		{14, "add attempt to task_assignments", "ALTER TABLE task_assignments ADD COLUMN attempt INTEGER DEFAULT 0"},
		{15, "add lease_expires_at to task_assignments", "ALTER TABLE task_assignments ADD COLUMN lease_expires_at DATETIME"},
		{16, "add last_error to task_assignments", "ALTER TABLE task_assignments ADD COLUMN last_error TEXT DEFAULT ''"},
		{17, "add restore_error to pipelines", "ALTER TABLE pipelines ADD COLUMN restore_error TEXT NOT NULL DEFAULT ''"},
		{18, "add desired_state to pipelines", "ALTER TABLE pipelines ADD COLUMN desired_state TEXT NOT NULL DEFAULT ''"},
		{19, "add observed_state to pipelines", "ALTER TABLE pipelines ADD COLUMN observed_state TEXT NOT NULL DEFAULT ''"},
		{20, "add generation to pipelines", "ALTER TABLE pipelines ADD COLUMN generation INTEGER NOT NULL DEFAULT 0"},
		{21, "add generation to checkpoints", "ALTER TABLE checkpoints ADD COLUMN generation INTEGER NOT NULL DEFAULT 0"},
		{22, "add identity context to dead_letters", "ALTER TABLE dead_letters ADD COLUMN identity_context_json TEXT"},
		// CH-C2 (IT-5/T5.4): persisted additive-only schema contracts.
		{23, "add pipeline_schema_contracts", `CREATE TABLE IF NOT EXISTS pipeline_schema_contracts (
			pipeline    TEXT NOT NULL,
			version     INTEGER NOT NULL,
			fingerprint TEXT NOT NULL,
			columns_json TEXT NOT NULL,
			source_type TEXT NOT NULL DEFAULT '',
			database    TEXT NOT NULL DEFAULT '',
			table_name  TEXT NOT NULL DEFAULT '',
			created_at  DATETIME DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (pipeline, version)
		)`},
		// PR-DLQ-2: the (job_name, record_hash) unique key that makes DLQ
		// writes idempotent. The DDL is performed by
		// EnsureDeadLetterHashUniqueness because it must backfill hashes and
		// remove pre-existing duplicates first; this entry only records that
		// the migration ran.
		{24, "deduplicate dead_letters by record hash", "SELECT 1"},
		{25, "coordinate current connection references", `CREATE TABLE IF NOT EXISTS connection_reference_guard (id INTEGER PRIMARY KEY, generation BIGINT NOT NULL DEFAULT 0)`},
		{26, "link DLQ recovery identities", "ALTER TABLE dead_letters ADD COLUMN recovery_event_id VARCHAR(36)"},
		{27, "freeze DLQ recovery context", "ALTER TABLE dead_letters ADD COLUMN recovery_context_json TEXT"},
		{28, "link DLQ recovery operations", "ALTER TABLE dead_letters ADD COLUMN recovery_operation_id VARCHAR(36)"},
		{29, "expose DLQ recovery tracking errors", "ALTER TABLE dead_letters ADD COLUMN recovery_tracking_error TEXT"},
		{30, "persist recovery events", `CREATE TABLE IF NOT EXISTS recovery_events (
 id VARCHAR(36) PRIMARY KEY, scope_key CHAR(64) NOT NULL,
 pipeline_id VARCHAR(128) NOT NULL, pipeline_name TEXT NOT NULL,
 endpoint VARCHAR(128) NOT NULL, node_id VARCHAR(255) NOT NULL DEFAULT '',
 connection_name VARCHAR(128) NOT NULL DEFAULT '', connection_known INTEGER NOT NULL DEFAULT 0,
 spec_version INTEGER NOT NULL DEFAULT 0, error_class VARCHAR(32) NOT NULL,
 first_error TEXT NOT NULL, state VARCHAR(16) NOT NULL,
 opened_at TIMESTAMP NOT NULL, closed_at TIMESTAMP NULL,
 attempt_count BIGINT NOT NULL DEFAULT 0, record_count BIGINT NOT NULL DEFAULT 0,
 replayed_rows BIGINT NOT NULL DEFAULT 0, abandoned_rows BIGINT NOT NULL DEFAULT 0,
 tracking_incomplete INTEGER NOT NULL DEFAULT 0
)`},
		{31, "retain recovery outcomes", `CREATE TABLE IF NOT EXISTS recovery_operations (
 id VARCHAR(36) PRIMARY KEY, event_id VARCHAR(36) NOT NULL DEFAULT '',
 pipeline_id VARCHAR(128) NOT NULL, dlq_row_id BIGINT NOT NULL,
 record_hash CHAR(64) NOT NULL, kind VARCHAR(32) NOT NULL, state VARCHAR(32) NOT NULL,
 error TEXT NOT NULL, started_at TIMESTAMP NOT NULL,
 finished_at TIMESTAMP NULL, acknowledged_at TIMESTAMP NULL
)`},
		{32, "index recovery identities", "SELECT 1"},
		{33, "persist run last_error", "ALTER TABLE run_history ADD COLUMN last_error TEXT NOT NULL DEFAULT ''"},
		{34, "persist run last_error_code", "ALTER TABLE run_history ADD COLUMN last_error_code TEXT NOT NULL DEFAULT ''"},
		{35, "persist run last_error_remediation", "ALTER TABLE run_history ADD COLUMN last_error_remediation TEXT NOT NULL DEFAULT ''"},
		{36, "persist diagnostic events", DiagnosticTableDDL("INTEGER PRIMARY KEY AUTOINCREMENT")},
		{37, "index diagnostic events", "SELECT 1"},
		{38, "persist submission receipts", SubmissionTableDDL()},
		{39, "allow encrypted submission digests", "SELECT 1"},
		{40, "persist latest verification summary", VerificationTableDDL()},
		{41, "persist private version cutover checkpoints", "ALTER TABLE pipeline_versions ADD COLUMN cutover_checkpoint TEXT"},
	}

	for _, m := range migrations {
		var exists int
		if err := s.db.QueryRow("SELECT COUNT(*) FROM _schema_version WHERE version = ?", m.version).Scan(&exists); err != nil {
			return fmt.Errorf("read schema version %d: %w", m.version, err)
		}
		if exists > 0 {
			continue
		}
		if _, err := s.db.Exec(m.sql); err != nil {
			if !strings.Contains(err.Error(), "duplicate column name") {
				return fmt.Errorf("versioned migration %d failed: %w", m.version, err)
			}
		}
		if m.version == 7 {
			if err := s.backfillPipelineIDs(); err != nil {
				return err
			}
			if err := s.migratePipelinePrimaryKey(); err != nil {
				return err
			}
			if _, err := s.db.Exec(`CREATE UNIQUE INDEX IF NOT EXISTS idx_pipelines_id ON pipelines(id)`); err != nil {
				return fmt.Errorf("create pipeline id index: %w", err)
			}
			if _, err := s.db.Exec(`CREATE INDEX IF NOT EXISTS idx_pipelines_name ON pipelines(name)`); err != nil {
				return fmt.Errorf("create pipeline name index: %w", err)
			}
		}
		if m.version == 37 {
			if err := s.EnsureDiagnosticIndexes(context.Background()); err != nil {
				return err
			}
		}
		if m.version == 32 {
			if err := s.EnsureRecoveryIndexes(context.Background()); err != nil {
				return err
			}
		}
		if m.version == 24 {
			if err := s.EnsureDeadLetterHashUniqueness(context.Background()); err != nil {
				return err
			}
		}
		if _, err := s.db.Exec("INSERT INTO _schema_version (version, description) VALUES (?, ?)", m.version, m.description); err != nil {
			return fmt.Errorf("record schema version %d: %w", m.version, err)
		}
	}
	// Idempotent safety net for databases whose version row was already
	// recorded but whose unique index was never created (for example a restore
	// that copied _schema_version without the index).
	if err := s.EnsureDeadLetterHashUniqueness(context.Background()); err != nil {
		return err
	}
	if err := s.backfillPipelineIDs(); err != nil {
		return err
	}
	if err := s.migratePipelinePrimaryKey(); err != nil {
		return err
	}
	_, _ = s.db.Exec(`CREATE UNIQUE INDEX IF NOT EXISTS idx_pipelines_id ON pipelines(id)`)
	_, _ = s.db.Exec(`CREATE INDEX IF NOT EXISTS idx_pipelines_name ON pipelines(name)`)
	return s.backfillPipelineLifecycle()
}

func (s *Store) backfillPipelineIDs() error {
	rows, err := s.db.Query(`SELECT name FROM pipelines WHERE id IS NULL OR id = ''`)
	if err != nil {
		if strings.Contains(err.Error(), "no such column: id") {
			return nil
		}
		return fmt.Errorf("list pipelines missing ids: %w", err)
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return err
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, name := range names {
		row := &storage.PipelineRow{Name: name}
		storage.EnsurePipelineID(row)
		if _, err := s.db.Exec(`UPDATE pipelines SET id=? WHERE name=? AND (id IS NULL OR id='')`, row.ID, name); err != nil {
			return fmt.Errorf("backfill pipeline id for %s: %w", name, err)
		}
	}
	return nil
}

func (s *Store) backfillPipelineLifecycle() error {
	if _, err := s.db.Exec(`UPDATE pipelines
		SET desired_state = CASE LOWER(TRIM(status))
			WHEN 'stopped' THEN 'stopped'
			WHEN 'paused' THEN 'paused'
			ELSE 'running'
		END
		WHERE desired_state IS NULL OR desired_state = ''`); err != nil {
		return fmt.Errorf("backfill pipeline desired_state: %w", err)
	}
	if _, err := s.db.Exec(`UPDATE pipelines
		SET observed_state = CASE LOWER(TRIM(status))
			WHEN 'running' THEN 'running'
			WHEN 'scheduled' THEN 'scheduled'
			WHEN 'stopped' THEN 'stopped'
			WHEN 'paused' THEN 'paused'
			WHEN 'failed' THEN 'failed'
			WHEN 'completed' THEN 'completed'
			WHEN 'restore_failed' THEN 'restore_failed'
			ELSE 'stopped'
		END
		WHERE observed_state IS NULL OR observed_state = ''`); err != nil {
		return fmt.Errorf("backfill pipeline observed_state: %w", err)
	}
	return nil
}

func (s *Store) migratePipelinePrimaryKey() error {
	rows, err := s.db.Query(`PRAGMA table_info(pipelines)`)
	if err != nil {
		return fmt.Errorf("inspect pipelines table: %w", err)
	}
	nameIsPK := false
	for rows.Next() {
		var cid int
		var name, typ string
		var notnull int
		var dflt any
		var pk int
		if err := rows.Scan(&cid, &name, &typ, &notnull, &dflt, &pk); err != nil {
			return err
		}
		if name == "name" && pk > 0 {
			nameIsPK = true
			break
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if !nameIsPK {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	stmts := []string{
		`CREATE TABLE pipelines_new (
			id          TEXT PRIMARY KEY,
			name        TEXT NOT NULL,
			spec_yaml   TEXT NOT NULL,
			status      TEXT NOT NULL DEFAULT 'stopped',
			desired_state TEXT NOT NULL DEFAULT '',
			observed_state TEXT NOT NULL DEFAULT '',
			generation  INTEGER NOT NULL DEFAULT 0,
			restore_error TEXT NOT NULL DEFAULT '',
			created_at  DATETIME DEFAULT CURRENT_TIMESTAMP,
			updated_at  DATETIME DEFAULT CURRENT_TIMESTAMP
		)`,
		`INSERT INTO pipelines_new (id, name, spec_yaml, status, desired_state, observed_state, generation, restore_error, created_at, updated_at)
		 SELECT id, name, spec_yaml, status, '', '', 0, '', created_at, updated_at FROM pipelines`,
		`DROP TABLE pipelines`,
		`ALTER TABLE pipelines_new RENAME TO pipelines`,
	}
	for _, stmt := range stmts {
		if _, err := tx.Exec(stmt); err != nil {
			return fmt.Errorf("migrate pipelines primary key [%s]: %w", firstLine(stmt), err)
		}
	}
	return tx.Commit()
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i > 0 {
		return strings.TrimSpace(s[:i])
	}
	return strings.TrimSpace(s)
}

// ── Pipeline definitions ─────────────────────────────────────────────

func (s *Store) SavePipeline(ctx context.Context, row *storage.PipelineRow) error {
	if row == nil {
		return fmt.Errorf("pipeline row is required")
	}
	return s.withReferenceGuard(ctx, func(txCtx context.Context) error {
		if row.ID == "" {
			if existing, err := s.GetPipeline(txCtx, row.Name); err == nil && existing != nil {
				row.ID = existing.ID
			}
		}
		storage.EnsurePipelineID(row)
		storage.NormalizePipelineLifecycle(row)
		if err := s.validateCurrentReferences(txCtx, row); err != nil {
			return err
		}
		_, err := s.exec(txCtx, s.dialect.PipelineUpsert(), row.ID, row.Name, row.SpecYAML, row.Status, row.DesiredState, row.ObservedState, row.Generation, row.RestoreError)
		return err
	})
}

// SavePipelineWithVersion persists the current row and its historical version
// in one SQL transaction. All built-in SQL backends embed sqlstore.Store, so
// PipelineSpecStore can discover this capability without expanding the public
// Storage interface used by external test doubles/plugins.
func (s *Store) SavePipelineWithVersion(ctx context.Context, row *storage.PipelineRow, specYAML string) error {
	return s.savePipelineWithVersion(ctx, row, specYAML, false)
}

// SavePipelineWithVersionAndCheckpointReset extends the atomic current/version
// commit with an optional checkpoint delete used by incompatible spec updates.
func (s *Store) SavePipelineWithVersionAndCheckpointReset(ctx context.Context, row *storage.PipelineRow, specYAML string, resetCheckpoint bool) error {
	return s.savePipelineWithVersion(ctx, row, specYAML, resetCheckpoint)
}

func (s *Store) savePipelineWithVersion(ctx context.Context, row *storage.PipelineRow, specYAML string, resetCheckpoint bool) error {
	if row == nil {
		return fmt.Errorf("pipeline row is required")
	}
	if row.ID == "" {
		if existing, err := s.GetPipeline(ctx, row.Name); err == nil && existing != nil {
			row.ID = existing.ID
		}
	}
	storage.EnsurePipelineID(row)
	storage.NormalizePipelineLifecycle(row)

	// Retry allocation under the unique (pipeline, version) constraint so two
	// concurrent updaters cannot both observe the same MAX(version) and commit
	// a duplicate version number. The current/version/checkpoint boundary stays
	// one transaction per attempt.
	const maxAttempts = 8
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		err := s.savePipelineWithVersionOnce(ctx, row, specYAML, resetCheckpoint)
		if err == nil {
			return nil
		}
		lastErr = err
		if !isUniqueVersionConflict(err) {
			return err
		}
	}
	return fmt.Errorf("allocate pipeline version after %d attempts: %w", maxAttempts, lastErr)
}

func (s *Store) savePipelineWithVersionOnce(ctx context.Context, row *storage.PipelineRow, specYAML string, resetCheckpoint bool) error {
	return s.withReferenceGuard(ctx, func(txCtx context.Context) error {
		if err := s.validateCurrentReferences(txCtx, row); err != nil {
			return err
		}
		if err := s.injectFailure("pipeline.current"); err != nil {
			return fmt.Errorf("save current pipeline: %w", err)
		}
		if _, err := s.exec(txCtx, s.dialect.PipelineUpsert(), row.ID, row.Name, row.SpecYAML, row.Status, row.DesiredState, row.ObservedState, row.Generation, row.RestoreError); err != nil {
			return fmt.Errorf("save current pipeline: %w", err)
		}

		if err := s.injectFailure("pipeline.version"); err != nil {
			return fmt.Errorf("save pipeline version: %w", err)
		}
		var maxVer sql.NullInt64
		if err := s.queryRow(txCtx, `SELECT MAX(version) FROM pipeline_versions WHERE pipeline=?`, row.ID).Scan(&maxVer); err != nil {
			return fmt.Errorf("read next pipeline version: %w", err)
		}
		version := 1
		if maxVer.Valid {
			version = int(maxVer.Int64) + 1
		}
		if _, err := s.exec(txCtx,
			`INSERT INTO pipeline_versions (pipeline, version, spec_yaml) VALUES (?, ?, ?)`,
			row.ID, version, specYAML); err != nil {
			return fmt.Errorf("save pipeline version %d: %w", version, err)
		}
		if resetCheckpoint {
			result, err := s.exec(txCtx,
				`UPDATE pipelines SET generation=generation+1, updated_at=CURRENT_TIMESTAMP WHERE id=? AND desired_state IN ('stopped','paused')`, row.ID)
			if err != nil {
				return fmt.Errorf("fence pipeline checkpoint reset: %w", err)
			}
			affected, err := result.RowsAffected()
			if err != nil {
				return fmt.Errorf("inspect pipeline checkpoint reset fence: %w", err)
			}
			if affected == 0 {
				return fmt.Errorf("%w: pipeline %s", storage.ErrPipelineNotQuiescent, row.ID)
			}
			if err := s.injectFailure("checkpoint.delete"); err != nil {
				return fmt.Errorf("reset pipeline checkpoint: %w", err)
			}
			if _, err := s.exec(txCtx, `DELETE FROM checkpoints WHERE job_name=? OR job_name=?`, row.ID, row.Name); err != nil {
				return fmt.Errorf("reset pipeline checkpoint: %w", err)
			}
		}
		return nil
	})
}

func isUniqueVersionConflict(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unique") ||
		strings.Contains(msg, "duplicate") ||
		strings.Contains(msg, "constraint")
}

func (s *Store) GetPipeline(ctx context.Context, ref string) (*storage.PipelineRow, error) {
	row := &storage.PipelineRow{}
	err := s.queryRow(ctx,
		`SELECT id, name, spec_yaml, status, desired_state, observed_state, generation, COALESCE(restore_error, ''), created_at, updated_at FROM pipelines
		 WHERE id=? OR name=?
		 ORDER BY CASE WHEN id=? THEN 0 ELSE 1 END, created_at
		 LIMIT 1`, ref, ref, ref,
	).Scan(&row.ID, &row.Name, &row.SpecYAML, &row.Status, &row.DesiredState, &row.ObservedState, &row.Generation, &row.RestoreError, &row.CreatedAt, &row.UpdatedAt)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	return row, err
}

func (s *Store) ListPipelines(ctx context.Context) ([]*storage.PipelineRow, error) {
	rows, err := s.query(ctx,
		`SELECT id, name, spec_yaml, status, desired_state, observed_state, generation, COALESCE(restore_error, ''), created_at, updated_at FROM pipelines ORDER BY name, created_at`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []*storage.PipelineRow
	for rows.Next() {
		row := &storage.PipelineRow{}
		if err := rows.Scan(&row.ID, &row.Name, &row.SpecYAML, &row.Status, &row.DesiredState, &row.ObservedState, &row.Generation, &row.RestoreError, &row.CreatedAt, &row.UpdatedAt); err != nil {
			return nil, err
		}
		result = append(result, row)
	}
	return result, rows.Err()
}

func (s *Store) DeletePipeline(ctx context.Context, ref string) error {
	if err := s.injectFailure("pipeline.delete"); err != nil {
		return err
	}
	_, err := s.exec(ctx, `DELETE FROM pipelines WHERE id=? OR name=?`, ref, ref)
	return err
}

// DeletePipelineWithCheckpoint removes a pipeline, its historical versions,
// its checkpoint, and its dead-letter rows in one transaction. It is the
// lifecycle counterpart to SavePipelineWithVersion and prevents a successful
// API delete from leaving orphaned versions or a checkpoint that can resurrect
// stale state.
//
// DLQ rows are removed with the pipeline because replay requires the pipeline
// spec to exist: once the pipeline is gone the rows are unreplayable, yet they
// would still consume the global ETL_DLQ_MAX_COUNT budget and stay invisible in
// the UI (which lists DLQ per existing pipeline).
func (s *Store) DeletePipelineWithCheckpoint(ctx context.Context, ref string) error {
	return s.withReferenceGuard(ctx, func(txCtx context.Context) error {
		if err := s.injectFailure("pipeline.delete"); err != nil {
			return fmt.Errorf("delete pipeline: %w", err)
		}
		var id, name string
		err := s.queryRow(txCtx,
			`SELECT id, name FROM pipelines WHERE id=? OR name=? ORDER BY created_at LIMIT 1`,
			ref, ref,
		).Scan(&id, &name)
		if err == sql.ErrNoRows {
			id, name = ref, ref
		} else if err != nil {
			return fmt.Errorf("resolve pipeline for delete: %w", err)
		}
		if _, err := s.exec(txCtx, `DELETE FROM pipeline_versions WHERE pipeline=? OR pipeline=?`, id, name); err != nil {
			return fmt.Errorf("delete pipeline versions: %w", err)
		}
		if _, err := s.exec(txCtx, `DELETE FROM verification_summaries WHERE pipeline_id=?`, id); err != nil {
			return fmt.Errorf("delete verification summary: %w", err)
		}
		if err := s.injectFailure("checkpoint.delete"); err != nil {
			return fmt.Errorf("delete pipeline checkpoint: %w", err)
		}
		if _, err := s.exec(txCtx, `DELETE FROM checkpoints WHERE job_name=? OR job_name=?`, id, name); err != nil {
			return fmt.Errorf("delete pipeline checkpoint: %w", err)
		}
		if _, err := s.abandonRecoveryRows(txCtx, "SELECT "+recoveryDeletionColumns+" FROM dead_letters WHERE job_name=? OR job_name=?", []any{id, name}, "pipeline_delete"); err != nil {
			return fmt.Errorf("delete pipeline dead letters: %w", err)
		}
		if _, err := s.exec(txCtx, `DELETE FROM pipelines WHERE id=? OR name=?`, ref, ref); err != nil {
			return fmt.Errorf("delete pipeline row: %w", err)
		}
		return nil
	})
}

func (s *Store) UpdatePipelineStatus(ctx context.Context, ref string, status string) error {
	_, err := s.exec(ctx,
		`UPDATE pipelines SET status=?, observed_state=?, updated_at=CURRENT_TIMESTAMP WHERE id=? OR name=?`,
		status, status, ref, ref)
	return err
}

// UpdatePipelineRestoreState changes only the control-plane restore status and
// diagnostic payload. It deliberately leaves spec/version/checkpoint/DLQ data
// outside this write boundary.
func (s *Store) UpdatePipelineRestoreState(ctx context.Context, ref, status, restoreError string) error {
	result, err := s.exec(ctx,
		`UPDATE pipelines SET status=?, observed_state=?, restore_error=?, updated_at=CURRENT_TIMESTAMP WHERE id=? OR name=?`,
		status, status, restoreError, ref, ref)
	if err != nil {
		return err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 {
		return fmt.Errorf("pipeline %q not found", ref)
	}
	return nil
}

func (s *Store) UpdatePipelineDesiredState(ctx context.Context, id, desired string) error {
	switch desired {
	case storage.PipelineDesiredRunning, storage.PipelineDesiredStopped, storage.PipelineDesiredPaused:
	default:
		return fmt.Errorf("invalid desired state %q", desired)
	}
	if err := s.injectFailure("pipeline.desired_state"); err != nil {
		return err
	}
	result, err := s.exec(ctx,
		`UPDATE pipelines SET desired_state=?, updated_at=CURRENT_TIMESTAMP WHERE id=?`, desired, id)
	if err != nil {
		return err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 {
		var existing string
		if err := s.queryRow(ctx, `SELECT desired_state FROM pipelines WHERE id=?`, id).Scan(&existing); err != nil {
			if err == sql.ErrNoRows {
				return fmt.Errorf("pipeline %q not found", id)
			}
			return err
		}
		if existing != desired {
			return fmt.Errorf("pipeline %s desired_state remained %s", id, existing)
		}
	}
	return nil
}

func (s *Store) BeginPipelineGeneration(ctx context.Context, id string) (int64, error) {
	if err := s.injectFailure("pipeline.generation"); err != nil {
		return 0, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, s.dialect.Bind(
		`UPDATE pipelines SET generation=generation+1, status='starting', observed_state='starting', updated_at=CURRENT_TIMESTAMP WHERE id=? AND desired_state='running'`), id)
	if err != nil {
		return 0, err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return 0, err
	}
	if affected == 0 {
		var desired string
		lookupErr := tx.QueryRowContext(ctx, s.dialect.Bind(`SELECT desired_state FROM pipelines WHERE id=?`), id).Scan(&desired)
		if lookupErr == sql.ErrNoRows {
			return 0, fmt.Errorf("pipeline %q not found", id)
		}
		if lookupErr != nil {
			return 0, lookupErr
		}
		return 0, fmt.Errorf("%w: pipeline %s desired_state=%s", storage.ErrPipelineNotRunnable, id, desired)
	}
	var generation int64
	if err := tx.QueryRowContext(ctx, s.dialect.Bind(`SELECT generation FROM pipelines WHERE id=?`), id).Scan(&generation); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return generation, nil
}

func (s *Store) UpdatePipelineObservedState(ctx context.Context, id string, generation int64, observed string) error {
	if err := s.injectFailure("pipeline.observed_state"); err != nil {
		return err
	}
	query := `UPDATE pipelines SET status=?, observed_state=?, updated_at=CURRENT_TIMESTAMP WHERE id=?`
	args := []any{observed, observed, id}
	if generation > 0 {
		query += ` AND generation=?`
		args = append(args, generation)
	}
	result, err := s.exec(ctx, query, args...)
	if err != nil {
		return err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 {
		var currentGeneration int64
		var currentObserved string
		if err := s.queryRow(ctx, `SELECT generation, observed_state FROM pipelines WHERE id=?`, id).Scan(&currentGeneration, &currentObserved); err != nil {
			if err == sql.ErrNoRows {
				return fmt.Errorf("pipeline %q not found", id)
			}
			return err
		}
		if generation > 0 && currentGeneration != generation {
			return fmt.Errorf("%w: pipeline=%s write_generation=%d current_generation=%d", storage.ErrPipelineGenerationFenced, id, generation, currentGeneration)
		}
		if currentObserved != observed {
			return fmt.Errorf("pipeline %s observed_state remained %s", id, currentObserved)
		}
	}
	return nil
}

func (s *Store) advanceQuiescentGeneration(ctx context.Context, tx *sql.Tx, id string) (int64, string, error) {
	result, err := tx.ExecContext(ctx, s.dialect.Bind(
		`UPDATE pipelines SET generation=generation+1, updated_at=CURRENT_TIMESTAMP WHERE id=? AND desired_state IN ('stopped','paused')`), id)
	if err != nil {
		return 0, "", err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return 0, "", err
	}
	var generation int64
	var name, desired string
	if err := tx.QueryRowContext(ctx, s.dialect.Bind(`SELECT name, desired_state, generation FROM pipelines WHERE id=?`), id).Scan(&name, &desired, &generation); err != nil {
		if err == sql.ErrNoRows {
			return 0, "", fmt.Errorf("pipeline %q not found", id)
		}
		return 0, "", err
	}
	if affected == 0 {
		return 0, "", fmt.Errorf("%w: pipeline %s desired_state=%s", storage.ErrPipelineNotQuiescent, id, desired)
	}
	return generation, name, nil
}

func (s *Store) ResetPipelineCheckpoint(ctx context.Context, id string) (int64, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	generation, name, err := s.advanceQuiescentGeneration(ctx, tx, id)
	if err != nil {
		return 0, err
	}
	if err := s.injectFailure("checkpoint.delete"); err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx, s.dialect.Bind(
		`DELETE FROM checkpoints WHERE job_name=? OR job_name=? OR job_name LIKE ? OR job_name LIKE ?`),
		id, name, id+".shard-%", id+"-%"); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return generation, nil
}

func (s *Store) SetPipelineCheckpoint(ctx context.Context, id string, rec *storage.CheckpointRecord) (int64, error) {
	if rec == nil {
		return 0, fmt.Errorf("checkpoint is required")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	generation, _, err := s.advanceQuiescentGeneration(ctx, tx, id)
	if err != nil {
		return 0, err
	}
	if err := s.injectFailure("checkpoint.save"); err != nil {
		return 0, err
	}
	rec.PipelineID = id
	rec.Generation = generation
	if _, err := tx.ExecContext(ctx, s.dialect.Bind(s.dialect.CheckpointUpsert()), rec.JobName, rec.Source, string(rec.Position), rec.Generation, rec.Timestamp); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return generation, nil
}

// ── Pipeline versions ────────────────────────────────────────────────

func (s *Store) SavePipelineVersion(ctx context.Context, name string, specYAML string) (int, error) {
	const maxAttempts = 8
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		var maxVer sql.NullInt64
		_ = s.queryRow(ctx, `SELECT MAX(version) FROM pipeline_versions WHERE pipeline=?`, name).Scan(&maxVer)
		version := 1
		if maxVer.Valid {
			version = int(maxVer.Int64) + 1
		}
		_, err := s.exec(ctx,
			`INSERT INTO pipeline_versions (pipeline, version, spec_yaml) VALUES (?, ?, ?)`,
			name, version, specYAML)
		if err == nil {
			return version, nil
		}
		lastErr = err
		if !isUniqueVersionConflict(err) {
			return 0, err
		}
	}
	return 0, fmt.Errorf("allocate pipeline version after %d attempts: %w", maxAttempts, lastErr)
}

func (s *Store) GetPipelineVersion(ctx context.Context, name string, version int) (*storage.PipelineVersion, error) {
	v := &storage.PipelineVersion{}
	err := s.queryRow(ctx,
		`SELECT id, pipeline, version, spec_yaml, created_at, COALESCE(cutover_checkpoint,'') FROM pipeline_versions WHERE pipeline=? AND version=?`,
		name, version,
	).Scan(&v.ID, &v.Pipeline, &v.Version, &v.SpecYAML, &v.CreatedAt, &v.CutoverCheckpoint)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	return v, err
}

func (s *Store) ListPipelineVersions(ctx context.Context, name string) ([]*storage.PipelineVersion, error) {
	rows, err := s.query(ctx,
		`SELECT id, pipeline, version, spec_yaml, created_at, COALESCE(cutover_checkpoint,'') FROM pipeline_versions WHERE pipeline=? ORDER BY version DESC`,
		name)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []*storage.PipelineVersion
	for rows.Next() {
		v := &storage.PipelineVersion{}
		if err := rows.Scan(&v.ID, &v.Pipeline, &v.Version, &v.SpecYAML, &v.CreatedAt, &v.CutoverCheckpoint); err != nil {
			return nil, err
		}
		result = append(result, v)
	}
	return result, rows.Err()
}

// ── Checkpoints ──────────────────────────────────────────────────────

func (s *Store) SaveCheckpoint(ctx context.Context, rec *storage.CheckpointRecord) error {
	if err := s.injectFailure("checkpoint.save"); err != nil {
		return err
	}
	if rec.PipelineID != "" && rec.Generation > 0 {
		result, err := s.exec(ctx, s.dialect.FencedCheckpointUpsert(), rec.JobName, rec.Source, string(rec.Position), rec.Generation, rec.Timestamp, rec.PipelineID, rec.Generation)
		if err != nil {
			return err
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if affected == 0 {
			var current int64
			if err := s.queryRow(ctx, `SELECT generation FROM pipelines WHERE id=?`, rec.PipelineID).Scan(&current); err != nil {
				if err == sql.ErrNoRows {
					return fmt.Errorf("%w: pipeline %s no longer exists", core.ErrCheckpointFenced, rec.PipelineID)
				}
				return err
			}
			if current != rec.Generation {
				return fmt.Errorf("%w: pipeline=%s write_generation=%d current_generation=%d", core.ErrCheckpointFenced, rec.PipelineID, rec.Generation, current)
			}
		}
		return nil
	}
	_, err := s.exec(ctx, s.dialect.CheckpointUpsert(), rec.JobName, rec.Source, string(rec.Position), rec.Generation, rec.Timestamp)
	return err
}

func (s *Store) LoadCheckpoint(ctx context.Context, jobName string) (*storage.CheckpointRecord, error) {
	rec := &storage.CheckpointRecord{}
	var pos string
	err := s.queryRow(ctx,
		`SELECT job_name, source, position, generation, timestamp, updated_at FROM checkpoints WHERE job_name=?`,
		jobName,
	).Scan(&rec.JobName, &rec.Source, &pos, &rec.Generation, &rec.Timestamp, &rec.UpdatedAt)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	rec.Position = json.RawMessage(pos)
	return rec, err
}

func (s *Store) DeleteCheckpoint(ctx context.Context, jobName string) error {
	if err := s.injectFailure("checkpoint.delete"); err != nil {
		return err
	}
	_, err := s.exec(ctx, `DELETE FROM checkpoints WHERE job_name=?`, jobName)
	return err
}

func (s *Store) ListCheckpoints(ctx context.Context) ([]*storage.CheckpointRecord, error) {
	rows, err := s.query(ctx,
		`SELECT job_name, source, position, generation, timestamp, updated_at FROM checkpoints ORDER BY job_name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []*storage.CheckpointRecord
	for rows.Next() {
		rec := &storage.CheckpointRecord{}
		var pos string
		if err := rows.Scan(&rec.JobName, &rec.Source, &pos, &rec.Generation, &rec.Timestamp, &rec.UpdatedAt); err != nil {
			return nil, err
		}
		rec.Position = json.RawMessage(pos)
		result = append(result, rec)
	}
	return result, rows.Err()
}

// ── Dead letters ─────────────────────────────────────────────────────

func (s *Store) WriteDeadLetter(ctx context.Context, rec *storage.DLQRecord) error {
	if rec == nil {
		return fmt.Errorf("DLQ record is required")
	}
	if rec.RecordHash == "" {
		data, err := json.Marshal(rec.Record)
		if err != nil {
			return err
		}
		rec.RecordHash = storage.RecordHashJSON(data)
	}
	if rec.RecoveryContext.Endpoint != "" {
		trackingCtx, cancel := context.WithTimeout(ctx, time.Second)
		err := s.writeTrackedDeadLetter(trackingCtx, rec)
		cancel()
		if err == nil {
			return nil
		}
		// Never retain a UUID from a rolled-back/unknown metadata transaction.
		// The upsert preserves any previously committed row association.
		rec.RecoveryEventID = ""
		rec.RecoveryTrackingError = "capture_metadata_unavailable"
		s.reportCaptureTrackingFailure(ctx, rec, err)
	}
	return s.writeDeadLetterRow(ctx, rec)
}

func (s *Store) writeDeadLetterRow(ctx context.Context, rec *storage.DLQRecord) error {
	recJSON, err := json.Marshal(rec.Record)
	if err != nil {
		return fmt.Errorf("marshal dlq record: %w", err)
	}
	if rec.IdentityContext.ReplayProvenance == "" {
		rec.IdentityContext = core.NewDLQIdentityContext(rec.Record, rec.Error, rec.Record.Metadata.Database, rec.Record.Metadata.Table)
	}
	identityJSON, err := json.Marshal(rec.IdentityContext)
	if err != nil {
		return fmt.Errorf("marshal dlq identity context: %w", err)
	}
	if rec.RecordHash == "" {
		rec.RecordHash = storage.RecordHashJSON(recJSON)
	}
	if rec.Attempt <= 0 {
		rec.Attempt = 1
	}
	// The unique (job_name, record_hash) index makes the DLQ idempotent: the
	// same failed record captured again (source replay, restart, rebalance)
	// refreshes the existing row instead of appending a duplicate. attempt is
	// incremented so operators can see how often the record keeps failing.
	//
	// created_at is refreshed so repeated failures keep the row at the top of
	// the (newest-first) listing and out of the oldest-first retention purge.
	var recoveryJSON any
	if rec.RecoveryContext.Endpoint != "" {
		data, marshalErr := json.Marshal(rec.RecoveryContext)
		if marshalErr != nil {
			return marshalErr
		}
		recoveryJSON = string(data)
	}
	_, err = s.exec(ctx,
		s.dialect.DeadLetterUpsert(),
		rec.JobName, string(recJSON), rec.Error, rec.ErrorClass, string(identityJSON), rec.Attempt, rec.RecordHash, rec.PipelineVersion, rec.DAGNode, time.Now(),
		recoveryNullable(rec.RecoveryEventID), recoveryNullable(rec.RecoveryOperationID), recoveryJSON, rec.RecoveryTrackingError,
	)
	return err
}

func (s *Store) GetDeadLetterByID(ctx context.Context, jobName string, id int64) (*storage.DLQRecord, error) {
	rec := &storage.DLQRecord{}
	var recJSON string
	var identityJSON string
	var recoveryJSON string
	var errMsg, errClass sql.NullString
	err := s.queryRow(ctx,
		`SELECT id, job_name, record_json, error, error_class, COALESCE(identity_context_json, '{}'), attempt,
		        COALESCE(record_hash, ''), COALESCE(pipeline_version, 0), COALESCE(dag_node, ''), created_at, COALESCE(recovery_event_id,''), COALESCE(recovery_operation_id,''), COALESCE(recovery_context_json,'{}'), COALESCE(recovery_tracking_error,'')
		 FROM dead_letters WHERE job_name=? AND id=?`,
		jobName, id,
	).Scan(&rec.ID, &rec.JobName, &recJSON, &errMsg, &errClass, &identityJSON, &rec.Attempt, &rec.RecordHash, &rec.PipelineVersion, &rec.DAGNode, &rec.CreatedAt, &rec.RecoveryEventID, &rec.RecoveryOperationID, &recoveryJSON, &rec.RecoveryTrackingError)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	rec.Error = errMsg.String
	rec.ErrorClass = errClass.String
	if err := json.Unmarshal([]byte(recJSON), &rec.Record); err != nil {
		return nil, err
	}
	if err := json.Unmarshal([]byte(identityJSON), &rec.IdentityContext); err != nil {
		return nil, fmt.Errorf("unmarshal dlq identity context: %w", err)
	}
	if err := json.Unmarshal([]byte(recoveryJSON), &rec.RecoveryContext); err != nil {
		return nil, fmt.Errorf("unmarshal DLQ recovery context: %w", err)
	}
	core.NormalizePersistedDLQIdentityContext(&rec.IdentityContext)
	return rec, nil
}

func (s *Store) ListDeadLetters(ctx context.Context, filter storage.DLQFilter) ([]*storage.DLQRecord, error) {
	qb := newDLQQueryBuilder(filter)
	rows, err := s.query(ctx, qb.query, qb.args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []*storage.DLQRecord
	for rows.Next() {
		rec := &storage.DLQRecord{}
		var recJSON string
		var identityJSON string
		var recoveryJSON string
		var errMsg, errClass sql.NullString
		if err := rows.Scan(&rec.ID, &rec.JobName, &recJSON, &errMsg, &errClass, &identityJSON, &rec.Attempt, &rec.RecordHash, &rec.PipelineVersion, &rec.DAGNode, &rec.CreatedAt, &rec.RecoveryEventID, &rec.RecoveryOperationID, &recoveryJSON, &rec.RecoveryTrackingError); err != nil {
			return nil, err
		}
		rec.Error = errMsg.String
		rec.ErrorClass = errClass.String
		if err := json.Unmarshal([]byte(recJSON), &rec.Record); err != nil {
			continue
		}
		if err := json.Unmarshal([]byte(identityJSON), &rec.IdentityContext); err != nil {
			return nil, fmt.Errorf("unmarshal dlq identity context: %w", err)
		}
		if err := json.Unmarshal([]byte(recoveryJSON), &rec.RecoveryContext); err != nil {
			return nil, fmt.Errorf("unmarshal DLQ recovery context: %w", err)
		}
		core.NormalizePersistedDLQIdentityContext(&rec.IdentityContext)
		result = append(result, rec)
	}
	return result, rows.Err()
}

func (s *Store) UpdateDeadLetter(ctx context.Context, rec *storage.DLQRecord) error {
	if rec == nil || rec.ID <= 0 || strings.TrimSpace(rec.JobName) == "" {
		return fmt.Errorf("update dlq requires a positive id and job_name")
	}
	if err := s.injectFailure("dlq.update"); err != nil {
		return err
	}
	recJSON, err := json.Marshal(rec.Record)
	if err != nil {
		return fmt.Errorf("marshal dlq record: %w", err)
	}
	core.NormalizePersistedDLQIdentityContext(&rec.IdentityContext)
	identityJSON, err := json.Marshal(rec.IdentityContext)
	if err != nil {
		return fmt.Errorf("marshal dlq identity context: %w", err)
	}
	rec.RecordHash = storage.RecordHashJSON(recJSON)
	result, err := s.exec(ctx,
		`UPDATE dead_letters SET record_json=?, error=?, error_class=?, identity_context_json=?, attempt=?, record_hash=?, pipeline_version=?, dag_node=?, recovery_operation_id=?, recovery_tracking_error=? WHERE job_name=? AND id=?`,
		string(recJSON), rec.Error, rec.ErrorClass, string(identityJSON), rec.Attempt, rec.RecordHash, rec.PipelineVersion, rec.DAGNode, recoveryNullable(rec.RecoveryOperationID), rec.RecoveryTrackingError, rec.JobName, rec.ID)
	if err != nil {
		return err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 {
		return fmt.Errorf("dlq record %s:%d not found", rec.JobName, rec.ID)
	}
	return nil
}

func (s *Store) DeleteDeadLettersByFilter(ctx context.Context, filter storage.DLQFilter) (int64, error) {
	qb := newDLQDeleteBuilder(filter)
	query := qb.query
	if filter.Limit > 0 {
		query = rewriteLimitedDelete(query, filter.Limit, s.dialect.SupportsDeleteLimit())
	}
	selection := strings.Replace(query, "DELETE FROM dead_letters", "SELECT "+recoveryDeletionColumns+" FROM dead_letters", 1)
	kind := "delete"
	if filter.DeletionReason == "retention" {
		kind = "retention"
	}
	return s.abandonRecoveryRows(ctx, selection, qb.args, kind)
}

// rewriteLimitedDelete turns "DELETE FROM t WHERE pred LIMIT N" into a
// portable form. PostgreSQL uses ctid; SQLite/MySQL use id (or rowid fallback).
// supportsBareLimit is reserved for future dialects that accept DELETE LIMIT
// natively; today all three backends use the subquery form for consistency.
func rewriteLimitedDelete(query string, limit int, supportsBareLimit bool) string {
	_ = supportsBareLimit
	const marker = " LIMIT "
	idx := strings.LastIndex(strings.ToUpper(query), marker)
	if idx < 0 || limit <= 0 {
		return query
	}
	body := strings.TrimSpace(query[:idx])
	upper := strings.ToUpper(body)
	fromIdx := strings.Index(upper, " FROM ")
	whereIdx := strings.Index(upper, " WHERE ")
	if fromIdx < 0 || whereIdx < 0 || whereIdx <= fromIdx {
		return query
	}
	table := strings.TrimSpace(body[fromIdx+len(" FROM ") : whereIdx])
	pred := strings.TrimSpace(body[whereIdx+len(" WHERE "):])
	// Prefer id-based subquery (works on SQLite/MySQL/Postgres for tables with id).
	// For tables without id the caller should not pass limit, or use purgeByTime
	// which knows the PK column.
	return fmt.Sprintf(
		`DELETE FROM %s WHERE id IN (SELECT id FROM %s WHERE %s ORDER BY created_at ASC LIMIT %d)`,
		table, table, pred, limit,
	)
}

func (s *Store) DeleteDeadLetterByID(ctx context.Context, jobName string, id int64) error {
	if err := s.injectFailure("dlq.delete"); err != nil {
		return err
	}
	_, err := s.abandonRecoveryRows(ctx, "SELECT "+recoveryDeletionColumns+" FROM dead_letters WHERE job_name=? AND id=?", []any{jobName, id}, "delete")
	return err
}

func (s *Store) DeleteAllDeadLetters(ctx context.Context, jobName string) error {
	_, err := s.abandonRecoveryRows(ctx, "SELECT "+recoveryDeletionColumns+" FROM dead_letters WHERE job_name=?", []any{jobName}, "delete")
	return err
}

// CountDeadLetters returns the total number of DLQ rows for a job. Uses COUNT(*)
// instead of loading rows into memory.
func (s *Store) CountDeadLetters(ctx context.Context, jobName string) (int64, error) {
	var n int64
	err := s.queryRow(ctx, `SELECT COUNT(*) FROM dead_letters WHERE job_name=?`, jobName).Scan(&n)
	if err != nil {
		return 0, err
	}
	return n, nil
}

// EnsureDeadLetterHashUniqueness is the portable post-migration step that makes
// DLQ writes idempotent. It (1) backfills record_hash for legacy rows, (2)
// removes duplicate (job_name, record_hash) rows keeping the oldest, and (3)
// creates the unique index the upsert relies on. It is idempotent and safe to
// run on every startup; migrations run under the migration lock.
func (s *Store) EnsureDeadLetterHashUniqueness(ctx context.Context) error {
	if err := s.backfillDeadLetterHashes(ctx); err != nil {
		return err
	}
	// Keep the oldest row per (job_name, record_hash). The derived table keeps
	// the statement portable: MySQL rejects a subquery that selects from the
	// table being deleted without materialising it.
	if _, err := s.exec(ctx, `DELETE FROM dead_letters WHERE id NOT IN (
		SELECT id FROM (SELECT MIN(id) AS id FROM dead_letters GROUP BY job_name, record_hash) AS keep_rows
	)`); err != nil {
		return fmt.Errorf("deduplicate dead_letters: %w", err)
	}
	if _, err := s.exec(ctx, `CREATE UNIQUE INDEX idx_dlq_job_hash ON dead_letters(job_name, record_hash)`); err != nil && !isIndexAlreadyExists(err) {
		return fmt.Errorf("create dead_letters unique index: %w", err)
	}
	return nil
}

func (s *Store) backfillDeadLetterHashes(ctx context.Context) error {
	rows, err := s.query(ctx, `SELECT id, record_json FROM dead_letters WHERE record_hash IS NULL OR record_hash = ''`)
	if err != nil {
		return fmt.Errorf("list dead_letters missing record_hash: %w", err)
	}
	type pending struct {
		id   int64
		hash string
	}
	var updates []pending
	for rows.Next() {
		var id int64
		var recJSON string
		if err := rows.Scan(&id, &recJSON); err != nil {
			rows.Close()
			return err
		}
		updates = append(updates, pending{id: id, hash: storage.RecordHashJSON([]byte(recJSON))})
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	for _, u := range updates {
		if _, err := s.exec(ctx, `UPDATE dead_letters SET record_hash=? WHERE id=?`, u.hash, u.id); err != nil {
			return fmt.Errorf("backfill dead_letters record_hash for id %d: %w", u.id, err)
		}
	}
	return nil
}

func isIndexAlreadyExists(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "already exists") || strings.Contains(msg, "duplicate key name")
}

// PurgeOldestDeadLetters deletes the oldest DLQ rows across all pipelines. It
// exists so ETL_DLQ_MAX_COUNT evicts deterministically oldest-first instead of
// relying on a LIMIT without ORDER BY.
func (s *Store) PurgeOldestDeadLetters(ctx context.Context, limit int) (int64, error) {
	if limit <= 0 {
		return 0, nil
	}
	selection := fmt.Sprintf("SELECT "+recoveryDeletionColumns+" FROM dead_letters ORDER BY created_at ASC,id ASC LIMIT %d", limit)
	return s.abandonRecoveryRows(ctx, selection, nil, "eviction")
}

// ── DLQ query builders ───────────────────────────────────────────────

type dlqQueryBuilder struct {
	query string
	where string
	args  []any
}

func newDLQQueryBuilder(f storage.DLQFilter) *dlqQueryBuilder {
	where := []string{"job_name = ?"}
	args := []any{f.JobName}
	if f.DAGNode != "" {
		where = append(where, "dag_node = ?")
		args = append(args, f.DAGNode)
	}
	if f.ConnectionName != "" {
		where = append(where, "recovery_event_id IN (SELECT id FROM recovery_events WHERE connection_name=?)")
		args = append(args, f.ConnectionName)
	}
	if f.ID > 0 {
		where = append(where, "id = ?")
		args = append(args, f.ID)
	}
	if f.RecoveryEventID != "" {
		where = append(where, "recovery_event_id = ?")
		args = append(args, f.RecoveryEventID)
	}
	if !f.From.IsZero() {
		where = append(where, "created_at >= ?")
		args = append(args, f.From)
	}
	if !f.Until.IsZero() {
		where = append(where, "created_at <= ?")
		args = append(args, f.Until)
	}
	if f.ErrorClass != "" {
		where = append(where, "error_class = ?")
		args = append(args, f.ErrorClass)
	}
	if f.ErrorContains != "" {
		where = append(where, `error LIKE ? ESCAPE '!'`)
		args = append(args, "%"+escapeLikePattern(f.ErrorContains)+"%")
	}
	if f.Contains != "" {
		where = append(where, `record_json LIKE ? ESCAPE '!'`)
		args = append(args, "%"+escapeLikePattern(f.Contains)+"%")
	}
	limit := f.Limit
	if limit <= 0 {
		limit = 100
	}
	order := "DESC"
	if f.Ascending {
		order = "ASC"
	}
	q := fmt.Sprintf(
		`SELECT id, job_name, record_json, error, error_class, COALESCE(identity_context_json, '{}'), attempt,
		        COALESCE(record_hash, ''), COALESCE(pipeline_version, 0), COALESCE(dag_node, ''), created_at, COALESCE(recovery_event_id,''), COALESCE(recovery_operation_id,''), COALESCE(recovery_context_json,'{}'), COALESCE(recovery_tracking_error,'')
		 FROM dead_letters WHERE %s ORDER BY created_at %s, id %s LIMIT %d OFFSET %d`,
		strings.Join(where, " AND "), order, order, limit, f.Offset,
	)
	return &dlqQueryBuilder{query: q, where: strings.Join(where, " AND "), args: args}
}

// CountDeadLettersFiltered uses exactly the listing predicates, without
// pagination or payload loading. A failed count remains an error.
func (s *Store) CountDeadLettersFiltered(ctx context.Context, filter storage.DLQFilter) (int64, error) {
	qb := newDLQQueryBuilder(filter)
	var count int64
	err := s.queryRow(ctx, "SELECT COUNT(*) FROM dead_letters WHERE "+qb.where, qb.args...).Scan(&count)
	return count, err
}

// escapeLikePattern neutralises LIKE wildcards in operator-supplied search
// text so a literal '%' or '_' matches itself instead of scanning every row.
// The escape character is '!' rather than a backslash: MySQL treats a
// backslash inside a string literal as an escape, so a backslash ESCAPE clause
// is not portable across SQLite/MySQL/PostgreSQL.
func escapeLikePattern(value string) string {
	value = strings.ReplaceAll(value, "!", "!!")
	value = strings.ReplaceAll(value, "%", "!%")
	value = strings.ReplaceAll(value, "_", "!_")
	return value
}

type dlqDeleteBuilder struct {
	query string
	args  []any
}

func newDLQDeleteBuilder(f storage.DLQFilter) *dlqDeleteBuilder {
	var where []string
	var args []any
	if f.DAGNode != "" {
		where = append(where, "dag_node = ?")
		args = append(args, f.DAGNode)
	}
	if f.ConnectionName != "" {
		where = append(where, "recovery_event_id IN (SELECT id FROM recovery_events WHERE connection_name=?)")
		args = append(args, f.ConnectionName)
	}
	if f.ID > 0 {
		where = append(where, "id = ?")
		args = append(args, f.ID)
	}
	if f.RecoveryEventID != "" {
		where = append(where, "recovery_event_id = ?")
		args = append(args, f.RecoveryEventID)
	}
	// Empty JobName means cross-pipeline purge (janitor TTL / max-count paths).
	if f.JobName != "" {
		where = append(where, "job_name = ?")
		args = append(args, f.JobName)
	}
	if !f.From.IsZero() {
		where = append(where, "created_at >= ?")
		args = append(args, f.From)
	}
	if !f.Until.IsZero() {
		where = append(where, "created_at <= ?")
		args = append(args, f.Until)
	}
	if f.ErrorClass != "" {
		where = append(where, "error_class = ?")
		args = append(args, f.ErrorClass)
	}
	if f.ErrorContains != "" {
		where = append(where, `error LIKE ? ESCAPE '!'`)
		args = append(args, "%"+escapeLikePattern(f.ErrorContains)+"%")
	}
	if f.Contains != "" {
		where = append(where, `record_json LIKE ? ESCAPE '!'`)
		args = append(args, "%"+escapeLikePattern(f.Contains)+"%")
	}
	if len(where) == 0 {
		// Refuse unscoped DELETE FROM dead_letters; callers must set a filter.
		return &dlqDeleteBuilder{query: `DELETE FROM dead_letters WHERE 1=0`, args: nil}
	}
	pred := strings.Join(where, " AND ")
	q := fmt.Sprintf(`DELETE FROM dead_letters WHERE %s`, pred)
	if f.Limit > 0 {
		// SQLite/MySQL accept LIMIT on DELETE. Postgres needs a ctid subquery;
		// DeleteDeadLettersByFilter rewrites when the dialect forbids LIMIT.
		q = fmt.Sprintf(`%s LIMIT %d`, q, f.Limit)
	}
	return &dlqDeleteBuilder{query: q, args: args}
}

// ── Audit ────────────────────────────────────────────────────────────

func (s *Store) WriteAudit(ctx context.Context, entry *storage.AuditEntry) error {
	_, err := s.exec(ctx,
		`INSERT INTO audit_logs (action, method, path, target, remote, created_at)
		 VALUES (?, ?, ?, ?, ?, ?)`,
		entry.Action, entry.Method, entry.Path, entry.Target, entry.Remote, time.Now(),
	)
	return err
}

// WriteAuditFidelity writes an audit row preserving the original id and
// created_at (restore fidelity, IT-3/T3.4). Used by backup restore so audit
// rows are byte-identical to the snapshot.
func (s *Store) WriteAuditFidelity(ctx context.Context, entry *storage.AuditEntry) error {
	if entry == nil {
		return fmt.Errorf("nil audit entry")
	}
	return s.insertBackupRow(ctx, "audit_logs", "id,action,method,path,target,remote,created_at",
		entry.ID, entry.Action, entry.Method, entry.Path, entry.Target, entry.Remote, entry.CreatedAt,
	)
}

func (s *Store) ListAudit(ctx context.Context, limit int) ([]*storage.AuditEntry, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.query(ctx,
		`SELECT id, action, method, path, target, remote, created_at
		 FROM audit_logs ORDER BY created_at DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []*storage.AuditEntry
	for rows.Next() {
		e := &storage.AuditEntry{}
		if err := rows.Scan(&e.ID, &e.Action, &e.Method, &e.Path, &e.Target, &e.Remote, &e.CreatedAt); err != nil {
			return nil, err
		}
		result = append(result, e)
	}
	return result, rows.Err()
}

// ── Run history ──────────────────────────────────────────────────────

func (s *Store) RecordRunStart(ctx context.Context, jobName string) (int64, error) {
	if err := s.injectFailure("run_history.start"); err != nil {
		return 0, err
	}
	query := `INSERT INTO run_history (job_name, status, started_at) VALUES (?, 'running', CURRENT_TIMESTAMP)`
	if s.dialect.RunHistoryInsertReturningID() {
		var id int64
		err := s.queryRow(ctx, query+` RETURNING id`, jobName).Scan(&id)
		return id, err
	}
	res, err := s.exec(ctx, query, jobName)
	if err != nil {
		return 0, err
	}
	return res.LastInsertId()
}

func (s *Store) RecordRunEnd(ctx context.Context, runID int64, status string, read, written, failed, dlq, durationMs int64, failure ...storage.RunError) error {
	if err := s.injectFailure("run_history.end"); err != nil {
		return err
	}
	detail := storage.RunError{}
	if len(failure) > 0 {
		detail = storage.SafeRunError(failure[0])
	}
	finished := time.Now().UTC()
	if detail.CompletedAt != nil {
		finished = *detail.CompletedAt
	}
	result, err := s.exec(ctx,
		`UPDATE run_history SET status=?, finished_at=?, duration_ms=?, records_read=?, records_written=?, records_failed=?, records_dlq=?, last_error=?, last_error_code=?, last_error_remediation=? WHERE id=?`,
		status, finished, durationMs, read, written, failed, dlq, detail.LastError, detail.LastErrorCode, detail.LastErrorRemediation, runID)
	if err != nil {
		return err
	}
	rows, err := result.RowsAffected()
	if err == nil && rows == 0 {
		var exists int
		if lookupErr := s.queryRow(ctx, "SELECT COUNT(*) FROM run_history WHERE id=?", runID).Scan(&exists); lookupErr != nil {
			return lookupErr
		}
		if exists != 1 {
			return fmt.Errorf("run history %d not found", runID)
		}
	}
	return err
}

// WriteRunRecordFidelity inserts a run-history row exactly as recorded in a
// snapshot: original id, job name, timestamps and stats are preserved instead
// of being recomputed through RecordRunStart/End (IT-3/T3.4).
func (s *Store) WriteRunRecordFidelity(ctx context.Context, r *storage.RunRecord) error {
	if r == nil {
		return fmt.Errorf("nil run record")
	}
	return s.insertBackupRow(ctx, "run_history", "id,job_name,status,started_at,finished_at,duration_ms,records_read,records_written,records_failed,records_dlq,last_error,last_error_code,last_error_remediation",
		r.ID, r.JobName, r.Status, r.StartedAt, r.FinishedAt, r.DurationMs,
		r.RecordsRead, r.RecordsWritten, r.RecordsFailed, r.RecordsDLQ, r.LastError, r.LastErrorCode, r.LastErrorRemediation)
}

func (s *Store) ListRunHistory(ctx context.Context, jobName string, limit int) ([]*storage.RunRecord, error) {
	if limit <= 0 {
		limit = 20
	}
	rows, err := s.query(ctx,
		`SELECT id, job_name, status, started_at, finished_at, duration_ms, records_read, records_written, records_failed, records_dlq, last_error, last_error_code, last_error_remediation
		 FROM run_history WHERE job_name=? ORDER BY started_at DESC, id DESC LIMIT ?`, jobName, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []*storage.RunRecord
	for rows.Next() {
		r := &storage.RunRecord{}
		var finishedAt sql.NullTime
		if err := rows.Scan(&r.ID, &r.JobName, &r.Status, &r.StartedAt, &finishedAt, &r.DurationMs, &r.RecordsRead, &r.RecordsWritten, &r.RecordsFailed, &r.RecordsDLQ, &r.LastError, &r.LastErrorCode, &r.LastErrorRemediation); err != nil {
			return nil, err
		}
		if finishedAt.Valid {
			r.FinishedAt = &finishedAt.Time
		}
		result = append(result, r)
	}
	return result, rows.Err()
}

// ListAuditPaged pages audit rows ascending by id for full-table backup
// export (IT-3/T3.3). It exists alongside ListAudit's API-facing limit view.
func (s *Store) ListAuditPaged(ctx context.Context, afterID int64, limit int) ([]*storage.AuditEntry, error) {
	if limit <= 0 {
		limit = 1000
	}
	rows, err := s.query(ctx,
		`SELECT id, action, method, path, target, remote, created_at
		 FROM audit_logs WHERE id > ? ORDER BY id ASC LIMIT ?`, afterID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []*storage.AuditEntry
	for rows.Next() {
		e := &storage.AuditEntry{}
		if err := rows.Scan(&e.ID, &e.Action, &e.Method, &e.Path, &e.Target, &e.Remote, &e.CreatedAt); err != nil {
			return nil, err
		}
		result = append(result, e)
	}
	return result, rows.Err()
}

// ListRunHistoryPaged pages run-history rows ascending by id for full-table
// backup export (IT-3/T3.3).
func (s *Store) ListRunHistoryPaged(ctx context.Context, afterID int64, limit int) ([]*storage.RunRecord, error) {
	if limit <= 0 {
		limit = 1000
	}
	rows, err := s.query(ctx,
		`SELECT id, job_name, status, started_at, finished_at, duration_ms, records_read, records_written, records_failed, records_dlq, last_error, last_error_code, last_error_remediation
		 FROM run_history WHERE id > ? ORDER BY id ASC LIMIT ?`, afterID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []*storage.RunRecord
	for rows.Next() {
		r := &storage.RunRecord{}
		var finishedAt sql.NullTime
		if err := rows.Scan(&r.ID, &r.JobName, &r.Status, &r.StartedAt, &finishedAt, &r.DurationMs, &r.RecordsRead, &r.RecordsWritten, &r.RecordsFailed, &r.RecordsDLQ, &r.LastError, &r.LastErrorCode, &r.LastErrorRemediation); err != nil {
			return nil, err
		}
		if finishedAt.Valid {
			r.FinishedAt = &finishedAt.Time
		}
		result = append(result, r)
	}
	return result, rows.Err()
}

// ── Worker registry ──────────────────────────────────────────────────

func (s *Store) RegisterWorker(ctx context.Context, info *storage.WorkerInfo) error {
	labelsJSON := "{}"
	if info.Labels != nil {
		if b, err := json.Marshal(info.Labels); err == nil {
			labelsJSON = string(b)
		}
	}
	_, err := s.exec(ctx, s.dialect.WorkerUpsert(), info.ID, info.Host, info.Port, info.Slots, labelsJSON)
	return err
}

func (s *Store) Heartbeat(ctx context.Context, workerID string) error {
	_, err := s.exec(ctx,
		`UPDATE workers SET last_heartbeat=CURRENT_TIMESTAMP, status='online' WHERE id=?`, workerID)
	return err
}

func (s *Store) ListWorkers(ctx context.Context) ([]*storage.WorkerInfo, error) {
	rows, err := s.query(ctx,
		`SELECT id, host, port, slots, status, labels, last_heartbeat, registered_at FROM workers ORDER BY registered_at`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []*storage.WorkerInfo
	for rows.Next() {
		w := &storage.WorkerInfo{}
		var labelsStr string
		if err := rows.Scan(&w.ID, &w.Host, &w.Port, &w.Slots, &w.Status, &labelsStr, &w.LastHeartbeat, &w.RegisteredAt); err != nil {
			return nil, err
		}
		if labelsStr != "" && labelsStr != "{}" {
			_ = json.Unmarshal([]byte(labelsStr), &w.Labels)
		}
		result = append(result, w)
	}
	return result, rows.Err()
}

func (s *Store) DeregisterWorker(ctx context.Context, workerID string) error {
	_, err := s.exec(ctx, `DELETE FROM workers WHERE id=?`, workerID)
	return err
}

// ── Task assignments ─────────────────────────────────────────────────

func (s *Store) CreateTask(ctx context.Context, task *storage.TaskAssignment) error {
	labelsJSON := "{}"
	if task.RequiredLabels != nil {
		if b, err := json.Marshal(task.RequiredLabels); err == nil {
			labelsJSON = string(b)
		}
	}
	_, err := s.exec(ctx,
		`INSERT INTO task_assignments (task_id, pipeline, worker_id, status, assigned_at, shard_index, shard_total, required_labels, generation, attempt, lease_expires_at, last_error)
		 VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP, ?, ?, ?, ?, ?, ?, ?)`,
		task.TaskID, task.Pipeline, task.WorkerID, task.Status, task.ShardIndex, task.ShardTotal, labelsJSON,
		task.Generation, task.Attempt, task.LeaseExpiresAt, task.LastError)
	return err
}

func (s *Store) UpdateTask(ctx context.Context, task *storage.TaskAssignment) error {
	_, err := s.exec(ctx,
		`UPDATE task_assignments SET status=?, worker_id=?, started_at=?, finished_at=?, generation=?, attempt=?, lease_expires_at=?, last_error=? WHERE task_id=?`,
		task.Status, task.WorkerID, task.StartedAt, task.FinishedAt, task.Generation, task.Attempt, task.LeaseExpiresAt, task.LastError, task.TaskID)
	return err
}

// ClaimTask finds the oldest pending task whose RequiredLabels are satisfied by
// workerLabels and CAS-claims it under workerID. Generation and attempt are
// incremented; a lease is granted for leaseTTL (defaults to DefaultTaskLeaseTTL).
func (s *Store) ClaimTask(ctx context.Context, workerID string, workerLabels map[string]string, leaseTTL time.Duration) (*storage.TaskAssignment, error) {
	if workerID == "" {
		return nil, fmt.Errorf("claim task: worker id is required")
	}
	if leaseTTL <= 0 {
		leaseTTL = storage.DefaultTaskLeaseTTL
	}
	tasks, err := s.ListTasks(ctx, "")
	if err != nil {
		return nil, err
	}
	now := time.Now()
	leaseUntil := now.Add(leaseTTL)
	for _, t := range tasks {
		if t.Status != "pending" {
			continue
		}
		if !taskLabelsMatch(workerLabels, t.RequiredLabels) {
			continue
		}
		newGen := t.Generation + 1
		newAttempt := t.Attempt + 1
		res, err := s.exec(ctx,
			`UPDATE task_assignments
			 SET status='assigned', worker_id=?, generation=?, attempt=?, assigned_at=?, started_at=NULL, finished_at=NULL, lease_expires_at=?, last_error=''
			 WHERE task_id=? AND status='pending' AND generation=?`,
			workerID, newGen, newAttempt, now, leaseUntil, t.TaskID, t.Generation)
		if err != nil {
			return nil, err
		}
		affected, _ := res.RowsAffected()
		if affected == 0 {
			// Lost the race — another worker claimed it; try the next pending task.
			continue
		}
		t.WorkerID = workerID
		t.Status = "assigned"
		t.Generation = newGen
		t.Attempt = newAttempt
		t.AssignedAt = &now
		t.StartedAt = nil
		t.FinishedAt = nil
		t.LeaseExpiresAt = &leaseUntil
		t.LastError = ""
		return t, nil
	}
	return nil, nil
}

// CASUpdateTask updates a task only when the caller still owns the generation.
func (s *Store) CASUpdateTask(ctx context.Context, task *storage.TaskAssignment) error {
	if task == nil || task.TaskID == "" {
		return fmt.Errorf("cas update task: task_id is required")
	}
	res, err := s.exec(ctx,
		`UPDATE task_assignments
		 SET status=?, worker_id=?, started_at=?, finished_at=?, lease_expires_at=?, last_error=?, attempt=?
		 WHERE task_id=? AND worker_id=? AND generation=?`,
		task.Status, task.WorkerID, task.StartedAt, task.FinishedAt, task.LeaseExpiresAt, task.LastError, task.Attempt,
		task.TaskID, task.WorkerID, task.Generation)
	if err != nil {
		return err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 {
		return storage.ErrTaskFenced
	}
	return nil
}

// GetTask returns a single task by task_id (including terminal statuses).
func (s *Store) GetTask(ctx context.Context, taskID string) (*storage.TaskAssignment, error) {
	rows, err := s.query(ctx,
		`SELECT id, task_id, pipeline, shard_index, shard_total, worker_id, status, assigned_at, started_at, finished_at, required_labels, generation, attempt, lease_expires_at, last_error
		 FROM task_assignments WHERE task_id=? LIMIT 1`, taskID)
	if err != nil {
		if isMissingTaskFenceCols(err) {
			return s.getTaskLegacy(ctx, taskID)
		}
		return nil, err
	}
	defer rows.Close()
	tasks, err := scanTasks(rows)
	if err != nil {
		return nil, err
	}
	if len(tasks) == 0 {
		return nil, nil
	}
	return tasks[0], nil
}

func (s *Store) ListTasks(ctx context.Context, pipeline string) ([]*storage.TaskAssignment, error) {
	var rows *sql.Rows
	var err error
	if pipeline == "" {
		// All-pipelines view is used by dispatch (AssignNextTask,
		// ReassignStaleTasks, worker poll) which only needs ACTIVE tasks.
		// Filter to non-terminal statuses so completed/failed rows don't crowd
		// out pending ones under the LIMIT (ST-1). The active-task count is
		// bounded by total in-flight shards, so 1000 is effectively unlimited.
		rows, err = s.query(ctx,
			`SELECT id, task_id, pipeline, shard_index, shard_total, worker_id, status, assigned_at, started_at, finished_at, required_labels, generation, attempt, lease_expires_at, last_error
			 FROM task_assignments
			 WHERE status IN ('pending','assigned','running')
			 ORDER BY assigned_at DESC LIMIT 1000`)
	} else {
		rows, err = s.query(ctx,
			`SELECT id, task_id, pipeline, shard_index, shard_total, worker_id, status, assigned_at, started_at, finished_at, required_labels, generation, attempt, lease_expires_at, last_error
			 FROM task_assignments WHERE pipeline=? ORDER BY assigned_at DESC LIMIT 1000`, pipeline)
	}
	if err != nil {
		// Fallback for DBs where the migration hasn't been applied yet:
		// retry without fencing columns / required_labels.
		if isMissingTaskFenceCols(err) {
			return s.listTasksNoFence(ctx, pipeline)
		}
		if strings.Contains(err.Error(), "no such column: required_labels") {
			return s.listTasksNoLabels(ctx, pipeline)
		}
		return nil, err
	}
	defer rows.Close()
	return scanTasks(rows)
}

func isMissingTaskFenceCols(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "no such column: generation") ||
		strings.Contains(msg, "no such column: attempt") ||
		strings.Contains(msg, "no such column: lease_expires_at") ||
		strings.Contains(msg, "no such column: last_error") ||
		strings.Contains(msg, "Unknown column 'generation'") ||
		strings.Contains(msg, "Unknown column 'attempt'") ||
		strings.Contains(msg, "Unknown column 'lease_expires_at'") ||
		strings.Contains(msg, "Unknown column 'last_error'")
}

func taskLabelsMatch(workerLabels, required map[string]string) bool {
	if len(required) == 0 {
		return true
	}
	for k, v := range required {
		if workerLabels == nil || workerLabels[k] != v {
			return false
		}
	}
	return true
}

func scanTasks(rows *sql.Rows) ([]*storage.TaskAssignment, error) {
	var result []*storage.TaskAssignment
	for rows.Next() {
		t := &storage.TaskAssignment{}
		var workerID sql.NullString
		var assignedAt, startedAt, finishedAt, leaseAt sql.NullTime
		var labelsStr string
		var lastError sql.NullString
		var generation sql.NullInt64
		var attempt sql.NullInt64
		if err := rows.Scan(
			&t.ID, &t.TaskID, &t.Pipeline, &t.ShardIndex, &t.ShardTotal, &workerID, &t.Status,
			&assignedAt, &startedAt, &finishedAt, &labelsStr,
			&generation, &attempt, &leaseAt, &lastError,
		); err != nil {
			return nil, err
		}
		t.WorkerID = workerID.String
		t.Generation = generation.Int64
		t.Attempt = int(attempt.Int64)
		t.LastError = lastError.String
		if assignedAt.Valid {
			t.AssignedAt = &assignedAt.Time
		}
		if startedAt.Valid {
			t.StartedAt = &startedAt.Time
		}
		if finishedAt.Valid {
			t.FinishedAt = &finishedAt.Time
		}
		if leaseAt.Valid {
			t.LeaseExpiresAt = &leaseAt.Time
		}
		if labelsStr != "" && labelsStr != "{}" {
			_ = json.Unmarshal([]byte(labelsStr), &t.RequiredLabels)
		}
		result = append(result, t)
	}
	return result, rows.Err()
}

func (s *Store) getTaskLegacy(ctx context.Context, taskID string) (*storage.TaskAssignment, error) {
	rows, err := s.query(ctx,
		`SELECT id, task_id, pipeline, shard_index, shard_total, worker_id, status, assigned_at, started_at, finished_at, required_labels
		 FROM task_assignments WHERE task_id=? LIMIT 1`, taskID)
	if err != nil {
		if strings.Contains(err.Error(), "no such column: required_labels") {
			return s.getTaskNoLabels(ctx, taskID)
		}
		return nil, err
	}
	defer rows.Close()
	tasks, err := scanTasksLegacy(rows)
	if err != nil {
		return nil, err
	}
	if len(tasks) == 0 {
		return nil, nil
	}
	return tasks[0], nil
}

func (s *Store) getTaskNoLabels(ctx context.Context, taskID string) (*storage.TaskAssignment, error) {
	rows, err := s.query(ctx,
		`SELECT id, task_id, pipeline, shard_index, shard_total, worker_id, status, assigned_at, started_at, finished_at
		 FROM task_assignments WHERE task_id=? LIMIT 1`, taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	tasks, err := scanTasksNoLabels(rows)
	if err != nil {
		return nil, err
	}
	if len(tasks) == 0 {
		return nil, nil
	}
	return tasks[0], nil
}

func (s *Store) listTasksNoFence(ctx context.Context, pipeline string) ([]*storage.TaskAssignment, error) {
	var rows *sql.Rows
	var err error
	if pipeline == "" {
		rows, err = s.query(ctx,
			`SELECT id, task_id, pipeline, shard_index, shard_total, worker_id, status, assigned_at, started_at, finished_at, required_labels
			 FROM task_assignments
			 WHERE status IN ('pending','assigned','running')
			 ORDER BY assigned_at DESC LIMIT 1000`)
	} else {
		rows, err = s.query(ctx,
			`SELECT id, task_id, pipeline, shard_index, shard_total, worker_id, status, assigned_at, started_at, finished_at, required_labels
			 FROM task_assignments WHERE pipeline=? ORDER BY assigned_at DESC LIMIT 1000`, pipeline)
	}
	if err != nil {
		if strings.Contains(err.Error(), "no such column: required_labels") {
			return s.listTasksNoLabels(ctx, pipeline)
		}
		return nil, err
	}
	defer rows.Close()
	return scanTasksLegacy(rows)
}

func scanTasksLegacy(rows *sql.Rows) ([]*storage.TaskAssignment, error) {
	var result []*storage.TaskAssignment
	for rows.Next() {
		t := &storage.TaskAssignment{}
		var workerID sql.NullString
		var assignedAt, startedAt, finishedAt sql.NullTime
		var labelsStr string
		if err := rows.Scan(&t.ID, &t.TaskID, &t.Pipeline, &t.ShardIndex, &t.ShardTotal, &workerID, &t.Status, &assignedAt, &startedAt, &finishedAt, &labelsStr); err != nil {
			return nil, err
		}
		t.WorkerID = workerID.String
		if assignedAt.Valid {
			t.AssignedAt = &assignedAt.Time
		}
		if startedAt.Valid {
			t.StartedAt = &startedAt.Time
		}
		if finishedAt.Valid {
			t.FinishedAt = &finishedAt.Time
		}
		if labelsStr != "" && labelsStr != "{}" {
			_ = json.Unmarshal([]byte(labelsStr), &t.RequiredLabels)
		}
		result = append(result, t)
	}
	return result, rows.Err()
}

func scanTasksNoLabels(rows *sql.Rows) ([]*storage.TaskAssignment, error) {
	var result []*storage.TaskAssignment
	for rows.Next() {
		t := &storage.TaskAssignment{}
		var workerID sql.NullString
		var assignedAt, startedAt, finishedAt sql.NullTime
		if err := rows.Scan(&t.ID, &t.TaskID, &t.Pipeline, &t.ShardIndex, &t.ShardTotal, &workerID, &t.Status, &assignedAt, &startedAt, &finishedAt); err != nil {
			return nil, err
		}
		t.WorkerID = workerID.String
		if assignedAt.Valid {
			t.AssignedAt = &assignedAt.Time
		}
		if startedAt.Valid {
			t.StartedAt = &startedAt.Time
		}
		if finishedAt.Valid {
			t.FinishedAt = &finishedAt.Time
		}
		result = append(result, t)
	}
	return result, rows.Err()
}

// listTasksNoLabels is a fallback for databases that haven't yet applied
// migration 8 (required_labels). It returns tasks without label info so the
// dispatcher treats them as unconstrained (backwards-compatible).
func (s *Store) listTasksNoLabels(ctx context.Context, pipeline string) ([]*storage.TaskAssignment, error) {
	var rows *sql.Rows
	var err error
	if pipeline == "" {
		rows, err = s.query(ctx,
			`SELECT id, task_id, pipeline, shard_index, shard_total, worker_id, status, assigned_at, started_at, finished_at
			 FROM task_assignments
			 WHERE status IN ('pending','assigned','running')
			 ORDER BY assigned_at DESC LIMIT 1000`)
	} else {
		rows, err = s.query(ctx,
			`SELECT id, task_id, pipeline, shard_index, shard_total, worker_id, status, assigned_at, started_at, finished_at
			 FROM task_assignments WHERE pipeline=? ORDER BY assigned_at DESC LIMIT 1000`, pipeline)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanTasksNoLabels(rows)
}

// ── Plugin registry ──────────────────────────────────────────────────

func (s *Store) SavePlugin(ctx context.Context, p *storage.PluginEntry) error {
	_, err := s.exec(ctx, s.dialect.PluginUpsert(),
		p.Name,
		p.Kind,
		p.WASMPath,
		p.Version,
		p.ABI,
		p.MinRuntimeVersion,
		p.ManifestJSON,
		s.dialect.BoolValue(p.ManifestValidated),
		s.dialect.BoolValue(p.Enabled),
	)
	return err
}

func (s *Store) GetPlugin(ctx context.Context, name string) (*storage.PluginEntry, error) {
	p := &storage.PluginEntry{}
	var enabled, manifestValidated any
	err := s.queryRow(ctx,
		`SELECT name, kind, wasm_path, version, COALESCE(abi, ''), COALESCE(min_runtime_version, ''), COALESCE(manifest_json, ''), manifest_validated, enabled, installed_at FROM plugins WHERE name=?`, name,
	).Scan(&p.Name, &p.Kind, &p.WASMPath, &p.Version, &p.ABI, &p.MinRuntimeVersion, &p.ManifestJSON, &manifestValidated, &enabled, &p.InstalledAt)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	p.ManifestValidated = dbBool(manifestValidated)
	p.Enabled = dbBool(enabled)
	return p, err
}

func (s *Store) ListPlugins(ctx context.Context) ([]*storage.PluginEntry, error) {
	rows, err := s.query(ctx,
		`SELECT name, kind, wasm_path, version, COALESCE(abi, ''), COALESCE(min_runtime_version, ''), COALESCE(manifest_json, ''), manifest_validated, enabled, installed_at FROM plugins ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []*storage.PluginEntry
	for rows.Next() {
		p := &storage.PluginEntry{}
		var enabled, manifestValidated any
		if err := rows.Scan(&p.Name, &p.Kind, &p.WASMPath, &p.Version, &p.ABI, &p.MinRuntimeVersion, &p.ManifestJSON, &manifestValidated, &enabled, &p.InstalledAt); err != nil {
			return nil, err
		}
		p.ManifestValidated = dbBool(manifestValidated)
		p.Enabled = dbBool(enabled)
		result = append(result, p)
	}
	return result, rows.Err()
}

func dbBool(v any) bool {
	switch x := v.(type) {
	case bool:
		return x
	case int:
		return x != 0
	case int8:
		return x != 0
	case int16:
		return x != 0
	case int32:
		return x != 0
	case int64:
		return x != 0
	case []byte:
		return string(x) == "1" || strings.EqualFold(string(x), "true")
	case string:
		return x == "1" || strings.EqualFold(x, "true")
	default:
		s := fmt.Sprint(v)
		return s == "1" || strings.EqualFold(s, "true")
	}
}

func (s *Store) DeletePlugin(ctx context.Context, name string) error {
	_, err := s.exec(ctx, `DELETE FROM plugins WHERE name=?`, name)
	return err
}

// ── Connection catalog ───────────────────────────────────────────────

func (s *Store) SaveConnection(ctx context.Context, c *storage.ConnectionEntry) error {
	if c == nil {
		return fmt.Errorf("connection is required")
	}
	cfg, err := json.Marshal(c.Config)
	if err != nil {
		return fmt.Errorf("marshal connection config: %w", err)
	}
	return s.withReferenceGuard(ctx, func(txCtx context.Context) error {
		var oldKind, oldType string
		err := s.queryRow(txCtx, "SELECT kind,type FROM connections WHERE name=?"+s.currentReadSuffix(), c.Name).Scan(&oldKind, &oldType)
		if err != nil && err != sql.ErrNoRows {
			return err
		}
		if err == nil && (oldKind != c.Kind || oldType != c.Type) {
			report, err := s.referenceReport(txCtx, c.Name)
			if err != nil {
				return err
			}
			if !report.Known || len(report.References) > 0 {
				return referenceConflict("connection_in_use", "cannot change the kind or type of a referenced connection", report)
			}
		}
		_, err = s.exec(txCtx, s.dialect.ConnectionUpsert(), c.Name, c.Kind, c.Type, string(cfg), c.LastStatus, c.LastError, c.LastTestedAt)
		return err
	})
}

func (s *Store) GetConnection(ctx context.Context, name string) (*storage.ConnectionEntry, error) {
	c := &storage.ConnectionEntry{}
	var cfg string
	var lastTestedAt sql.NullTime
	err := s.queryRow(ctx,
		`SELECT name, kind, type, config_json, COALESCE(last_status, ''), COALESCE(last_error, ''), last_tested_at, created_at, updated_at
		 FROM connections WHERE name=?`, name,
	).Scan(&c.Name, &c.Kind, &c.Type, &cfg, &c.LastStatus, &c.LastError, &lastTestedAt, &c.CreatedAt, &c.UpdatedAt)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if cfg != "" {
		if err := json.Unmarshal([]byte(cfg), &c.Config); err != nil {
			return nil, fmt.Errorf("unmarshal connection config: %w", err)
		}
	}
	if c.Config == nil {
		c.Config = map[string]any{}
	}
	if lastTestedAt.Valid {
		c.LastTestedAt = &lastTestedAt.Time
	}
	return c, nil
}

func (s *Store) ListConnections(ctx context.Context) ([]*storage.ConnectionEntry, error) {
	rows, err := s.query(ctx,
		`SELECT name, kind, type, config_json, COALESCE(last_status, ''), COALESCE(last_error, ''), last_tested_at, created_at, updated_at
		 FROM connections ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []*storage.ConnectionEntry
	for rows.Next() {
		c := &storage.ConnectionEntry{}
		var cfg string
		var lastTestedAt sql.NullTime
		if err := rows.Scan(&c.Name, &c.Kind, &c.Type, &cfg, &c.LastStatus, &c.LastError, &lastTestedAt, &c.CreatedAt, &c.UpdatedAt); err != nil {
			return nil, err
		}
		if cfg != "" {
			if err := json.Unmarshal([]byte(cfg), &c.Config); err != nil {
				return nil, fmt.Errorf("unmarshal connection config: %w", err)
			}
		}
		if c.Config == nil {
			c.Config = map[string]any{}
		}
		if lastTestedAt.Valid {
			c.LastTestedAt = &lastTestedAt.Time
		}
		result = append(result, c)
	}
	return result, rows.Err()
}

func (s *Store) DeleteConnection(ctx context.Context, name string) error {
	return s.withReferenceGuard(ctx, func(txCtx context.Context) error {
		report, err := s.referenceReport(txCtx, name)
		if err != nil {
			return err
		}
		if !report.Known || len(report.References) > 0 {
			return referenceConflict("connection_in_use", "connection is referenced by current pipelines or unreadable saved specs", report)
		}
		_, err = s.exec(txCtx, `DELETE FROM connections WHERE name=?`, name)
		return err
	})
}

func (s *Store) UpdateConnectionHealth(ctx context.Context, name, status, lastError string, testedAt time.Time) error {
	_, err := s.exec(ctx,
		`UPDATE connections SET last_status=?, last_error=?, last_tested_at=?, updated_at=CURRENT_TIMESTAMP WHERE name=?`,
		status, lastError, testedAt, name)
	return err
}

// ── Settings ─────────────────────────────────────────────────────────

func (s *Store) GetSetting(ctx context.Context, key string) (string, error) {
	var val string
	err := s.queryRow(ctx, fmt.Sprintf(`SELECT value FROM settings WHERE %s=?`, s.dialect.SettingKeyColumn()), key).Scan(&val)
	if err == sql.ErrNoRows {
		return "", nil
	}
	return val, err
}

func (s *Store) SetSetting(ctx context.Context, key, value string) error {
	_, err := s.exec(ctx, s.dialect.SettingUpsert(), key, value)
	return err
}

func (s *Store) ListSettings(ctx context.Context) (map[string]string, error) {
	rows, err := s.query(ctx, fmt.Sprintf(`SELECT %s, value FROM settings`, s.dialect.SettingKeyColumn()))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := map[string]string{}
	for rows.Next() {
		var k, v string
		if err := rows.Scan(&k, &v); err != nil {
			return nil, err
		}
		result[k] = v
	}
	return result, rows.Err()
}

// ── Retention / inventory (PR-1.3) ───────────────────────────────────

// PurgeAuditBefore deletes audit_logs with created_at <= cutoff.
// limit caps rows deleted when > 0; 0 means unlimited.
func (s *Store) PurgeAuditBefore(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	return s.purgeByTime(ctx, "audit_logs", "created_at <= ?", "created_at", cutoff, limit)
}

// PurgeRunHistoryBefore deletes finished run_history rows with started_at <= cutoff.
func (s *Store) PurgeRunHistoryBefore(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	return s.purgeByTime(ctx, "run_history",
		"finished_at IS NOT NULL AND started_at <= ?", "started_at", cutoff, limit)
}

// PurgeFinishedTasksBefore deletes terminal task_assignments with finished_at <= cutoff.
func (s *Store) PurgeFinishedTasksBefore(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	return s.purgeByTime(ctx, "task_assignments",
		"status IN ('completed','failed','cancelled') AND finished_at IS NOT NULL AND finished_at <= ?",
		"finished_at", cutoff, limit)
}

func (s *Store) purgeByTime(ctx context.Context, table, pred, orderCol string, cutoff time.Time, limit int) (int64, error) {
	var q string
	if limit > 0 {
		// Portable limited delete via id subquery (works on SQLite/MySQL/Postgres).
		q = fmt.Sprintf(
			`DELETE FROM %s WHERE id IN (SELECT id FROM %s WHERE %s ORDER BY %s ASC LIMIT %d)`,
			table, table, pred, orderCol, limit,
		)
	} else {
		q = fmt.Sprintf(`DELETE FROM %s WHERE %s`, table, pred)
	}
	res, err := s.exec(ctx, q, cutoff)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// CountObjects returns row counts for every control-plane table covered by backup.
func (s *Store) CountObjects(ctx context.Context) (storage.ObjectCounts, error) {
	var c storage.ObjectCounts
	tables := []struct {
		name string
		dst  *int
	}{
		{"pipelines", &c.Pipelines},
		{"pipeline_versions", &c.PipelineVersions},
		{"checkpoints", &c.Checkpoints},
		{"dead_letters", &c.DeadLetters},
		{"audit_logs", &c.AuditLogs},
		{"run_history", &c.RunHistory},
		{"workers", &c.Workers},
		{"task_assignments", &c.Tasks},
		{"plugins", &c.Plugins},
		{"connections", &c.Connections},
		{"verification_summaries", &c.VerificationSummaries},
		{"submission_receipts", &c.SubmissionReceipts},
		{"diagnostic_events", &c.DiagnosticEvents},
		{"recovery_events", &c.RecoveryEvents},
		{"recovery_operations", &c.RecoveryOperations},
		{"settings", &c.Settings},
	}
	for _, t := range tables {
		var n int
		if err := s.queryRow(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM %s`, t.name)).Scan(&n); err != nil {
			// connections may be missing on very old DBs; treat as zero.
			if strings.Contains(err.Error(), "no such table") || strings.Contains(err.Error(), "doesn't exist") {
				*t.dst = 0
				continue
			}
			return c, fmt.Errorf("count %s: %w", t.name, err)
		}
		*t.dst = n
	}
	return c, nil
}

// SchemaVersions lists applied _schema_version rows ordered by version.
func (s *Store) SchemaVersions(ctx context.Context) ([]storage.SchemaVersionRow, error) {
	rows, err := s.query(ctx, `SELECT version, description, applied_at FROM _schema_version ORDER BY version`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []storage.SchemaVersionRow
	for rows.Next() {
		var r storage.SchemaVersionRow
		var applied sql.NullTime
		var desc sql.NullString
		if err := rows.Scan(&r.Version, &desc, &applied); err != nil {
			return nil, err
		}
		r.Description = desc.String
		if applied.Valid {
			r.AppliedAt = applied.Time
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

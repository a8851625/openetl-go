package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/a8851625/openetl-go/internal/etl/storage"
	"github.com/a8851625/openetl-go/internal/etl/storage/sqlstore"
)

const schemaVersionCode = "v1"

type Store struct {
	db   *sql.DB
	pool *pgxpool.Pool
	*sqlstore.Store
}

func New(ctx context.Context, dsn string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse postgres config: %w", err)
	}
	cfg.MaxConns = 20
	cfg.MinConns = 2
	cfg.MaxConnLifetime = 5 * time.Minute

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("open postgres sql db: %w", err)
	}
	db.SetMaxOpenConns(20)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(5 * time.Minute)
	s := &Store{db: db, pool: pool}
	if err := sqlstore.WithMigrationLock(ctx, db, sqlstore.PostgresDialect{}, func() error {
		return s.migrate(ctx)
	}); err != nil {
		db.Close()
		pool.Close()
		return nil, err
	}
	s.Store = sqlstore.New(db, sqlstore.PostgresDialect{})
	return s, nil
}

func (s *Store) Close() error {
	if s.db != nil {
		_ = s.db.Close()
	}
	s.pool.Close()
	return nil
}

func (s *Store) Ping() error { return s.db.Ping() }

// Pool exposes the underlying connection pool for tests / maintenance.
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

func (s *Store) migrate(ctx context.Context) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS schema_version (
			code       TEXT PRIMARY KEY,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE TABLE IF NOT EXISTS pipelines (
			id          TEXT PRIMARY KEY,
			name        TEXT NOT NULL,
			spec_yaml   TEXT NOT NULL,
			status      TEXT NOT NULL DEFAULT 'stopped',
			desired_state TEXT NOT NULL DEFAULT 'running',
			observed_state TEXT NOT NULL DEFAULT 'stopped',
			generation  BIGINT NOT NULL DEFAULT 0,
			restore_error TEXT NOT NULL DEFAULT '',
			created_at  TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
			updated_at  TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE INDEX IF NOT EXISTS idx_pipelines_name ON pipelines (name)`,
		`CREATE TABLE IF NOT EXISTS pipeline_versions (
			id          BIGSERIAL PRIMARY KEY,
			pipeline    TEXT NOT NULL,
			version     INT NOT NULL,
			spec_yaml   TEXT NOT NULL,
			created_at  TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
			UNIQUE (pipeline, version)
		)`,
		`CREATE TABLE IF NOT EXISTS checkpoints (
			job_name    TEXT PRIMARY KEY,
			source      TEXT,
			position    JSONB,
			generation  BIGINT NOT NULL DEFAULT 0,
			timestamp   TIMESTAMPTZ,
			updated_at  TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE TABLE IF NOT EXISTS dead_letters (
			id           BIGSERIAL PRIMARY KEY,
			job_name     TEXT NOT NULL,
			record_json  TEXT NOT NULL,
			error        TEXT,
			error_class  TEXT,
			identity_context_json TEXT,
			attempt      INT DEFAULT 0,
			created_at   TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE INDEX IF NOT EXISTS idx_dlq_job   ON dead_letters (job_name, created_at)`,
		`CREATE INDEX IF NOT EXISTS idx_dlq_class ON dead_letters (error_class)`,
		`CREATE TABLE IF NOT EXISTS audit_logs (
			id          BIGSERIAL PRIMARY KEY,
			action      TEXT NOT NULL,
			method      TEXT,
			path        TEXT,
			target      TEXT,
			remote      TEXT,
			created_at  TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE INDEX IF NOT EXISTS idx_audit_created ON audit_logs (created_at)`,
		`CREATE TABLE IF NOT EXISTS run_history (
			id              BIGSERIAL PRIMARY KEY,
			job_name        TEXT NOT NULL,
			status          TEXT NOT NULL,
			started_at      TIMESTAMPTZ,
			finished_at     TIMESTAMPTZ,
			records_read    BIGINT DEFAULT 0,
			records_written BIGINT DEFAULT 0,
			records_failed  BIGINT DEFAULT 0,
			records_dlq     BIGINT DEFAULT 0
		)`,
		`CREATE INDEX IF NOT EXISTS idx_run_job ON run_history (job_name, started_at)`,
		`CREATE TABLE IF NOT EXISTS workers (
			id              TEXT PRIMARY KEY,
			host            TEXT NOT NULL,
			port            INT NOT NULL,
			slots           INT NOT NULL DEFAULT 4,
			status          TEXT NOT NULL DEFAULT 'online',
			labels          JSONB,
			last_heartbeat  TIMESTAMPTZ,
			registered_at   TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE TABLE IF NOT EXISTS task_assignments (
			id          BIGSERIAL PRIMARY KEY,
			task_id     TEXT NOT NULL,
			pipeline    TEXT NOT NULL,
			worker_id   TEXT,
			status      TEXT NOT NULL DEFAULT 'pending',
			assigned_at TIMESTAMPTZ,
			started_at  TIMESTAMPTZ,
			finished_at TIMESTAMPTZ,
			required_labels JSONB DEFAULT '{}'::jsonb
		)`,
		`CREATE INDEX IF NOT EXISTS idx_task_pipeline ON task_assignments (pipeline, status)`,
		`CREATE TABLE IF NOT EXISTS plugins (
			name                  TEXT PRIMARY KEY,
			kind                  TEXT NOT NULL,
			wasm_path             TEXT NOT NULL,
			version               TEXT NOT NULL DEFAULT '1.0.0',
			abi                   TEXT NOT NULL DEFAULT '',
			min_runtime_version   TEXT NOT NULL DEFAULT '',
			manifest_json         TEXT NOT NULL DEFAULT '',
			manifest_validated    BOOLEAN DEFAULT FALSE,
			enabled               BOOLEAN DEFAULT TRUE,
			installed_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE TABLE IF NOT EXISTS connections (
			name           TEXT PRIMARY KEY,
			kind           TEXT NOT NULL,
			type           TEXT NOT NULL,
			config_json    JSONB NOT NULL,
			last_status    TEXT,
			last_error     TEXT,
			last_tested_at TIMESTAMPTZ,
			created_at     TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
			updated_at     TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE TABLE IF NOT EXISTS settings (
			key        TEXT PRIMARY KEY,
			value      TEXT NOT NULL,
			updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE TABLE IF NOT EXISTS plugin_state (
			pipeline   TEXT NOT NULL,
			plugin     TEXT NOT NULL,
			key        TEXT NOT NULL,
			value      BYTEA,
			updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (pipeline, plugin, key)
		)`,
	}
	for _, stmt := range stmts {
		if _, err := s.pool.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("migration failed [%s]: %w", firstLine(stmt), err)
		}
	}
	if _, err := s.pool.Exec(ctx,
		`INSERT INTO schema_version (code) VALUES ($1) ON CONFLICT (code) DO NOTHING`,
		schemaVersionCode,
	); err != nil {
		return fmt.Errorf("record schema version: %w", err)
	}

	// Versioned incremental migrations (additive ALTERs)
	if err := s.runVersionedMigrations(ctx); err != nil {
		return err
	}
	return sqlstore.New(s.db, sqlstore.PostgresDialect{}).EnsureReferenceGuard(ctx)
}

// runVersionedMigrations applies incremental schema changes tracked by
// the _schema_version table.
func (s *Store) runVersionedMigrations(ctx context.Context) error {
	if _, err := s.pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS _schema_version (
		version     INTEGER PRIMARY KEY,
		description TEXT,
		applied_at  TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
	)`); err != nil {
		return fmt.Errorf("create _schema_version: %w", err)
	}

	type migration struct {
		version     int
		description string
		sql         string
	}

	migrations := []migration{
		{1, "add duration_ms to run_history", "ALTER TABLE run_history ADD COLUMN IF NOT EXISTS duration_ms BIGINT DEFAULT 0"},
		// A11-redo: shard metadata on task_assignments so a worker knows which
		// shard to execute.
		{2, "add shard_index to task_assignments", "ALTER TABLE task_assignments ADD COLUMN IF NOT EXISTS shard_index INTEGER DEFAULT 0"},
		{3, "add shard_total to task_assignments", "ALTER TABLE task_assignments ADD COLUMN IF NOT EXISTS shard_total INTEGER DEFAULT 0"},
		{4, "add record_hash to dead_letters", "ALTER TABLE dead_letters ADD COLUMN IF NOT EXISTS record_hash TEXT"},
		{5, "add pipeline_version to dead_letters", "ALTER TABLE dead_letters ADD COLUMN IF NOT EXISTS pipeline_version INTEGER DEFAULT 0"},
		{6, "add dag_node to dead_letters", "ALTER TABLE dead_letters ADD COLUMN IF NOT EXISTS dag_node TEXT"},
		{7, "add uuid id to pipelines", "ALTER TABLE pipelines ADD COLUMN IF NOT EXISTS id TEXT"},
		{8, "add required_labels to task_assignments", "ALTER TABLE task_assignments ADD COLUMN IF NOT EXISTS required_labels JSONB DEFAULT '{}'::jsonb"},
		{9, "add abi to plugins", "ALTER TABLE plugins ADD COLUMN IF NOT EXISTS abi TEXT NOT NULL DEFAULT ''"},
		{10, "add min_runtime_version to plugins", "ALTER TABLE plugins ADD COLUMN IF NOT EXISTS min_runtime_version TEXT NOT NULL DEFAULT ''"},
		{11, "add manifest_json to plugins", "ALTER TABLE plugins ADD COLUMN IF NOT EXISTS manifest_json TEXT NOT NULL DEFAULT ''"},
		{12, "add manifest_validated to plugins", "ALTER TABLE plugins ADD COLUMN IF NOT EXISTS manifest_validated BOOLEAN DEFAULT FALSE"},
		// PR-D1.2: task ownership fencing (lease / generation / attempt history).
		{13, "add generation to task_assignments", "ALTER TABLE task_assignments ADD COLUMN IF NOT EXISTS generation BIGINT DEFAULT 0"},
		{14, "add attempt to task_assignments", "ALTER TABLE task_assignments ADD COLUMN IF NOT EXISTS attempt INTEGER DEFAULT 0"},
		{15, "add lease_expires_at to task_assignments", "ALTER TABLE task_assignments ADD COLUMN IF NOT EXISTS lease_expires_at TIMESTAMPTZ"},
		{16, "add last_error to task_assignments", "ALTER TABLE task_assignments ADD COLUMN IF NOT EXISTS last_error TEXT DEFAULT ''"},
		{17, "add restore_error to pipelines", "ALTER TABLE pipelines ADD COLUMN IF NOT EXISTS restore_error TEXT NOT NULL DEFAULT ''"},
		{18, "add desired_state to pipelines", "ALTER TABLE pipelines ADD COLUMN IF NOT EXISTS desired_state TEXT NOT NULL DEFAULT ''"},
		{19, "add observed_state to pipelines", "ALTER TABLE pipelines ADD COLUMN IF NOT EXISTS observed_state TEXT NOT NULL DEFAULT ''"},
		{20, "add generation to pipelines", "ALTER TABLE pipelines ADD COLUMN IF NOT EXISTS generation BIGINT NOT NULL DEFAULT 0"},
		{21, "add generation to checkpoints", "ALTER TABLE checkpoints ADD COLUMN IF NOT EXISTS generation BIGINT NOT NULL DEFAULT 0"},
		{22, "add identity context to dead_letters", "ALTER TABLE dead_letters ADD COLUMN IF NOT EXISTS identity_context_json TEXT"},
		// PR-DLQ-2: recorded here, executed by
		// EnsureDeadLetterHashUniqueness (backfill + dedup + unique index).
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
 opened_at TIMESTAMPTZ NOT NULL, closed_at TIMESTAMPTZ NULL,
 attempt_count BIGINT NOT NULL DEFAULT 0, record_count BIGINT NOT NULL DEFAULT 0,
 replayed_rows BIGINT NOT NULL DEFAULT 0, abandoned_rows BIGINT NOT NULL DEFAULT 0,
 tracking_incomplete INTEGER NOT NULL DEFAULT 0
)`},
		{31, "retain recovery outcomes", `CREATE TABLE IF NOT EXISTS recovery_operations (
 id VARCHAR(36) PRIMARY KEY, event_id VARCHAR(36) NOT NULL DEFAULT '',
 pipeline_id VARCHAR(128) NOT NULL, dlq_row_id BIGINT NOT NULL,
 record_hash VARCHAR(64) NOT NULL, kind VARCHAR(32) NOT NULL, state VARCHAR(32) NOT NULL,
 error TEXT NOT NULL, started_at TIMESTAMPTZ NOT NULL,
 finished_at TIMESTAMPTZ NULL, acknowledged_at TIMESTAMPTZ NULL
)`},
		{32, "index recovery identities", "SELECT 1"},
		{33, "persist run last_error", "ALTER TABLE run_history ADD COLUMN IF NOT EXISTS last_error TEXT NOT NULL DEFAULT ''"},
		{34, "persist run last_error_code", "ALTER TABLE run_history ADD COLUMN IF NOT EXISTS last_error_code TEXT NOT NULL DEFAULT ''"},
		{35, "persist run last_error_remediation", "ALTER TABLE run_history ADD COLUMN IF NOT EXISTS last_error_remediation TEXT NOT NULL DEFAULT ''"},
		{36, "persist diagnostic events", sqlstore.DiagnosticTableDDL("BIGSERIAL PRIMARY KEY")},
		{37, "index diagnostic events", "SELECT 1"},
		{38, "persist submission receipts", sqlstore.SubmissionTableDDL()},
		{39, "allow encrypted submission digests", "ALTER TABLE submission_receipts ALTER COLUMN spec_hash TYPE TEXT"},
		{40, "persist latest verification summary", sqlstore.VerificationTableDDL()},
		{41, "persist private version cutover checkpoints", "ALTER TABLE pipeline_versions ADD COLUMN IF NOT EXISTS cutover_checkpoint TEXT"},
	}

	for _, m := range migrations {
		var exists int
		if err := s.pool.QueryRow(ctx, "SELECT COUNT(*) FROM _schema_version WHERE version = $1", m.version).Scan(&exists); err != nil {
			return fmt.Errorf("read schema version %d: %w", m.version, err)
		}
		if exists > 0 {
			continue
		}
		if _, err := s.pool.Exec(ctx, m.sql); err != nil {
			return fmt.Errorf("versioned migration %d failed: %w", m.version, err)
		}
		if m.version == 7 {
			if err := s.backfillPipelineIDs(ctx); err != nil {
				return err
			}
			if err := s.migratePipelinePrimaryKey(ctx); err != nil {
				return err
			}
			_, _ = s.pool.Exec(ctx, `CREATE UNIQUE INDEX IF NOT EXISTS idx_pipelines_id ON pipelines(id)`)
			_, _ = s.pool.Exec(ctx, `CREATE INDEX IF NOT EXISTS idx_pipelines_name ON pipelines(name)`)
		}
		if m.version == 37 {
			if err := sqlstore.New(s.db, sqlstore.PostgresDialect{}).EnsureDiagnosticIndexes(ctx); err != nil {
				return err
			}
		}
		if m.version == 32 {
			if err := sqlstore.New(s.db, sqlstore.PostgresDialect{}).EnsureRecoveryIndexes(ctx); err != nil {
				return err
			}
		}
		if m.version == 24 {
			if err := sqlstore.New(s.db, sqlstore.PostgresDialect{}).EnsureDeadLetterHashUniqueness(ctx); err != nil {
				return err
			}
		}
		if _, err := s.pool.Exec(ctx, "INSERT INTO _schema_version (version, description) VALUES ($1, $2)", m.version, m.description); err != nil {
			return fmt.Errorf("record schema version %d: %w", m.version, err)
		}
	}
	if err := sqlstore.New(s.db, sqlstore.PostgresDialect{}).EnsureDeadLetterHashUniqueness(ctx); err != nil {
		return err
	}
	if err := s.backfillPipelineIDs(ctx); err != nil {
		return err
	}
	if err := s.migratePipelinePrimaryKey(ctx); err != nil {
		return err
	}
	_, _ = s.pool.Exec(ctx, `CREATE UNIQUE INDEX IF NOT EXISTS idx_pipelines_id ON pipelines(id)`)
	_, _ = s.pool.Exec(ctx, `CREATE INDEX IF NOT EXISTS idx_pipelines_name ON pipelines(name)`)
	if _, err := s.pool.Exec(ctx, `UPDATE pipelines
		SET desired_state = CASE LOWER(TRIM(status))
			WHEN 'stopped' THEN 'stopped'
			WHEN 'paused' THEN 'paused'
			ELSE 'running'
		END
		WHERE desired_state IS NULL OR desired_state = ''`); err != nil {
		return fmt.Errorf("backfill pipeline desired_state: %w", err)
	}
	if _, err := s.pool.Exec(ctx, `UPDATE pipelines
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

func (s *Store) backfillPipelineIDs(ctx context.Context) error {
	rows, err := s.pool.Query(ctx, `SELECT name FROM pipelines WHERE id IS NULL OR id = ''`)
	if err != nil {
		if strings.Contains(err.Error(), "column \"id\" does not exist") {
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
		if _, err := s.pool.Exec(ctx, `UPDATE pipelines SET id=$1 WHERE name=$2 AND (id IS NULL OR id='')`, row.ID, name); err != nil {
			return fmt.Errorf("backfill pipeline id for %s: %w", name, err)
		}
	}
	return nil
}

func (s *Store) migratePipelinePrimaryKey(ctx context.Context) error {
	var column string
	err := s.pool.QueryRow(ctx, `
		SELECT a.attname
		FROM pg_index i
		JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
		WHERE i.indrelid = 'pipelines'::regclass
		  AND i.indisprimary
		LIMIT 1`).Scan(&column)
	if errors.Is(err, errNoRows) || column == "id" {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect pipelines primary key: %w", err)
	}
	if _, err := s.pool.Exec(ctx, `ALTER TABLE pipelines ALTER COLUMN id SET NOT NULL`); err != nil {
		return fmt.Errorf("make pipeline id not null: %w", err)
	}
	if _, err := s.pool.Exec(ctx, `ALTER TABLE pipelines DROP CONSTRAINT IF EXISTS pipelines_pkey`); err != nil {
		return fmt.Errorf("drop pipelines primary key: %w", err)
	}
	if _, err := s.pool.Exec(ctx, `ALTER TABLE pipelines ADD PRIMARY KEY (id)`); err != nil {
		return fmt.Errorf("migrate pipelines primary key to id: %w", err)
	}
	_, _ = s.pool.Exec(ctx, `CREATE INDEX IF NOT EXISTS idx_pipelines_name ON pipelines(name)`)
	return nil
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i > 0 {
		return strings.TrimSpace(s[:i])
	}
	return strings.TrimSpace(s)
}

var errNoRows = pgx.ErrNoRows

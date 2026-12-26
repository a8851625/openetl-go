package source

import (
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gogf/gf/v2/frame/g"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/registry"
)

func init() {
	registry.RegisterSource("postgres_cdc", func(config map[string]any) (core.Source, error) {
		return NewPostgresCDCSource(config)
	})
}

type PostgresCDCSource struct {
	name            string
	host            string
	port            int
	user            string
	password        string
	database        string
	tables          []string
	slotName        string
	sslmode         string
	enableSnapshot  bool
	dropSlotOnClose bool
	// onTruncate controls TRUNCATE handling (PR-2.3):
	//   "error" (default) — abort the stream so production paths cannot silently
	//                       keep stale sink rows after a source TRUNCATE;
	//   "skip"            — log and continue (requires pipeline allow_unsafe).
	onTruncate string
}

func NewPostgresCDCSource(config map[string]any) (*PostgresCDCSource, error) {
	s := &PostgresCDCSource{
		name:     "postgres_cdc",
		slotName: "etl_slot",
		port:     5432,
		sslmode:  "prefer",
	}
	if v, ok := config["name"]; ok {
		if vs, ok := v.(string); ok {
			s.name = vs
		}
	}
	if v, ok := config["host"]; ok {
		if vs, ok := v.(string); ok {
			s.host = vs
		}
	}
	if v, ok := config["port"]; ok {
		switch p := v.(type) {
		case int:
			s.port = p
		case float64:
			s.port = int(p)
		}
	}
	if v, ok := config["user"]; ok {
		if vs, ok := v.(string); ok {
			s.user = vs
		}
	}
	if v, ok := config["password"]; ok {
		if vs, ok := v.(string); ok {
			s.password = vs
		}
	}
	if v, ok := config["database"]; ok {
		s.database = v.(string)
	}
	if v, ok := config["slot_name"]; ok {
		if vs, ok := v.(string); ok {
			s.slotName = vs
		}
	}
	if v, ok := config["sslmode"]; ok {
		if vs, ok := v.(string); ok {
			s.sslmode = vs
		}
	}
	s.tables = append(s.tables, readStringSlice(config, "tables")...)
	if v, ok := config["enable_snapshot"]; ok {
		if b, ok := v.(bool); ok {
			s.enableSnapshot = b
		}
	}
	if v, ok := config["drop_slot_on_close"]; ok {
		if b, ok := v.(bool); ok {
			s.dropSlotOnClose = b
		}
	}
	s.onTruncate = "error"
	if v, ok := config["on_truncate"]; ok {
		if vs, ok := v.(string); ok && strings.TrimSpace(vs) != "" {
			s.onTruncate = strings.ToLower(strings.TrimSpace(vs))
		}
	}
	switch s.onTruncate {
	case "error", "skip":
	default:
		return nil, fmt.Errorf("postgres_cdc on_truncate must be error or skip, got %q", s.onTruncate)
	}
	if s.host == "" || s.user == "" || s.database == "" {
		return nil, fmt.Errorf("postgres_cdc requires host, user, database")
	}
	return s, nil
}

func (s *PostgresCDCSource) Name() string { return s.name }

func (s *PostgresCDCSource) Open(ctx context.Context, cp *core.Checkpoint) (core.RecordReader, error) {
	if err := s.ValidateCheckpoint(ctx, cp); err != nil {
		return nil, err
	}
	replConnStr := s.connString(true)

	replConn, err := pgconn.Connect(ctx, replConnStr)
	if err != nil {
		return nil, fmt.Errorf("connect postgres (host %s:%d, db %s): %w", s.host, s.port, s.database, err) // P5-15: WHERE context
	}

	reader := &pgCDCReader{
		source:             s,
		replConn:           replConn,
		records:            make(chan core.Record, 1024),
		errors:             make(chan error, 64),
		catalog:            newPGCatalog(),
		done:               make(chan struct{}),
		phase:              "cdc",
		ctx:                ctx,
		restoredCheckpoint: cp != nil,
	}

	if cp != nil && len(cp.Position) > 0 && string(cp.Position) != "null" {
		var pos pgPosition
		if json.Unmarshal(cp.Position, &pos) == nil && pos.LSN != "" {
			reader.lsn = pos.LSN
			reader.committedLsn = pos.LSN
		}
		if pos.Phase != "" {
			reader.phase = pos.Phase
		}
	} else if s.enableSnapshot {
		// Fresh start with snapshot enabled: begin in snapshot phase.
		reader.phase = "snapshot"
	}

	// Open snapshot DB if configured.
	if s.enableSnapshot && reader.phase != "cdc" {
		snapConnStr := s.connString(false)
		snapDB, err := sql.Open("pgx", snapConnStr)
		if err != nil {
			replConn.Close(context.Background())
			return nil, fmt.Errorf("open snapshot db (host %s:%d, db %s): %w", s.host, s.port, s.database, err) // P5-15: WHERE context
		}
		if err := snapDB.PingContext(ctx); err != nil {
			snapDB.Close()
			replConn.Close(context.Background())
			return nil, fmt.Errorf("ping snapshot db (host %s:%d, db %s): %w", s.host, s.port, s.database, err) // P5-15: WHERE context
		}
		reader.snapshotDB = snapDB
	}

	go reader.run(ctx)
	return reader, nil
}

func (s *PostgresCDCSource) connString(replication bool) string {
	connStr := fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=%s",
		s.user, s.password, s.host, s.port, s.database, s.sslmode)
	if replication {
		connStr += "&replication=database"
	}
	return connStr
}

type pgCDCReader struct {
	source             *PostgresCDCSource
	replConn           *pgconn.PgConn
	records            chan core.Record
	errors             chan error
	mu                 sync.Mutex
	lsn                string
	committedLsn       string
	catalog            *pgCatalog
	done               chan struct{}
	doneOnce           sync.Once
	phase              string
	snapshotDB         *sql.DB
	ctx                context.Context
	isClosed           bool
	restoredCheckpoint bool
	// statusMu serializes protocol writes from the receive-loop keepalive path
	// and the post-checkpoint external acknowledgement path. pgconn does not
	// permit concurrent writes on a replication connection.
	statusMu                sync.Mutex
	sendStandbyStatusUpdate func(context.Context, pglogrepl.StandbyStatusUpdate) error
}

// pgCatalog holds relation metadata learned from RELATION messages plus
// per-table primary-key columns loaded from pg_index (pgoutput RELATION
// messages carry column types but not PK membership — GAP-1).
type pgCatalog struct {
	mu       sync.RWMutex
	rel2name map[uint32]string
	rel2cols map[uint32][]pgColumnInfo
	// tablePKs caches PK column names per qualified table name.
	tablePKs map[string][]string
}

// pgTypeName maps common built-in type OIDs to textual type names. These use
// MySQL-flavoured names where they coincide (int/bigint/varchar/datetime)
// because typing.MapSourceType consumes that dialect; PG-native types keep
// their PG names.
func pgTypeName(oid uint32) string {
	switch oid {
	case 16:
		return "boolean"
	case 17:
		return "bytea"
	case 18:
		return "char"
	case 19:
		return "name"
	case 20:
		return "bigint"
	case 21:
		return "smallint"
	case 23:
		return "int"
	case 24:
		return "regproc"
	case 25:
		return "text"
	case 26:
		return "oid"
	case 700:
		return "float4"
	case 701:
		return "float8"
	case 1042:
		return "varchar"
	case 1043:
		return "varchar"
	case 1082:
		return "date"
	case 1083:
		return "time"
	case 1114:
		return "timestamp"
	case 1184:
		return "timestamptz"
	case 1186:
		return "interval"
	case 1700:
		return "numeric"
	case 2950:
		return "uuid"
	case 3802:
		return "jsonb"
	case 114:
		return "json"
	case 1560:
		return "bit"
	case 1562:
		return "varbit"
	case 2278:
		return "void"
	default:
		return fmt.Sprintf("oid_%d", oid)
	}
}

type pgColumnInfo struct {
	Name    string
	TypeOID uint32
	// Key marks a column that is part of the replica identity, as published in
	// the pgoutput Relation message flags. An UPDATE old tuple with 'K' carries
	// exactly these columns, so they are needed to name its values correctly.
	Key bool
}

func newPGCatalog() *pgCatalog {
	return &pgCatalog{
		rel2name: map[uint32]string{},
		rel2cols: map[uint32][]pgColumnInfo{},
		tablePKs: map[string][]string{},
	}
}

func (c *pgCatalog) setRelation(relID uint32, tableName string, cols []pgColumnInfo) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.rel2name[relID] = tableName
	c.rel2cols[relID] = cols
}

// setTablePKs caches the PK column list for a table.
func (c *pgCatalog) setTablePKs(table string, pks []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.tablePKs[table] = pks
}

// primaryKeys returns the cached PK columns for a table (nil if unknown).
func (c *pgCatalog) primaryKeys(table string) []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.tablePKs[table]
}

// columnTypes returns column->type-name mapping for a relation (GAP-1:
// Metadata.ColumnTypes contract matching mysql_batch/mysql_cdc).
// keyColumns returns the replica-identity columns of a relation, in the order
// pgoutput publishes them in a 'K' (key-only) old tuple.
func (c *pgCatalog) keyColumns(relID uint32) []pgColumnInfo {
	c.mu.RLock()
	defer c.mu.RUnlock()
	cols := c.rel2cols[relID]
	out := make([]pgColumnInfo, 0, len(cols))
	for _, col := range cols {
		if col.Key {
			out = append(out, col)
		}
	}
	return out
}

func (c *pgCatalog) columnTypes(relID uint32) map[string]string {
	c.mu.RLock()
	cols := c.rel2cols[relID]
	c.mu.RUnlock()
	if len(cols) == 0 {
		return nil
	}
	m := make(map[string]string, len(cols))
	for _, col := range cols {
		m[col.Name] = pgTypeName(col.TypeOID)
	}
	return m
}

func (c *pgCatalog) tableName(relID uint32) string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if n, ok := c.rel2name[relID]; ok {
		return n
	}
	return fmt.Sprintf("rel_%d", relID)
}

func (c *pgCatalog) columns(relID uint32) []pgColumnInfo {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if cols, ok := c.rel2cols[relID]; ok {
		return cols
	}
	return nil
}

func (r *pgCDCReader) run(ctx context.Context) {
	defer close(r.records)
	defer close(r.errors)
	defer r.closeReplicationConnection(ctx)
	defer r.closeDone()
	if r.snapshotDB != nil {
		defer r.snapshotDB.Close()
	}

	// Phase 1: Snapshot (if enabled and not yet done).
	if r.phase != "cdc" && r.source.enableSnapshot {
		if err := r.runSnapshot(ctx); err != nil {
			select {
			case r.errors <- fmt.Errorf("snapshot: %w", err):
			case <-ctx.Done():
			}
			return
		}
		r.phase = "cdc"
	}

	// Phase 2: CDC.
	connStr := r.source.connString(false)
	replConnStr := r.source.connString(true)

	setupConn, err := pgconn.Connect(ctx, connStr)
	if err != nil {
		select {
		case r.errors <- fmt.Errorf("setup connect: %w", err):
		case <-ctx.Done():
		}
		return
	}
	defer setupConn.Close(ctx)

	if err := r.setupPublication(ctx, setupConn); err != nil {
		r.errors <- fmt.Errorf("setup publication: %w", err)
		return
	}
	if err := r.setupSlot(ctx, setupConn); err != nil {
		r.errors <- fmt.Errorf("setup slot: %w", err)
		return
	}
	// GAP-1: preload PK columns per configured table so CDC records can carry
	// a Metadata.Key JSON object. Best-effort: PK lookup failure degrades to
	// empty keys (pre-existing behavior) rather than failing the stream.
	r.loadTablePKs(ctx, setupConn)

	// Resume from the last externally acknowledged/durable LSN. `r.lsn` is a
	// read-ahead cursor and may point past records that have not reached the
	// sink yet, so it must never be used as a crash/reconnect boundary.
	startLSN := r.resumeLSN()

	startLSNValue, err := pglogrepl.ParseLSN(startLSN)
	if err != nil {
		r.errors <- fmt.Errorf("parse start lsn %s: %w", startLSN, err)
		return
	}
	if err := pglogrepl.StartReplication(ctx, r.replConn, r.source.slotName, startLSNValue, pglogrepl.StartReplicationOptions{
		Mode: pglogrepl.LogicalReplication,
		PluginArgs: []string{
			"proto_version '1'",
			"publication_names 'etl_pub'",
		},
	}); err != nil {
		r.errors <- fmt.Errorf("start replication: %w", postgresRetentionError(err))
		return
	}

	// Receive loop with reconnection on transient errors.
	backoff := time.Second
	const maxBackoff = 30 * time.Second
	for {
		msg, err := r.replConn.ReceiveMessage(ctx)
		if err != nil {
			if ctx.Err() != nil || r.isClosedNow() {
				return
			}
			var actionable *core.CheckpointValidationError
			if terminal := postgresRetentionError(err); errors.As(terminal, &actionable) {
				select {
				case r.errors <- terminal:
				case <-ctx.Done():
				case <-r.done:
				}
				return
			}
			select {
			case r.errors <- fmt.Errorf("receive: %w", err):
			default:
			}
			// Reconnect: create a new replication connection and resume from the
			// last durable/external LSN, never from the read-ahead cursor.
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return
			case <-r.done:
				return
			}
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}

			_ = r.closeReplicationConnection(ctx)
			replConn2, connErr := pgconn.Connect(ctx, replConnStr)
			if connErr != nil {
				select {
				case r.errors <- fmt.Errorf("reconnect: %w", connErr):
				default:
				}
				continue
			}
			r.mu.Lock()
			r.replConn = replConn2
			r.mu.Unlock()

			resumeLSN := r.resumeLSN()
			resumeLSNValue, parseErr := pglogrepl.ParseLSN(resumeLSN)
			if parseErr != nil {
				select {
				case r.errors <- fmt.Errorf("parse resume lsn %s: %w", resumeLSN, parseErr):
				default:
				}
				continue
			}
			if startErr := pglogrepl.StartReplication(ctx, r.replConn, r.source.slotName, resumeLSNValue, pglogrepl.StartReplicationOptions{
				Mode: pglogrepl.LogicalReplication,
				PluginArgs: []string{
					"proto_version '1'",
					"publication_names 'etl_pub'",
				},
			}); startErr != nil {
				var actionable *core.CheckpointValidationError
				if terminal := postgresRetentionError(startErr); errors.As(terminal, &actionable) {
					select {
					case r.errors <- terminal:
					case <-ctx.Done():
					case <-r.done:
					}
					return
				}
				select {
				case r.errors <- fmt.Errorf("resume replication: %w", startErr):
				default:
				}
				continue
			}
			backoff = time.Second
			continue
		}
		backoff = time.Second
		switch m := msg.(type) {
		case *pgproto3.CopyData:
			if len(m.Data) == 0 {
				continue
			}
			switch m.Data[0] {
			case pglogrepl.XLogDataByteID:
				xld, err := pglogrepl.ParseXLogData(m.Data[1:])
				if err != nil {
					select {
					case r.errors <- fmt.Errorf("parse xlog data: %w", err):
					default:
					}
					continue
				}
				r.handleWALData(ctx, xld.WALData, xld.WALStart.String())
			case pglogrepl.PrimaryKeepaliveMessageByteID:
				r.sendStandbyStatus(m.Data[1:])
			}
		case *pgproto3.CopyDone:
			return
		case *pgproto3.ErrorResponse:
			r.errors <- postgresRetentionError(&pgconn.PgError{Code: m.Code, Message: m.Message})
			return
		}
	}
}

func (r *pgCDCReader) isClosedNow() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.isClosed
}

func (r *pgCDCReader) resumeLSN() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.committedLsn != "" {
		return r.committedLsn
	}
	return "0/0"
}

func (r *pgCDCReader) closeDone() {
	r.doneOnce.Do(func() {
		close(r.done)
	})
}

// loadTablePKs queries pg_index for the primary-key columns of each
// configured table (or every published table when tables is empty) and
// caches them for record key derivation. Best-effort: failures log and leave
// the cache empty.
func (r *pgCDCReader) loadTablePKs(ctx context.Context, conn *pgconn.PgConn) {
	// NOTE: this query previously selected `rc.relname` (an alias that does not
	// exist in the FROM clause) and ignored the resulting error, so primary-key
	// discovery silently produced no columns. postgres_cdc records then carried
	// an empty Metadata.PrimaryKeyColumns/Key, which a metadata-PK sink rejects
	// as an incomplete identity. Table names are returned as
	// `schema.table` to match configuration input.
	query, args := r.tablePKQuery()
	paramBytes := make([][]byte, 0, len(args))
	for _, a := range args {
		paramBytes = append(paramBytes, []byte(fmt.Sprintf("%v", a)))
	}
	result := conn.ExecParams(ctx, query, paramBytes, nil, nil, nil)
	pending := map[string][]string{}
	for result.NextRow() {
		values := result.Values()
		if len(values) < 2 {
			continue
		}
		qualified := string(values[0])
		colName := string(values[1])
		parts := strings.SplitN(qualified, ".", 2)
		table := qualified
		if len(parts) == 2 {
			table = parts[1]
		}
		pending[table] = append(pending[table], colName)
	}
	if _, err := result.Close(); err != nil {
		// Best-effort by contract (CDC must still stream), but never silent:
		// an empty PK list degrades metadata identity for metadata-PK sinks.
		g.Log().Warningf(ctx, "postgres_cdc: load primary keys: %v", err)
	}
	for tbl, pks := range pending {
		r.catalog.setTablePKs(tbl, pks)
	}
}

// tablePKQuery builds the primary-key discovery statement plus its arguments.
func (r *pgCDCReader) tablePKQuery() (string, []any) {
	query := `SELECT n.nspname || '.' || c.relname AS qualified_name, a.attname AS column_name
	FROM pg_index x
	JOIN pg_class c ON c.oid = x.indrelid
	JOIN pg_namespace n ON n.oid = c.relnamespace
	JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY(x.indkey)
	WHERE x.indisprimary`
	var args []any
	if len(r.source.tables) > 0 {
		placeholders := make([]string, 0, len(r.source.tables))
		for _, t := range r.source.tables {
			// Allow unqualified input; default schema public.
			parts := strings.SplitN(t, ".", 2)
			schema, table := "public", parts[0]
			if len(parts) == 2 {
				schema, table = parts[0], parts[1]
			}
			placeholders = append(placeholders, fmt.Sprintf("($%d::text, $%d::text)", len(args)+1, len(args)+2))
			args = append(args, schema, table)
		}
		query += " AND (n.nspname, c.relname) IN (" + strings.Join(placeholders, ", ") + ")"
	}
	query += " ORDER BY 1, array_position(x.indkey::int2[], a.attnum::int2)"
	return query, args
}

// tablePKQueryForTest exposes the primary-key discovery query so tests can pin
// its shape without a live PostgreSQL connection.
func (r *pgCDCReader) tablePKQueryForTest() (string, []any) {
	return r.tablePKQuery()
}

func (r *pgCDCReader) setupPublication(ctx context.Context, conn *pgconn.PgConn) error {
	exists := false
	result := conn.ExecParams(ctx,
		"SELECT 1 FROM pg_publication WHERE pubname='etl_pub'",
		nil, nil, nil, nil)
	for result.NextRow() {
		exists = true
	}
	result.Close()

	if exists {
		return nil
	}

	tableList := ""
	for i, t := range r.source.tables {
		if i > 0 {
			tableList += ", "
		}
		tableList += quotePGQualifiedTable(t)
	}
	if len(r.source.tables) > 0 {
		return conn.Exec(ctx, fmt.Sprintf("CREATE PUBLICATION etl_pub FOR TABLE %s", tableList)).Close()
	}
	return conn.Exec(ctx, "CREATE PUBLICATION etl_pub FOR ALL TABLES").Close()
}

func quotePGQualifiedTable(table string) string {
	parts := strings.Split(table, ".")
	if len(parts) == 1 {
		return quotePGIdent("public") + "." + quotePGIdent(parts[0])
	}
	quoted := make([]string, 0, len(parts))
	for _, part := range parts {
		quoted = append(quoted, quotePGIdent(part))
	}
	return strings.Join(quoted, ".")
}

func quotePGIdent(ident string) string {
	return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"`
}

func (r *pgCDCReader) setupSlot(ctx context.Context, conn *pgconn.PgConn) error {
	exists := false
	var restart, confirmed string
	result := conn.ExecParams(ctx,
		"SELECT restart_lsn::text, confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name=$1",
		[][]byte{[]byte(r.source.slotName)}, nil, nil, nil)
	for result.NextRow() {
		exists = true
		values := result.Values()
		restart, confirmed = string(values[0]), string(values[1])
	}
	if _, err := result.Close(); err != nil {
		return fmt.Errorf("inspect replication slot: %w", err)
	}
	if r.restoredCheckpoint && r.committedLsn != "" {
		if err := validatePGSlotRetention(r.committedLsn, exists, restart, confirmed); err != nil {
			return err
		}
	}
	if exists {
		return nil
	}
	return conn.Exec(ctx, fmt.Sprintf(
		"SELECT pg_create_logical_replication_slot('%s', 'pgoutput')",
		r.source.slotName,
	)).Close()
}

func validatePGSlotRetention(checkpoint string, exists bool, restart, confirmed string) error {
	if !exists || restart == "" {
		return retentionGap("postgres_cdc", "checkpointed replication slot is missing or its retained WAL position is unavailable")
	}
	cp, err := pglogrepl.ParseLSN(checkpoint)
	if err != nil {
		return invalidSourceCheckpoint("postgres_cdc", "invalid retained checkpoint LSN")
	}
	for _, boundary := range []string{restart, confirmed} {
		if boundary == "" {
			continue
		}
		lsn, err := pglogrepl.ParseLSN(boundary)
		if err != nil {
			return fmt.Errorf("invalid slot LSN: %w", err)
		}
		if cp < lsn {
			return retentionGap("postgres_cdc", fmt.Sprintf("checkpoint LSN %s precedes slot restart/confirmed position %s; unacknowledged history cannot be replayed", checkpoint, boundary))
		}
	}
	return nil
}

// Classify only explicit server evidence of lost replication history. A
// disconnect remains retryable; it is not evidence that WAL has expired.
func postgresRetentionError(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		msg := strings.ToLower(pgErr.Message)
		if (pgErr.Code == "58P01" && strings.Contains(msg, "wal segment")) ||
			(pgErr.Code == "55000" && strings.Contains(msg, "replication slot")) ||
			(pgErr.Code == "42704" && strings.Contains(msg, "replication slot")) {
			return retentionGap("postgres_cdc", "PostgreSQL cannot replay the checkpointed WAL/replication slot: "+pgErr.Message)
		}
	}
	return err
}

func (r *pgCDCReader) handleWALData(ctx context.Context, data []byte, frameLSNStr string) {
	// data is the pgoutput WALData payload: a stream of B/I/U/D/R/C/... messages.
	r.mu.Lock()
	r.lsn = frameLSNStr
	r.mu.Unlock()

	for len(data) >= 1 {
		switch data[0] {
		case 'B':
			data = r.skipTxBlock(data[1:])
		case 'C':
			// Commit: record the latest received LSN. The durable/acked LSN is
			// advanced only from CheckpointForRecord after downstream write and
			// checkpoint succeed.
			data = r.handleCommitMsg(data[1:], frameLSNStr)
		case 'R':
			data = r.parseRelationMsg(data[1:])
		case 'O':
			data = r.skipOriginMsg(data[1:])
		case 'Y':
			data = r.skipTypeMsg(data[1:])
		case 'M':
			data = r.skipLogicalMessageMsg(data[1:])
		case 'I':
			data = r.parseInsertMsg(data[1:], frameLSNStr)
		case 'U':
			data = r.parseUpdateMsg(data[1:], frameLSNStr)
		case 'D':
			data = r.parseDeleteMsg(data[1:], frameLSNStr)
		case 'T':
			// TRUNCATE — not mapped to target DELETE. Default policy is error so
			// production paths cannot keep stale sink rows without an operator choice.
			data = r.handleTruncateMsg(data[1:])
		default:
			// Unknown pgoutput message type. pgoutput messages do not have a
			// uniform message-level length prefix, so blindly skipping one byte
			// would corrupt the rest of the frame. Known non-row messages (O/Y/M)
			// are parsed above and skipped by their wire format (P5-7).
			g.Log().Errorf(r.ctx, "postgres_cdc: unknown pgoutput message type '%c' (0x%x) — aborting frame parse. Add a typed skipper before enabling this PostgreSQL message class.", data[0], data[0])
			return
		}
	}
}

func (r *pgCDCReader) handleCommitMsg(data []byte, frameLSN string) []byte {
	// Commit message body: flags(1) + lsn_end(8) + lsn_commit(8) + xid(4)
	if len(data) >= 21 {
		endLSN := binary.BigEndian.Uint64(data[1:9])
		commitLSN := fmt.Sprintf("%X/%X", endLSN>>32, endLSN&0xFFFFFFFF)
		r.mu.Lock()
		r.lsn = commitLSN
		r.mu.Unlock()
	} else {
		r.mu.Lock()
		r.lsn = frameLSN
		r.mu.Unlock()
	}
	return r.skipTxBlock(data)
}

func (r *pgCDCReader) skipTxBlock(data []byte) []byte {
	if len(data) < 25 {
		return data[:0]
	}
	return data[25:]
}

// skipOriginMsg skips an Origin pgoutput message.
// Format: origin_lsn(8) + origin_name(null-terminated string).
func (r *pgCDCReader) skipOriginMsg(data []byte) []byte {
	if len(data) < 8 {
		return data[:0]
	}
	_, pos := readNullString(data, 8)
	if pos > len(data) {
		return data[:0]
	}
	return data[pos:]
}

// skipTypeMsg skips a Type pgoutput message for protocol version 1.
// Format: type_oid(4) + namespace(null-terminated string) + name(null-terminated string).
func (r *pgCDCReader) skipTypeMsg(data []byte) []byte {
	if len(data) < 4 {
		return data[:0]
	}
	_, pos := readNullString(data, 4)
	if pos > len(data) {
		return data[:0]
	}
	_, pos = readNullString(data, pos)
	if pos > len(data) {
		return data[:0]
	}
	return data[pos:]
}

// skipLogicalMessageMsg skips a logical decoding Message pgoutput message for
// protocol version 1. Format: flags(1) + lsn(8) + prefix(string) +
// content_length(4) + content.
func (r *pgCDCReader) skipLogicalMessageMsg(data []byte) []byte {
	if len(data) < 9 {
		return data[:0]
	}
	_, pos := readNullString(data, 9)
	if pos > len(data) || pos+4 > len(data) {
		return data[:0]
	}
	contentLen := int(binary.BigEndian.Uint32(data[pos:]))
	pos += 4
	if contentLen < 0 || pos+contentLen > len(data) {
		return data[:0]
	}
	return data[pos+contentLen:]
}

// handleTruncateMsg processes a TRUNCATE pgoutput message.
// Format: flags(1) + n_relations(4) + for each: relID(4) + option_bits(1).
//
// Default on_truncate=error aborts the reader so operators must either implement
// target truncate/delete or explicitly accept skip + allow_unsafe.
func (r *pgCDCReader) handleTruncateMsg(data []byte) []byte {
	// pgoutput Truncate body: Int32 number_of_relations, Int8 option flags,
	// then one Int32 relation ID per relation. Reading the count at data[1:5]
	// (previously) shifted it by one byte, so every real TRUNCATE looked longer
	// than the frame and was silently ignored — leaving stale sink rows while
	// reporting a production-safe fail-closed policy.
	if len(data) < 5 {
		return data[:0]
	}
	nRels := int(binary.BigEndian.Uint32(data[0:4]))
	if nRels < 0 || nRels > 1<<20 {
		g.Log().Errorf(r.ctx, "postgres_cdc: TRUNCATE relation count %d is out of range — aborting frame parse", nRels)
		return data[:0]
	}
	skip := 5 + nRels*4
	if len(data) < skip {
		g.Log().Errorf(r.ctx, "postgres_cdc: TRUNCATE message truncated (%d relations, %d bytes) — aborting frame parse", nRels, len(data))
		return data[:0]
	}
	policy := "error"
	if r.source != nil && r.source.onTruncate != "" {
		policy = r.source.onTruncate
	}
	switch policy {
	case "skip":
		g.Log().Warningf(r.ctx, "postgres_cdc: TRUNCATE on %d table(s) skipped (on_truncate=skip); sink rows are NOT deleted", nRels)
	default:
		err := fmt.Errorf("postgres_cdc: TRUNCATE on %d table(s) is not mapped to target DELETE; set source.config.on_truncate=skip and allow_unsafe: true only after accepting residual sink rows, or truncate/rebuild the sink table", nRels)
		g.Log().Errorf(r.ctx, "%v", err)
		select {
		case r.errors <- err:
		default:
		}
		// Fail closed: stop the stream loop so the pipeline cannot advance past TRUNCATE.
		r.closeDone()
	}
	return data[skip:]
}

func (r *pgCDCReader) parseRelationMsg(data []byte) []byte {
	if len(data) < 10 {
		return data[:0]
	}
	pos := 0
	relID := binary.BigEndian.Uint32(data[pos:])
	pos += 4

	ns, pos := readNullString(data, pos)
	tableName, pos := readNullString(data, pos)
	_ = ns

	if pos+1 >= len(data) {
		return data[:0]
	}
	pos++
	numCols := int(binary.BigEndian.Uint16(data[pos:]))
	pos += 2

	var cols []pgColumnInfo
	for i := 0; i < numCols && pos < len(data); i++ {
		if pos+1 >= len(data) {
			break
		}
		flags := data[pos]
		pos++
		colName, nextPos := readNullString(data, pos)
		pos = nextPos
		if pos+8 > len(data) {
			break
		}
		typeOID := binary.BigEndian.Uint32(data[pos:])
		pos += 4
		pos += 4
		cols = append(cols, pgColumnInfo{Name: colName, TypeOID: typeOID, Key: flags&1 == 1})
	}

	r.catalog.setRelation(relID, tableName, cols)
	return data[pos:]
}

func (r *pgCDCReader) parseInsertMsg(data []byte, lsn string) []byte {
	if len(data) < 7 {
		return data[:0]
	}
	pos := 0
	relID := binary.BigEndian.Uint32(data[pos:])
	pos += 4
	if pos >= len(data) || data[pos] != 'N' {
		return data[:0]
	}
	pos++
	if pos+2 > len(data) {
		return data[:0]
	}
	numCols := int(binary.BigEndian.Uint16(data[pos:]))
	pos += 2

	tableName := r.catalog.tableName(relID)
	cols := r.catalog.columns(relID)

	dataMap, pos, ok := readPGTupleValues(data, pos, numCols, cols, true)
	if !ok {
		return data[:0]
	}

	r.sendRecord(core.Record{
		Operation: core.OpInsert,
		Data:      dataMap,
		Metadata: core.Metadata{
			Source:            r.source.name,
			SourceType:        core.SourceTypePostgresCDC,
			SourcePhase:       core.SourcePhaseCDC,
			Database:          r.source.database,
			Table:             tableName,
			Timestamp:         time.Now(),
			LSN:               lsn,
			Key:               r.recordKey(tableName, dataMap, nil),
			PrimaryKeyColumns: append([]string(nil), r.catalog.primaryKeys(tableName)...),
			ColumnTypes:       r.catalog.columnTypes(relID),
		},
	})
	return data[pos:]
}

// sendRecord safely sends a record to the pipeline, respecting context
// cancellation and close signals. Used by all WAL message handlers.
func (r *pgCDCReader) sendRecord(rec core.Record) {
	r.mu.Lock()
	if r.isClosed {
		r.mu.Unlock()
		return
	}
	r.mu.Unlock()
	select {
	case r.records <- rec:
	case <-r.done:
	case <-r.ctx.Done():
	}
}

// recordKey builds the per-table PK JSON object (GAP-1). UPDATE prefers the
// before-image when present, mirroring the mysql_cdc contract; nil beforeMap
// falls back to data.
func (r *pgCDCReader) recordKey(tableName string, data map[string]any, before map[string]any) string {
	pks := r.catalog.primaryKeys(tableName)
	if len(pks) == 0 {
		return ""
	}
	if before != nil {
		if key := metadataKeyJSONMulti(pks, before); key != "" {
			return key
		}
	}
	return metadataKeyJSONMulti(pks, data)
}

func (r *pgCDCReader) parseUpdateMsg(data []byte, lsn string) []byte {
	if len(data) < 7 {
		return data[:0]
	}
	pos := 0
	relID := binary.BigEndian.Uint32(data[pos:])
	pos += 4
	if pos >= len(data) || (data[pos] != 'K' && data[pos] != 'O' && data[pos] != 'N') {
		return data[:0]
	}
	tupleType := data[pos]
	pos++

	tableName := r.catalog.tableName(relID)
	cols := r.catalog.columns(relID)

	var beforeMap map[string]any
	if tupleType == 'N' {
		pos--
	} else if pos+2 > len(data) {
		return data[:0]
	} else {
		numCols := int(binary.BigEndian.Uint16(data[pos:]))
		pos += 2

		if tupleType == 'O' {
			var ok bool
			beforeMap, pos, ok = readPGTupleValues(data, pos, numCols, cols, true)
			if !ok {
				return data[:0]
			}
		} else if tupleType == 'K' {
			// A key-only old tuple: the values are the replica-identity columns
			// (not the first N relation columns), so name them from that list.
			// Without this the UPDATE reached a metadata-PK sink with no before
			// image and was rejected as an incomplete identity.
			var ok bool
			beforeMap, pos, ok = readPGTupleValues(data, pos, numCols, r.catalog.keyColumns(relID), true)
			if !ok {
				return data[:0]
			}
		} else {
			var ok bool
			_, pos, ok = readPGTupleValues(data, pos, numCols, cols, false)
			if !ok {
				return data[:0]
			}
		}
	}

	if pos >= len(data) {
		return data[:0]
	}
	nextTupleType := data[pos]
	pos++
	if nextTupleType != 'N' {
		return data[:0]
	}
	if pos+2 > len(data) {
		return data[:0]
	}
	numNewCols := int(binary.BigEndian.Uint16(data[pos:]))
	pos += 2

	dataMap, pos, ok := readPGTupleValues(data, pos, numNewCols, cols, true)
	if !ok {
		return data[:0]
	}

	// With the default replica identity ('d') PostgreSQL omits the old tuple
	// entirely when the replica-identity columns did not change, so an UPDATE
	// arrives with no before image at all. A metadata-PK sink rejects that as an
	// incomplete identity (reason update_before_image_missing), which used to
	// route every postgres_cdc UPDATE to the DLQ. Because pgoutput only omits
	// the old tuple when the key is unchanged, the key-only before image can be
	// reconstructed from the after image without guessing; any key change is
	// still published as a 'K' tuple above.
	if beforeMap == nil {
		beforeMap = pgKeyOnlyBeforeImage(dataMap, r.catalog.keyColumns(relID), r.catalog.primaryKeys(tableName))
		if len(beforeMap) > 0 {
			tupleType = 'K'
		}
	}

	rec := core.Record{
		Operation: core.OpUpdate,
		Data:      dataMap,
		Before:    beforeMap,
		Metadata: core.Metadata{
			Source:            r.source.name,
			SourceType:        core.SourceTypePostgresCDC,
			SourcePhase:       core.SourcePhaseCDC,
			Database:          r.source.database,
			Table:             tableName,
			Timestamp:         time.Now(),
			LSN:               lsn,
			Key:               r.recordKey(tableName, dataMap, beforeMap),
			PrimaryKeyColumns: append([]string(nil), r.catalog.primaryKeys(tableName)...),
			ColumnTypes:       r.catalog.columnTypes(relID),
			BeforeImageState:  pgBeforeImageState(beforeMap, tupleType),
		},
	}
	r.sendRecord(rec)
	return data[pos:]
}

// pgKeyOnlyBeforeImage reconstructs the key-only before image of an UPDATE whose
// old tuple pgoutput suppressed. Only replica-identity (or primary-key) columns
// are filled, because only they are provably unchanged in that case.
func pgKeyOnlyBeforeImage(data map[string]any, keyCols []pgColumnInfo, pkCols []string) map[string]any {
	columns := make([]string, 0, len(keyCols)+len(pkCols))
	for _, col := range keyCols {
		columns = append(columns, col.Name)
	}
	if len(columns) == 0 {
		columns = append(columns, pkCols...)
	}
	if len(columns) == 0 {
		return nil
	}
	before := make(map[string]any, len(columns))
	for _, name := range columns {
		value, ok := data[name]
		if !ok {
			continue
		}
		before[name] = value
	}
	if len(before) == 0 {
		return nil
	}
	return before
}

// pgBeforeImageState describes what pgoutput actually delivered for the old
// tuple of an UPDATE. 'K' carries only the key columns, 'O' carries every
// column, and 'N' means no old tuple was published at all (REPLICA IDENTITY
// DEFAULT with an unchanged key). Identity consumers use this to distinguish a
// partial before image from a missing one.
func pgBeforeImageState(before map[string]any, tupleType byte) core.BeforeImageState {
	switch tupleType {
	case 'O':
		if len(before) == 0 {
			return core.BeforeImageStatePresentEmpty
		}
		return core.BeforeImageStateFull
	case 'K':
		return core.BeforeImageStatePartial
	case 'N':
		return core.BeforeImageStateAbsent
	default:
		return core.BeforeImageStateInvalid
	}
}

func (r *pgCDCReader) parseDeleteMsg(data []byte, lsn string) []byte {
	if len(data) < 7 {
		return data[:0]
	}
	pos := 0
	relID := binary.BigEndian.Uint32(data[pos:])
	pos += 4
	if pos >= len(data) || (data[pos] != 'K' && data[pos] != 'O') {
		return data[:0]
	}
	pos++
	if pos+2 > len(data) {
		return data[:0]
	}
	numCols := int(binary.BigEndian.Uint16(data[pos:]))
	pos += 2

	tableName := r.catalog.tableName(relID)
	cols := r.catalog.columns(relID)

	dataMap, pos, ok := readPGTupleValues(data, pos, numCols, cols, true)
	if !ok {
		return data[:0]
	}

	r.sendRecord(core.Record{
		Operation: core.OpDelete,
		Data:      dataMap,
		Metadata: core.Metadata{
			Source:            r.source.name,
			SourceType:        core.SourceTypePostgresCDC,
			SourcePhase:       core.SourcePhaseCDC,
			Database:          r.source.database,
			Table:             tableName,
			Timestamp:         time.Now(),
			LSN:               lsn,
			Key:               r.recordKey(tableName, dataMap, nil),
			PrimaryKeyColumns: append([]string(nil), r.catalog.primaryKeys(tableName)...),
			ColumnTypes:       r.catalog.columnTypes(relID),
		},
	})
	return data[pos:]
}

func readPGTupleValues(data []byte, pos, numCols int, cols []pgColumnInfo, capture bool) (map[string]any, int, bool) {
	var dataMap map[string]any
	if capture {
		dataMap = make(map[string]any, numCols)
	}
	for i := 0; i < numCols && pos < len(data); i++ {
		colType := data[pos]
		pos++
		colName := fmt.Sprintf("col_%d", i)
		var typeOID uint32
		if i < len(cols) {
			colName = cols[i].Name
			typeOID = cols[i].TypeOID
		}
		switch colType {
		case 'n':
			if capture {
				dataMap[colName] = nil
			}
		case 'u':
			// Unchanged TOAST value; there is no value payload to consume.
		case 't':
			if pos+4 > len(data) {
				return dataMap, pos, false
			}
			valLen := int32(binary.BigEndian.Uint32(data[pos:]))
			pos += 4
			if valLen < 0 || pos+int(valLen) > len(data) {
				return dataMap, pos, false
			}
			val := data[pos : pos+int(valLen)]
			pos += int(valLen)
			if capture {
				dataMap[colName] = decodeColumnValue(val, typeOID)
			}
		default:
			return dataMap, pos, false
		}
	}
	if numCols > 0 && len(dataMap) == 0 && capture {
		return dataMap, pos, false
	}
	return dataMap, pos, true
}

func decodeColumnValue(raw []byte, typeOID uint32) any {
	s := string(raw)
	switch typeOID {
	case 16: // bool
		return s == "t"
	case 20: // int8
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return s
		}
		return v
	case 21: // int2
		v, err := strconv.ParseInt(s, 10, 16)
		if err != nil {
			return s
		}
		return int16(v)
	case 23: // int4
		v, err := strconv.ParseInt(s, 10, 32)
		if err != nil {
			return s
		}
		return int32(v)
	case 700: // float4
		v, err := strconv.ParseFloat(s, 32)
		if err != nil {
			return s
		}
		return float32(v)
	case 701: // float8
		v, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return s
		}
		return v
	case 1700: // numeric/decimal
		return parsePGNumeric(raw)
	case 1082: // date
		t, err := time.Parse("2006-01-02", s)
		if err != nil {
			return s
		}
		return t
	case 1083: // time
		t, err := time.Parse("15:04:05", s)
		if err != nil {
			t2, err2 := time.Parse("15:04:05.999999", s)
			if err2 != nil {
				return s
			}
			return t2
		}
		return t
	case 1114: // timestamp
		t, err := time.Parse("2006-01-02 15:04:05", s)
		if err != nil {
			ts, err2 := time.Parse("2006-01-02 15:04:05.999999", s)
			if err2 != nil {
				return s
			}
			return ts
		}
		return t
	case 1184: // timestamptz
		layouts := []string{
			"2006-01-02 15:04:05-07",
			"2006-01-02 15:04:05.999999-07",
			time.RFC3339,
		}
		for _, layout := range layouts {
			if t, err := time.Parse(layout, s); err == nil {
				return t
			}
		}
		return s
	case 114, 3802: // json, jsonb
		var result any
		if err := json.Unmarshal(raw, &result); err != nil {
			return s
		}
		return result
	case 2950: // uuid
		return s
	case 17: // bytea
		return fmt.Sprintf("\\x%x", raw)
	case 25, 1043: // text, varchar
		return s
	case 1007, 1005, 1009, 1015, 1016: // _int4, _int2, _text, _varchar, _int8
		return parsePGArray(s)
	default:
		return s
	}
}

// parsePGNumeric decodes PostgreSQL NUMERIC (OID 1700) binary format.
func parsePGNumeric(raw []byte) any {
	if len(raw) < 8 {
		return string(raw)
	}
	nDigits := binary.BigEndian.Uint16(raw[0:2])
	weight := int16(binary.BigEndian.Uint16(raw[2:4]))
	sign := binary.BigEndian.Uint16(raw[4:6])
	_ = binary.BigEndian.Uint16(raw[6:8]) // dscale

	if len(raw) < 8+int(nDigits)*2 {
		return string(raw)
	}

	var sb strings.Builder
	if sign == 0x4000 {
		sb.WriteByte('-')
	}
	intGroups := int(weight) + 1
	for i := 0; i < intGroups; i++ {
		var val uint16
		if i < int(nDigits) {
			val = binary.BigEndian.Uint16(raw[8+i*2 : 8+i*2+2])
		}
		if i > 0 {
			sb.WriteString(fmt.Sprintf("%04d", val))
		} else {
			sb.WriteString(fmt.Sprintf("%d", val))
		}
	}
	if int(nDigits) > intGroups {
		sb.WriteByte('.')
		for i := intGroups; i < int(nDigits); i++ {
			val := binary.BigEndian.Uint16(raw[8+i*2 : 8+i*2+2])
			sb.WriteString(fmt.Sprintf("%04d", val))
		}
	}
	result := strings.TrimRight(sb.String(), "0")
	if strings.HasSuffix(result, ".") {
		result += "0"
	}
	if f, err := strconv.ParseFloat(result, 64); err == nil {
		return f
	}
	return result
}

// parsePGArray parses a PostgreSQL text array like "{a,b,c}".
func parsePGArray(s string) []any {
	s = strings.TrimSpace(s)
	if len(s) < 2 || s[0] != '{' || s[len(s)-1] != '}' {
		return nil
	}
	inner := s[1 : len(s)-1]
	if inner == "" {
		return []any{}
	}
	var result []any
	var current strings.Builder
	inQuotes := false
	for i := 0; i < len(inner); i++ {
		ch := inner[i]
		if ch == '"' {
			inQuotes = !inQuotes
		} else if ch == ',' && !inQuotes {
			result = append(result, strings.Trim(current.String(), `"`))
			current.Reset()
		} else {
			current.WriteByte(ch)
		}
	}
	if current.Len() > 0 {
		result = append(result, strings.Trim(current.String(), `"`))
	}
	return result
}

func (r *pgCDCReader) sendStandbyStatus(data []byte) {
	pkm, err := pglogrepl.ParsePrimaryKeepaliveMessage(data)
	if err != nil {
		return
	}
	// Acknowledge only up to the last durably committed LSN (records that
	// have been delivered and checkpointed downstream). This prevents PG
	// from advancing the slot's restart_lsn past WAL we still need.
	// If we have no committed LSN yet, send 0/0 rather than the server-provided
	// end: that end may include read-ahead WAL which has not reached the sink.
	r.mu.Lock()
	committed := r.committedLsn
	r.mu.Unlock()

	ackLSN := pglogrepl.LSN(0)
	if committed != "" {
		if parsed, err := pglogrepl.ParseLSN(committed); err == nil {
			ackLSN = parsed
		}
	}
	if err := r.sendStatusUpdate(context.Background(), pglogrepl.StandbyStatusUpdate{
		WALWritePosition: ackLSN,
		WALFlushPosition: ackLSN,
		WALApplyPosition: ackLSN,
		ReplyRequested:   pkm.ReplyRequested,
	}); err != nil {
		g.Log().Warningf(r.ctx, "postgres_cdc: standby status update failed: %v", err)
	}
}

// sendStatusUpdate is the single protocol-write seam used by keepalives and
// external checkpoint acknowledgements. Tests can inject a function without a
// live PostgreSQL connection; production uses the current replication
// connection and serializes writes with statusMu.
func (r *pgCDCReader) sendStatusUpdate(ctx context.Context, status pglogrepl.StandbyStatusUpdate) error {
	r.statusMu.Lock()
	defer r.statusMu.Unlock()
	if r.sendStandbyStatusUpdate != nil {
		return r.sendStandbyStatusUpdate(ctx, status)
	}
	r.mu.Lock()
	conn := r.replConn
	r.mu.Unlock()
	if conn == nil {
		return fmt.Errorf("replication connection is unavailable")
	}
	return pglogrepl.SendStandbyStatusUpdate(ctx, conn, status)
}

func (r *pgCDCReader) closeReplicationConnection(ctx context.Context) error {
	r.statusMu.Lock()
	defer r.statusMu.Unlock()
	r.mu.Lock()
	conn := r.replConn
	r.mu.Unlock()
	if conn == nil {
		return nil
	}
	return conn.Close(ctx)
}

func readNullString(data []byte, off int) (string, int) {
	if off >= len(data) {
		return "", off
	}
	end := off
	for end < len(data) && data[end] != 0 {
		end++
	}
	return string(data[off:end]), end + 1
}

func (r *pgCDCReader) Read(ctx context.Context) (core.Record, error) {
	rec, err := readSourceChannels(ctx, r.records, r.errors)
	if errors.Is(err, io.EOF) {
		return core.Record{}, fmt.Errorf("pg cdc stream disconnected: %v", err)
	}
	return rec, err
}

func (r *pgCDCReader) ReadBatch(ctx context.Context, n int) ([]core.Record, error) {
	var batch []core.Record
	for i := 0; i < n; i++ {
		rec, err := r.Read(ctx)
		if err != nil {
			return batch, err
		}
		batch = append(batch, rec)
	}
	return batch, nil
}

func (r *pgCDCReader) Snapshot(ctx context.Context) (core.Checkpoint, error) {
	r.mu.Lock()
	lsn := r.committedLsn
	phase := r.phase
	r.mu.Unlock()
	pos := pgPosition{LSN: lsn, Phase: phase}
	data, err := json.Marshal(pos)
	if err != nil {
		return core.Checkpoint{}, err
	}
	return core.Checkpoint{Source: r.source.name, Position: data, Timestamp: time.Now()}, nil
}

func (r *pgCDCReader) CheckpointForRecord(ctx context.Context, rec core.Record) (core.Checkpoint, error) {
	// Prefer the record's own LSN (per-record safe resume point). This method
	// only constructs a checkpoint; it must not advance committedLsn or send a
	// replication acknowledgement. AckCheckpoint performs that side effect
	// after the checkpoint store has durably saved this position.
	lsn := rec.Metadata.LSN
	phase := "cdc"
	r.mu.Lock()
	if lsn != "" {
	} else {
		lsn = r.committedLsn
		phase = r.phase
	}
	r.mu.Unlock()
	pos := pgPosition{LSN: lsn, Phase: phase}
	data, err := json.Marshal(pos)
	if err != nil {
		return core.Checkpoint{}, err
	}
	return core.Checkpoint{Source: r.source.name, Position: data, Timestamp: time.Now()}, nil
}

// AckCheckpoint sends PostgreSQL's flush/apply acknowledgement only after the
// corresponding internal checkpoint has been durably persisted. Empty LSNs
// are valid for the initial snapshot phase and require no replication ack.
func (r *pgCDCReader) AckCheckpoint(ctx context.Context, cp core.Checkpoint) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var pos pgPosition
	if len(cp.Position) == 0 || !json.Valid(cp.Position) {
		return fmt.Errorf("postgres checkpoint position is not valid JSON")
	}
	if err := json.Unmarshal(cp.Position, &pos); err != nil {
		return fmt.Errorf("decode postgres checkpoint: %w", err)
	}
	if pos.LSN == "" {
		return nil
	}
	ackLSN, err := pglogrepl.ParseLSN(pos.LSN)
	if err != nil {
		return fmt.Errorf("parse postgres checkpoint LSN %q: %w", pos.LSN, err)
	}
	if err := r.sendStatusUpdate(ctx, pglogrepl.StandbyStatusUpdate{
		WALWritePosition: ackLSN,
		WALFlushPosition: ackLSN,
		WALApplyPosition: ackLSN,
	}); err != nil {
		return fmt.Errorf("acknowledge postgres LSN %s: %w", pos.LSN, err)
	}

	// Only publish the new committed marker after the protocol write succeeds.
	// Never move it backwards when a late/parallel checkpoint arrives.
	r.mu.Lock()
	current := r.committedLsn
	if current == "" {
		r.committedLsn = pos.LSN
	} else if currentLSN, parseErr := pglogrepl.ParseLSN(current); parseErr != nil || ackLSN >= currentLSN {
		r.committedLsn = pos.LSN
	}
	r.mu.Unlock()
	return nil
}

// runSnapshot performs an initial full-table read for each configured table.
// This reads current data before CDC begins, similar to mysql_snapshot_cdc.
func (r *pgCDCReader) runSnapshot(ctx context.Context) error {
	tables := r.source.tables
	if len(tables) == 0 {
		return nil
	}
	for _, t := range tables {
		// Quote table name properly: if it contains a dot, split schema.table.
		tableRef := t
		if dotIdx := strings.Index(t, "."); dotIdx >= 0 {
			schema := t[:dotIdx]
			tableName := t[dotIdx+1:]
			tableRef = fmt.Sprintf(`"%s"."%s"`, schema, tableName)
		} else {
			tableRef = fmt.Sprintf(`"public"."%s"`, t)
		}
		query := fmt.Sprintf(`SELECT * FROM %s`, tableRef)
		rows, err := r.snapshotDB.QueryContext(ctx, query)
		if err != nil {
			return fmt.Errorf("snapshot %s: %w", t, err)
		}
		cols, colsErr := rows.Columns()
		if colsErr != nil {
			rows.Close()
			return fmt.Errorf("snapshot %s: get columns: %w", t, colsErr)
		}
		for rows.Next() {
			values := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range values {
				ptrs[i] = &values[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				fmt.Printf("[WARN] pg_cdc: snapshot scan error on %s: %v (row skipped)\n", t, err)
				continue
			}
			data := map[string]any{}
			for i, col := range cols {
				data[col] = normalizeValue(values[i])
			}
			rec := core.Record{
				Operation: core.OpInsert,
				Data:      data,
				Metadata: core.Metadata{
					Source:            r.source.name,
					SourceType:        core.SourceTypePostgresCDC,
					SourcePhase:       core.SourcePhaseSnapshot,
					Database:          r.source.database,
					Table:             t,
					Timestamp:         time.Now(),
					PrimaryKeyColumns: append([]string(nil), r.catalog.primaryKeys(t)...),
				},
			}
			select {
			case r.records <- rec:
			case <-ctx.Done():
				rows.Close()
				return ctx.Err()
			case <-r.done:
				rows.Close()
				return nil
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return fmt.Errorf("snapshot %s: rows iteration: %w", t, err)
		}
		rows.Close()
	}
	r.phase = "cdc"
	return nil
}

func (r *pgCDCReader) Close() error {
	r.mu.Lock()
	r.isClosed = true
	r.mu.Unlock()
	r.closeDone()

	// Only drop the replication slot when explicitly requested via
	// `drop_slot_on_close: true`. Dropping unconditionally on every Close
	// loses WAL needed for resumable CDC and causes silent data loss on
	// pipeline restart.
	if r.source.dropSlotOnClose {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		connStr := fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=%s",
			r.source.user, r.source.password, r.source.host, r.source.port,
			r.source.database, r.source.sslmode)
		if cleanupConn, err := pgconn.Connect(cleanupCtx, connStr); err == nil {
			_ = cleanupConn.Exec(cleanupCtx,
				fmt.Sprintf("SELECT pg_drop_replication_slot('%s')", r.source.slotName)).Close()
			cleanupConn.Close(cleanupCtx)
		}
		cancel()
	}

	return r.closeReplicationConnection(context.Background())
}

type pgPosition struct {
	LSN   string `json:"lsn"`
	Phase string `json:"phase,omitempty"`
}

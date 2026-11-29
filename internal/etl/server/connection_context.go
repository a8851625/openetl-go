package server

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	_ "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/IBM/sarama"
	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"github.com/a8851625/openetl-go/internal/etl/storage"
)

type connectionContextResponse struct {
	Connection      *storage.ConnectionEntry   `json:"connection"`
	Descriptor      *ConnectorDescriptor       `json:"descriptor,omitempty"`
	Recommendations []connectionRecommendation `json:"recommendations"`
	Introspection   connectionIntrospection    `json:"introspection"`
}

type connectionRecommendation struct {
	Field  string `json:"field"`
	Value  any    `json:"value"`
	Reason string `json:"reason"`
}

type connectionIntrospection struct {
	OK        bool             `json:"ok"`
	Kind      string           `json:"kind"`
	Type      string           `json:"type"`
	Status    string           `json:"status"`
	Error     string           `json:"error,omitempty"`
	Databases []string         `json:"databases,omitempty"`
	Tables    []tableMetadata  `json:"tables,omitempty"`
	Topics    []topicMetadata  `json:"topics,omitempty"`
	Targets   []targetMetadata `json:"targets,omitempty"`
	Schema    []columnMetadata `json:"schema,omitempty"`
	Sample    []map[string]any `json:"sample,omitempty"`
	Warnings  []string         `json:"warnings,omitempty"`
	CheckedAt time.Time        `json:"checked_at"`
}

type tableMetadata struct {
	Database   string           `json:"database,omitempty"`
	Schema     string           `json:"schema,omitempty"`
	Name       string           `json:"name"`
	Columns    []columnMetadata `json:"columns,omitempty"`
	PrimaryKey []string         `json:"primary_key,omitempty"`
}

type columnMetadata struct {
	Name     string `json:"name"`
	DataType string `json:"data_type,omitempty"`
	Nullable bool   `json:"nullable,omitempty"`
}

type topicMetadata struct {
	Name       string              `json:"name"`
	Partitions []partitionMetadata `json:"partitions,omitempty"`
}

type partitionMetadata struct {
	ID           int32 `json:"id"`
	OldestOffset int64 `json:"oldest_offset,omitempty"`
	NewestOffset int64 `json:"newest_offset,omitempty"`
	Leader       int32 `json:"leader,omitempty"`
}

type targetMetadata struct {
	Kind     string `json:"kind"`
	Location string `json:"location"`
	Prefix   string `json:"prefix,omitempty"`
	Format   string `json:"format,omitempty"`
	Exists   bool   `json:"exists"`
	Writable bool   `json:"writable"`
}

func (s *Server) connectionContext(w http.ResponseWriter, r *http.Request, name string) {
	w.Header().Set("Content-Type", "application/json")
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		json.NewEncoder(w).Encode(map[string]any{"error": "method not allowed"})
		return
	}
	conn, err := s.store.GetConnection(r.Context(), name)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		json.NewEncoder(w).Encode(map[string]any{"error": err.Error()})
		return
	}
	if conn == nil {
		w.WriteHeader(http.StatusNotFound)
		json.NewEncoder(w).Encode(map[string]any{"error": "connection not found"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	introspection := introspectConnection(ctx, conn)
	resp := connectionContextResponse{
		Connection:      maskConnection(conn),
		Descriptor:      descriptorForConnection(conn.Kind, conn.Type),
		Recommendations: recommendationsForConnection(conn.Kind, conn.Type, conn.Config),
		Introspection:   introspection,
	}
	json.NewEncoder(w).Encode(resp)
}

func descriptorForConnection(kind, typ string) *ConnectorDescriptor {
	for _, d := range connectorDescriptors() {
		if d.Kind == kind && d.Type == typ {
			dd := d
			return &dd
		}
	}
	return nil
}

func introspectConnection(ctx context.Context, conn *storage.ConnectionEntry) connectionIntrospection {
	result := connectionIntrospection{
		OK:        true,
		Kind:      conn.Kind,
		Type:      conn.Type,
		Status:    "ok",
		CheckedAt: time.Now().UTC(),
	}
	var err error
	switch conn.Kind {
	case "source":
		err = introspectSourceConnection(ctx, conn, &result)
	case "sink":
		err = introspectSinkConnection(ctx, conn, &result)
	default:
		result.Warnings = append(result.Warnings, "no connection-specific introspection adapter is available")
	}
	if err != nil {
		result.OK = false
		result.Status = "error"
		result.Error = err.Error()
	}
	return result
}

func introspectSourceConnection(ctx context.Context, conn *storage.ConnectionEntry, result *connectionIntrospection) error {
	switch conn.Type {
	case "demo":
		result.Schema, result.Sample = introspectDemoSource(conn.Config)
	case "file":
		var err error
		result.Schema, result.Sample, err = introspectFileSource(ctx, conn.Config)
		return err
	case "http":
		var err error
		result.Sample, err = introspectHTTPSource(ctx, conn.Config)
		result.Schema = schemaFromSamples(result.Sample)
		return err
	case "mysql_batch", "mysql_cdc", "mysql_snapshot_cdc":
		return introspectMySQLSource(ctx, conn.Config, result)
	case "postgres_cdc":
		return introspectPostgresSource(ctx, conn.Config, result)
	case "kafka":
		return introspectKafkaSource(conn.Config, result)
	default:
		result.Warnings = append(result.Warnings, "no source-specific introspection adapter is available")
	}
	return nil
}

func introspectSinkConnection(ctx context.Context, conn *storage.ConnectionEntry, result *connectionIntrospection) error {
	switch conn.Type {
	case "mysql":
		return introspectMySQLSink(ctx, conn.Config, result)
	case "postgres", "postgresql":
		return introspectPostgresSink(ctx, conn.Config, result)
	case "clickhouse":
		return introspectClickHouseSink(ctx, conn.Config, result)
	case "doris":
		return introspectDorisSink(ctx, conn.Config, result)
	case "elasticsearch", "es":
		return introspectElasticsearchSink(ctx, conn.Config, result)
	case "kafka":
		return introspectKafkaSink(conn.Config, result)
	case "file_sink":
		return introspectFileSink(ctx, conn.Config, result)
	case "s3":
		return introspectS3Sink(ctx, conn.Config, result)
	default:
		result.Warnings = append(result.Warnings, "no sink-specific introspection adapter is available")
	}
	return nil
}

func recommendationsForConnection(kind, typ string, cfg map[string]any) []connectionRecommendation {
	var out []connectionRecommendation
	add := func(field string, value any, reason string) {
		out = append(out, connectionRecommendation{Field: field, Value: value, Reason: reason})
	}
	if kind == "source" {
		switch typ {
		case "kafka":
			add("schedule.type", "streaming", "Kafka is a streaming source; replay is controlled by committed offsets.")
			add("batch_size", 500, "Smaller Kafka batches reduce replay size when a sink fails.")
			add("checkpoint_interval_sec", 10, "Commit offsets frequently enough to bound at-least-once replay.")
		case "mysql_cdc", "postgres_cdc", "mysql_snapshot_cdc":
			add("schedule.type", "streaming", "CDC sources should run continuously.")
			add("batch_size", 500, "CDC batches should keep sink latency and replay windows small.")
			add("checkpoint_interval_sec", 10, "Frequent checkpoints reduce binlog/WAL replay after restart.")
		case "mysql_batch":
			add("schedule.type", "once", "Batch database reads are safe as explicit one-shot or scheduled jobs.")
			add("batch_size", 1000, "A moderate batch size balances transaction cost and replay size.")
			add("checkpoint_interval_sec", 30, "Batch reads can checkpoint less aggressively than CDC.")
			if str(cfg, "query") != "" {
				add("cursor_column", str(cfg, "cursor_column"), "Custom queries need a stable cursor or explicit pk_column for replay-safe pagination.")
			}
		case "file", "http", "rest_source", "salesforce", "github", "hubspot", "stripe", "notion":
			add("schedule.type", "once", "File and HTTP reads are usually bounded extraction jobs.")
			add("batch_size", 1000, "Use a bounded batch to keep generated files and DLQ replay manageable.")
			add("checkpoint_interval_sec", 30, "Bounded reads do not need sub-second checkpointing.")
		case "demo":
			add("schedule.type", "once", "Demo data is mainly for first-run validation and smoke tests.")
			add("batch_size", 100, "Small demo batches keep UI-created jobs easy to inspect.")
			add("checkpoint_interval_sec", 1, "Fast checkpoints make first-run behavior visible immediately.")
		}
	}
	if kind == "sink" {
		switch typ {
		case "mysql", "postgres", "postgresql", "doris":
			add("sink.config.batch_mode", "upsert", "Upsert mode absorbs at-least-once replay when pk_columns/business keys are stable.")
			add("sink.config.pk_columns", []string{"id"}, "Primary keys make checkpoint reset and DLQ replay safer.")
		case "clickhouse":
			add("sink.config.pk_columns", []string{"id"}, "ReplacingMergeTree replay absorption depends on a stable ORDER BY/business key.")
			add("sink.config.version_column", "_version", "A version column keeps replay/update ordering explicit.")
		case "elasticsearch", "es":
			add("sink.config.id_column", strDefault(cfg, "id_column", "id"), "A deterministic document id makes replay overwrite the same document instead of creating duplicates.")
			add("sink.config.mappings", "review", "Mapping properties let preflight catch field type conflicts before bulk writes.")
		case "file_sink", "s3":
			add("sink.idempotency", "append-only", "Append-oriented object/file sinks need downstream deduplication or content-addressed output for replay.")
		case "kafka":
			add("sink.config.key_column", strDefault(cfg, "key_column", "id"), "A stable Kafka message key helps downstream compaction/deduplication absorb at-least-once replay.")
			add("sink.config.auto_create_topic", true, "Enable topic creation for first-run smoke tests, or create the topic explicitly before production use.")
		}
	}
	return out
}

func introspectDemoSource(cfg map[string]any) ([]columnMetadata, []map[string]any) {
	fields, _ := cfg["fields"].([]any)
	if len(fields) == 0 {
		fields = []any{map[string]any{"name": "id", "type": "counter"}, map[string]any{"name": "value", "type": "string"}}
	}
	row := map[string]any{}
	var cols []columnMetadata
	for _, item := range fields {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		name := str(m, "name")
		if name == "" {
			continue
		}
		typ := str(m, "type")
		cols = append(cols, columnMetadata{Name: name, DataType: typ})
		switch typ {
		case "counter", "int", "integer":
			row[name] = 1
		case "float":
			row[name] = 1.0
		case "bool", "boolean":
			row[name] = true
		default:
			row[name] = fmt.Sprintf("sample_%s", name)
		}
	}
	return cols, []map[string]any{{"operation": "INSERT", "data": row, "metadata": map[string]any{"source": "demo", "table": "demo"}}}
}

func introspectFileSource(ctx context.Context, cfg map[string]any) ([]columnMetadata, []map[string]any, error) {
	path := str(cfg, "path")
	if path == "" {
		return nil, nil, fmt.Errorf("file source requires path for introspection")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	format := str(cfg, "format")
	if format == "" {
		format = "csv"
	}
	if format == "json" || strings.HasSuffix(path, ".jsonl") {
		return sampleJSONLines(ctx, f, 5)
	}
	return sampleCSV(ctx, f, boolDefault(cfg, "has_header", true), strDefault(cfg, "delimiter", ","))
}

func sampleJSONLines(ctx context.Context, r io.Reader, limit int) ([]columnMetadata, []map[string]any, error) {
	scanner := bufio.NewScanner(r)
	var sample []map[string]any
	for scanner.Scan() && len(sample) < limit {
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		default:
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var data map[string]any
		if err := json.Unmarshal([]byte(line), &data); err != nil {
			return nil, nil, err
		}
		sample = append(sample, map[string]any{"operation": "INSERT", "data": data})
	}
	if err := scanner.Err(); err != nil {
		return nil, nil, err
	}
	return schemaFromSamples(sample), sample, nil
}

func sampleCSV(ctx context.Context, r io.Reader, hasHeader bool, delimiter string) ([]columnMetadata, []map[string]any, error) {
	cr := csv.NewReader(r)
	if delimiter != "" {
		cr.Comma = []rune(delimiter)[0]
	}
	first, err := cr.Read()
	if err != nil {
		return nil, nil, err
	}
	headers := first
	if !hasHeader {
		headers = make([]string, len(first))
		for i := range headers {
			headers[i] = fmt.Sprintf("col%d", i+1)
		}
	}
	var rows [][]string
	if !hasHeader {
		rows = append(rows, first)
	}
	for len(rows) < 5 {
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		default:
		}
		row, err := cr.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, nil, err
		}
		rows = append(rows, row)
	}
	var sample []map[string]any
	for _, row := range rows {
		data := map[string]any{}
		for i, name := range headers {
			if i < len(row) {
				data[name] = row[i]
			}
		}
		sample = append(sample, map[string]any{"operation": "INSERT", "data": data})
	}
	cols := make([]columnMetadata, 0, len(headers))
	for _, name := range headers {
		cols = append(cols, columnMetadata{Name: name, DataType: "string", Nullable: true})
	}
	return cols, sample, nil
}

func introspectHTTPSource(ctx context.Context, cfg map[string]any) ([]map[string]any, error) {
	req, err := http.NewRequestWithContext(ctx, strDefault(cfg, "method", "GET"), str(cfg, "url"), strings.NewReader(str(cfg, "body")))
	if err != nil {
		return nil, err
	}
	if headers, ok := cfg["headers"].(map[string]any); ok {
		for k, v := range headers {
			req.Header.Set(k, fmt.Sprint(v))
		}
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("http sample returned %d: %s", resp.StatusCode, string(body))
	}
	var parsed any
	if err := json.Unmarshal(body, &parsed); err != nil {
		return []map[string]any{{"operation": "INSERT", "data": map[string]any{"body": string(body)}}}, nil
	}
	items := firstJSONArray(parsed, str(cfg, "result_key"))
	var sample []map[string]any
	for _, item := range items {
		if len(sample) >= 5 {
			break
		}
		if m, ok := item.(map[string]any); ok {
			sample = append(sample, map[string]any{"operation": "INSERT", "data": m})
		}
	}
	if len(sample) == 0 {
		if m, ok := parsed.(map[string]any); ok {
			sample = append(sample, map[string]any{"operation": "INSERT", "data": m})
		}
	}
	return sample, nil
}

func firstJSONArray(v any, key string) []any {
	if key != "" {
		if m, ok := v.(map[string]any); ok {
			if arr, ok := m[key].([]any); ok {
				return arr
			}
		}
	}
	if arr, ok := v.([]any); ok {
		return arr
	}
	if m, ok := v.(map[string]any); ok {
		for _, child := range m {
			if arr, ok := child.([]any); ok {
				return arr
			}
		}
	}
	return nil
}

func introspectMySQLSource(ctx context.Context, cfg map[string]any, result *connectionIntrospection) error {
	dbName := str(cfg, "database")
	db, err := sql.Open("mysql", fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?parseTime=true&charset=utf8mb4&timeout=5s&readTimeout=10s",
		str(cfg, "user"), str(cfg, "password"), str(cfg, "host"), intDefault(cfg, "port", 3306), dbName))
	if err != nil {
		return err
	}
	defer db.Close()
	if err := db.PingContext(ctx); err != nil {
		return err
	}
	result.Databases, _ = querySingleColumn(ctx, db, `SELECT schema_name FROM information_schema.schemata WHERE schema_name NOT IN ('information_schema','performance_schema','mysql','sys') ORDER BY schema_name LIMIT 100`)
	tableNames, err := querySingleColumn(ctx, db, `SELECT table_name FROM information_schema.tables WHERE table_schema = ? AND table_type='BASE TABLE' ORDER BY table_name LIMIT 100`, dbName)
	if err != nil {
		return err
	}
	for _, table := range tableNames {
		result.Tables = append(result.Tables, tableMetadata{Database: dbName, Name: table})
	}
	if err := populateMySQLSourceTableMetadata(ctx, db, dbName, result.Tables); err != nil {
		return err
	}
	target := str(cfg, "table")
	if target == "" {
		tables := stringSlice(cfg["tables"])
		if len(tables) == 1 {
			target = tables[0]
		}
	}
	if target != "" && safeDBIdent(target) {
		cols, pk, err := mysqlColumns(ctx, db, dbName, target)
		if err != nil {
			return err
		}
		result.Schema = cols
		result.Tables = upsertTableMetadata(result.Tables, tableMetadata{Database: dbName, Name: target, Columns: cols, PrimaryKey: pk})
		if str(cfg, "query") == "" {
			result.Sample, _ = sampleSQLTable(ctx, db, "mysql", target)
		}
	}
	return nil
}

// The table picker needs schema/keys even when the saved connection has no
// table. Read metadata for its already bounded table list in two queries.
func populateMySQLSourceTableMetadata(ctx context.Context, db *sql.DB, database string, tables []tableMetadata) error {
	if len(tables) == 0 {
		return nil
	}
	args := []any{database}
	placeholders := make([]string, len(tables))
	for i, table := range tables {
		args = append(args, table.Name)
		placeholders[i] = "?"
	}
	filter := "table_schema = ? AND table_name IN (" + strings.Join(placeholders, ",") + ")"
	columns := map[string][]columnMetadata{}
	rows, err := db.QueryContext(ctx, "SELECT table_name,column_name,column_type,is_nullable FROM information_schema.columns WHERE "+filter+" ORDER BY table_name,ordinal_position", args...)
	if err != nil {
		return fmt.Errorf("read MySQL table-picker columns: %w", err)
	}
	for rows.Next() {
		var table, name, typ, nullable string
		if err := rows.Scan(&table, &name, &typ, &nullable); err != nil {
			rows.Close()
			return fmt.Errorf("scan MySQL table-picker column: %w", err)
		}
		columns[table] = append(columns[table], columnMetadata{Name: name, DataType: typ, Nullable: strings.EqualFold(nullable, "YES")})
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("read MySQL table-picker columns: %w", err)
	}
	rows.Close()
	keys := map[string][]string{}
	rows, err = db.QueryContext(ctx, "SELECT table_name,column_name FROM information_schema.statistics WHERE "+filter+" AND index_name='PRIMARY' ORDER BY table_name,seq_in_index", args...)
	if err != nil {
		return fmt.Errorf("read MySQL table-picker primary keys: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var table, name string
		if err := rows.Scan(&table, &name); err != nil {
			return fmt.Errorf("scan MySQL table-picker primary key: %w", err)
		}
		keys[table] = append(keys[table], name)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read MySQL table-picker primary keys: %w", err)
	}
	for i := range tables {
		tables[i].Columns = columns[tables[i].Name]
		tables[i].PrimaryKey = keys[tables[i].Name]
	}
	return nil
}

func introspectPostgresSource(ctx context.Context, cfg map[string]any, result *connectionIntrospection) error {
	schemaName := "public"
	if tables := stringSlice(cfg["tables"]); len(tables) == 1 && strings.Contains(tables[0], ".") {
		parts := strings.SplitN(tables[0], ".", 2)
		schemaName = parts[0]
	}
	dsn := fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=%s",
		str(cfg, "user"), str(cfg, "password"), str(cfg, "host"), intDefault(cfg, "port", 5432), str(cfg, "database"), strDefault(cfg, "sslmode", "prefer"))
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	if err := db.PingContext(ctx); err != nil {
		return err
	}
	result.Databases, _ = querySingleColumn(ctx, db, `SELECT datname FROM pg_database WHERE datistemplate = false ORDER BY datname LIMIT 100`)
	tableNames, err := querySingleColumn(ctx, db, `SELECT table_name FROM information_schema.tables WHERE table_schema = $1 AND table_type='BASE TABLE' ORDER BY table_name LIMIT 100`, schemaName)
	if err != nil {
		return err
	}
	for _, table := range tableNames {
		result.Tables = append(result.Tables, tableMetadata{Schema: schemaName, Name: table})
	}
	target := ""
	if tables := stringSlice(cfg["tables"]); len(tables) == 1 {
		target = tables[0]
	}
	if target != "" && safeDBIdent(target) {
		cols, pk, err := postgresColumns(ctx, db, schemaName, target)
		if err != nil {
			return err
		}
		result.Schema = cols
		result.Tables = upsertTableMetadata(result.Tables, tableMetadata{Schema: schemaName, Name: target, Columns: cols, PrimaryKey: pk})
		result.Sample, _ = sampleSQLTable(ctx, db, "postgres", target)
	}
	return nil
}

func introspectMySQLSink(ctx context.Context, cfg map[string]any, result *connectionIntrospection) error {
	dbName := str(cfg, "database")
	db, err := sql.Open("mysql", fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?parseTime=true&charset=utf8mb4&timeout=5s&readTimeout=10s",
		str(cfg, "user"), str(cfg, "password"), str(cfg, "host"), intDefault(cfg, "port", 3306), dbName))
	if err != nil {
		return err
	}
	defer db.Close()
	if err := db.PingContext(ctx); err != nil {
		return err
	}
	return introspectMySQLLikeSink(ctx, db, dbName, str(cfg, "table"), result)
}

func introspectDorisSink(ctx context.Context, cfg map[string]any, result *connectionIntrospection) error {
	dbName := str(cfg, "database")
	db, err := sql.Open("mysql", fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?parseTime=true&charset=utf8mb4&timeout=5s&readTimeout=10s",
		strDefault(cfg, "user", "root"), str(cfg, "password"), str(cfg, "host"), intDefault(cfg, "port", 9030), dbName))
	if err != nil {
		return err
	}
	defer db.Close()
	if err := db.PingContext(ctx); err != nil {
		return err
	}
	return introspectMySQLLikeSink(ctx, db, dbName, str(cfg, "table"), result)
}

func introspectMySQLLikeSink(ctx context.Context, db *sql.DB, dbName, target string, result *connectionIntrospection) error {
	result.Databases, _ = querySingleColumn(ctx, db, `SELECT schema_name FROM information_schema.schemata WHERE schema_name NOT IN ('information_schema','performance_schema','mysql','sys') ORDER BY schema_name LIMIT 100`)
	tableNames, err := querySingleColumn(ctx, db, `SELECT table_name FROM information_schema.tables WHERE table_schema = ? AND table_type='BASE TABLE' ORDER BY table_name LIMIT 100`, dbName)
	if err != nil {
		return err
	}
	for _, table := range tableNames {
		result.Tables = append(result.Tables, tableMetadata{Database: dbName, Name: table})
	}
	if target != "" && safeDBIdent(target) {
		cols, pk, err := mysqlColumns(ctx, db, dbName, target)
		if err != nil {
			return err
		}
		result.Schema = cols
		result.Tables = upsertTableMetadata(result.Tables, tableMetadata{Database: dbName, Name: target, Columns: cols, PrimaryKey: pk})
		result.Sample, _ = sampleSQLTable(ctx, db, "mysql", target)
	}
	return nil
}

func introspectPostgresSink(ctx context.Context, cfg map[string]any, result *connectionIntrospection) error {
	schemaName := strDefault(cfg, "schema", "public")
	dsn := fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=%s",
		str(cfg, "user"), str(cfg, "password"), str(cfg, "host"), intDefault(cfg, "port", 5432), str(cfg, "database"), strDefault(cfg, "sslmode", "prefer"))
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	if err := db.PingContext(ctx); err != nil {
		return err
	}
	result.Databases, _ = querySingleColumn(ctx, db, `SELECT datname FROM pg_database WHERE datistemplate = false ORDER BY datname LIMIT 100`)
	tableNames, err := querySingleColumn(ctx, db, `SELECT table_name FROM information_schema.tables WHERE table_schema = $1 AND table_type='BASE TABLE' ORDER BY table_name LIMIT 100`, schemaName)
	if err != nil {
		return err
	}
	for _, table := range tableNames {
		result.Tables = append(result.Tables, tableMetadata{Schema: schemaName, Name: table})
	}
	target := str(cfg, "table")
	if target != "" && safeDBIdent(target) {
		cols, pk, err := postgresColumns(ctx, db, schemaName, target)
		if err != nil {
			return err
		}
		result.Schema = cols
		result.Tables = upsertTableMetadata(result.Tables, tableMetadata{Schema: schemaName, Name: target, Columns: cols, PrimaryKey: pk})
		result.Sample, _ = sampleSQLTable(ctx, db, "postgres", target)
	}
	return nil
}

func introspectClickHouseSink(ctx context.Context, cfg map[string]any, result *connectionIntrospection) error {
	if strings.EqualFold(str(cfg, "protocol"), "http") || strings.HasPrefix(str(cfg, "host"), "http://") || strings.HasPrefix(str(cfg, "host"), "https://") {
		return introspectClickHouseHTTPSink(ctx, cfg, result)
	}
	dbName := strDefault(cfg, "database", "default")
	dsn := clickHouseSQLDSN(cfg, dbName)
	db, err := sql.Open("clickhouse", dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	if err := db.PingContext(ctx); err != nil {
		return err
	}
	result.Databases, _ = querySingleColumn(ctx, db, `SELECT name FROM system.databases ORDER BY name LIMIT 100`)
	tableNames, err := querySingleColumn(ctx, db, `SELECT name FROM system.tables WHERE database = ? ORDER BY name LIMIT 100`, dbName)
	if err != nil {
		return err
	}
	for _, table := range tableNames {
		result.Tables = append(result.Tables, tableMetadata{Database: dbName, Name: table})
	}
	target := str(cfg, "table")
	if target != "" && safeDBIdent(target) {
		cols, pk, err := clickHouseColumns(ctx, db, dbName, target)
		if err != nil {
			return err
		}
		result.Schema = cols
		result.Tables = upsertTableMetadata(result.Tables, tableMetadata{Database: dbName, Name: target, Columns: cols, PrimaryKey: pk})
		result.Sample, _ = sampleSQLTable(ctx, db, "clickhouse", target)
	}
	return nil
}

func clickHouseSQLDSN(cfg map[string]any, dbName string) string {
	host := strDefault(cfg, "host", "localhost")
	port := intDefault(cfg, "port", 9000)
	user := strDefault(cfg, "user", "default")
	values := url.Values{}
	values.Set("username", user)
	if password := str(cfg, "password"); password != "" {
		values.Set("password", password)
	}
	if boolDefault(cfg, "tls", false) {
		values.Set("secure", "true")
	}
	if boolDefault(cfg, "tls_skip_verify", false) {
		values.Set("skip_verify", "true")
	}
	return fmt.Sprintf("clickhouse://%s:%d/%s?%s", host, port, dbName, values.Encode())
}

func introspectClickHouseHTTPSink(ctx context.Context, cfg map[string]any, result *connectionIntrospection) error {
	dbName := strDefault(cfg, "database", "default")
	if _, err := clickHouseHTTPQuery(ctx, cfg, dbName, `SELECT 1 AS ok FORMAT JSON`); err != nil {
		return err
	}
	if rows, err := clickHouseHTTPQuery(ctx, cfg, dbName, `SELECT name FROM system.databases ORDER BY name LIMIT 100 FORMAT JSON`); err == nil {
		for _, row := range rows {
			if name := strings.TrimSpace(fmt.Sprint(row["name"])); name != "" && name != "<nil>" {
				result.Databases = append(result.Databases, name)
			}
		}
	}
	tableRows, err := clickHouseHTTPQuery(ctx, cfg, dbName, fmt.Sprintf("SELECT name FROM system.tables WHERE database = '%s' ORDER BY name LIMIT 100 FORMAT JSON", quoteClickHouseString(dbName)))
	if err != nil {
		return err
	}
	for _, row := range tableRows {
		if name := strings.TrimSpace(fmt.Sprint(row["name"])); name != "" && name != "<nil>" {
			result.Tables = append(result.Tables, tableMetadata{Database: dbName, Name: name})
		}
	}
	target := str(cfg, "table")
	if target == "" {
		return nil
	}
	if !safeDBIdent(target) {
		result.Warnings = append(result.Warnings, "sink.config.table is not a safe identifier; target schema introspection skipped")
		return nil
	}
	cols, pk, err := clickHouseHTTPColumns(ctx, cfg, dbName, target)
	if err != nil {
		return err
	}
	result.Schema = cols
	result.Tables = upsertTableMetadata(result.Tables, tableMetadata{Database: dbName, Name: target, Columns: cols, PrimaryKey: pk})
	if sample, err := clickHouseHTTPSample(ctx, cfg, dbName, target); err == nil {
		result.Sample = sample
	}
	return nil
}

func clickHouseHTTPColumns(ctx context.Context, cfg map[string]any, dbName, target string) ([]columnMetadata, []string, error) {
	rows, err := clickHouseHTTPQuery(ctx, cfg, dbName, fmt.Sprintf(
		"SELECT name, type, is_in_primary_key FROM system.columns WHERE database = '%s' AND table = '%s' ORDER BY position FORMAT JSON",
		quoteClickHouseString(dbName), quoteClickHouseString(stripSchema(target))))
	if err != nil {
		return nil, nil, err
	}
	cols := make([]columnMetadata, 0, len(rows))
	var pk []string
	for _, row := range rows {
		name := strings.TrimSpace(fmt.Sprint(row["name"]))
		if name == "" || name == "<nil>" {
			continue
		}
		cols = append(cols, columnMetadata{Name: name, DataType: strings.TrimSpace(fmt.Sprint(row["type"])), Nullable: strings.Contains(strings.ToLower(fmt.Sprint(row["type"])), "nullable")})
		if isTruthyClickHouseValue(row["is_in_primary_key"]) {
			pk = append(pk, name)
		}
	}
	return cols, pk, nil
}

func clickHouseHTTPSample(ctx context.Context, cfg map[string]any, dbName, target string) ([]map[string]any, error) {
	rows, err := clickHouseHTTPQuery(ctx, cfg, dbName, fmt.Sprintf("SELECT * FROM %s LIMIT 5 FORMAT JSON", quoteTableName("clickhouse", target)))
	if err != nil {
		return nil, err
	}
	sample := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		data := map[string]any{}
		for k, v := range row {
			data[k] = v
		}
		sample = append(sample, map[string]any{"operation": "INSERT", "data": data})
	}
	return sample, nil
}

func clickHouseHTTPQuery(ctx context.Context, cfg map[string]any, dbName, query string) ([]map[string]any, error) {
	endpoint := clickHouseHTTPBaseURL(cfg)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/?database="+url.QueryEscape(dbName), strings.NewReader(query))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "text/plain; charset=utf-8")
	req.Header.Set("X-ClickHouse-User", strDefault(cfg, "user", "default"))
	if password := str(cfg, "password"); password != "" {
		req.Header.Set("X-ClickHouse-Key", password)
	}
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("clickhouse http status %d: %s", resp.StatusCode, string(body))
	}
	var parsed struct {
		Data []map[string]any `json:"data"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, err
	}
	return parsed.Data, nil
}

func clickHouseHTTPBaseURL(cfg map[string]any) string {
	host := strDefault(cfg, "host", "localhost")
	if strings.HasPrefix(host, "http://") || strings.HasPrefix(host, "https://") {
		return strings.TrimRight(host, "/")
	}
	scheme := "http"
	if boolDefault(cfg, "tls", false) {
		scheme = "https"
	}
	port := intDefault(cfg, "port", 8123)
	return fmt.Sprintf("%s://%s:%d", scheme, host, port)
}

func quoteClickHouseString(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `'`, `\'`)
	return s
}

func isTruthyClickHouseValue(v any) bool {
	switch vv := v.(type) {
	case bool:
		return vv
	case float64:
		return vv != 0
	case int:
		return vv != 0
	case string:
		return vv == "1" || strings.EqualFold(vv, "true")
	default:
		return false
	}
}

func introspectElasticsearchSink(ctx context.Context, cfg map[string]any, result *connectionIntrospection) error {
	hosts := stringSlice(cfg["hosts"])
	if host := str(cfg, "host"); host != "" {
		hosts = append(hosts, host)
	}
	if len(hosts) == 0 {
		result.Warnings = append(result.Warnings, "sink.config.hosts is empty; Elasticsearch/OpenSearch introspection skipped")
		return nil
	}
	index := str(cfg, "index")
	client := &http.Client{Timeout: 5 * time.Second}
	var lastErr error
	for _, rawHost := range hosts {
		host := strings.TrimRight(rawHost, "/")
		healthReq, err := http.NewRequestWithContext(ctx, http.MethodGet, host+"/_cluster/health", nil)
		if err != nil {
			lastErr = err
			continue
		}
		applyBasicAuth(healthReq, cfg)
		healthResp, err := client.Do(healthReq)
		if err != nil {
			lastErr = err
			continue
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(healthResp.Body, 1<<20))
		healthResp.Body.Close()
		if healthResp.StatusCode >= 400 {
			lastErr = fmt.Errorf("elasticsearch health status %d", healthResp.StatusCode)
			continue
		}
		if index == "" {
			result.Warnings = append(result.Warnings, "sink.config.index is empty; mapping introspection skipped")
			return nil
		}
		mappingReq, err := http.NewRequestWithContext(ctx, http.MethodGet, host+"/"+index+"/_mapping", nil)
		if err != nil {
			lastErr = err
			continue
		}
		applyBasicAuth(mappingReq, cfg)
		mappingResp, err := client.Do(mappingReq)
		if err != nil {
			lastErr = err
			continue
		}
		body, _ := io.ReadAll(io.LimitReader(mappingResp.Body, 1<<20))
		mappingResp.Body.Close()
		if mappingResp.StatusCode == http.StatusNotFound {
			result.Warnings = append(result.Warnings, fmt.Sprintf("target index %q does not exist yet", index))
			result.Tables = append(result.Tables, tableMetadata{Name: index})
			return nil
		}
		if mappingResp.StatusCode >= 400 {
			lastErr = fmt.Errorf("elasticsearch mapping status %d: %s", mappingResp.StatusCode, string(body))
			continue
		}
		var parsed map[string]any
		if err := json.Unmarshal(body, &parsed); err != nil {
			return err
		}
		cols := elasticsearchMappingColumns(parsed, index)
		result.Schema = cols
		result.Tables = append(result.Tables, tableMetadata{Name: index, Columns: cols})
		return nil
	}
	if lastErr != nil {
		return lastErr
	}
	return nil
}

func applyBasicAuth(req *http.Request, cfg map[string]any) {
	if user := str(cfg, "username"); user != "" {
		req.SetBasicAuth(user, str(cfg, "password"))
	}
}

func elasticsearchMappingColumns(resp map[string]any, index string) []columnMetadata {
	props := elasticsearchMappingProperties(resp, index)
	if len(props) == 0 {
		return nil
	}
	names := make([]string, 0, len(props))
	for name := range props {
		names = append(names, name)
	}
	sort.Strings(names)
	cols := make([]columnMetadata, 0, len(names))
	for _, name := range names {
		cols = append(cols, columnMetadata{Name: name, DataType: props[name], Nullable: true})
	}
	return cols
}

func elasticsearchMappingProperties(resp map[string]any, index string) map[string]string {
	if raw, ok := resp[index]; ok {
		if idx, ok := raw.(map[string]any); ok {
			return elasticsearchPropertiesFromMapping(idx["mappings"])
		}
	}
	for _, raw := range resp {
		if idx, ok := raw.(map[string]any); ok {
			if props := elasticsearchPropertiesFromMapping(idx["mappings"]); len(props) > 0 {
				return props
			}
		}
	}
	return elasticsearchPropertiesFromMapping(resp)
}

func elasticsearchPropertiesFromMapping(raw any) map[string]string {
	m, ok := raw.(map[string]any)
	if !ok {
		return nil
	}
	if propsRaw, ok := m["properties"]; ok {
		return elasticsearchPropertiesFromMapping(propsRaw)
	}
	out := map[string]string{}
	for field, value := range m {
		if spec, ok := value.(map[string]any); ok {
			if typ := strings.TrimSpace(fmt.Sprint(spec["type"])); typ != "" && typ != "<nil>" {
				out[field] = typ
			}
		}
	}
	return out
}

func introspectKafkaSource(cfg map[string]any, result *connectionIntrospection) error {
	return introspectKafkaConnection(cfg, str(cfg, "topic"), result)
}

func introspectKafkaSink(cfg map[string]any, result *connectionIntrospection) error {
	return introspectKafkaConnection(cfg, str(cfg, "topic"), result)
}

func introspectFileSink(ctx context.Context, cfg map[string]any, result *connectionIntrospection) error {
	outputDir := strDefault(cfg, "output_dir", "/tmp/etl-output")
	if path := str(cfg, "path"); path != "" {
		outputDir = filepath.Dir(path)
	}
	format := strDefault(cfg, "format", "json")
	prefix := str(cfg, "prefix")
	exists, writable, err := checkWritableDirectory(ctx, outputDir)
	result.Targets = append(result.Targets, targetMetadata{
		Kind:     "file",
		Location: outputDir,
		Prefix:   prefix,
		Format:   format,
		Exists:   exists,
		Writable: writable,
	})
	if err != nil {
		return fmt.Errorf("file sink output directory %q is not writable: %w", outputDir, err)
	}
	if prefix == "" {
		result.Warnings = append(result.Warnings, "sink.config.prefix is empty; preflight can recommend a deterministic prefix to make replay output easier to inspect")
	}
	return nil
}

func introspectS3Sink(ctx context.Context, cfg map[string]any, result *connectionIntrospection) error {
	endpoint := str(cfg, "endpoint")
	bucket := str(cfg, "bucket")
	prefix := str(cfg, "prefix")
	format := strDefault(cfg, "format", "json")
	if endpoint == "" || bucket == "" {
		outputDir := strDefault(cfg, "output_dir", "/tmp/etl-output")
		exists, writable, err := checkWritableDirectory(ctx, outputDir)
		result.Targets = append(result.Targets, targetMetadata{
			Kind:     "file",
			Location: outputDir,
			Prefix:   prefix,
			Format:   format,
			Exists:   exists,
			Writable: writable,
		})
		result.Warnings = append(result.Warnings, "s3 sink is missing endpoint or bucket; runtime will use local file fallback instead of object storage")
		if err != nil {
			return fmt.Errorf("s3 local fallback directory %q is not writable: %w", outputDir, err)
		}
		return nil
	}

	minioEndpoint := strings.TrimPrefix(strings.TrimPrefix(endpoint, "http://"), "https://")
	client, err := minio.New(minioEndpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(str(cfg, "access_key"), str(cfg, "secret_key"), ""),
		Secure: strings.HasPrefix(endpoint, "https://"),
		Region: str(cfg, "region"),
	})
	if err != nil {
		return fmt.Errorf("create s3 client for endpoint %q: %w", endpoint, err)
	}
	exists, err := client.BucketExists(ctx, bucket)
	if err != nil {
		return fmt.Errorf("check s3 bucket %q at %s: %w", bucket, endpoint, err)
	}
	result.Targets = append(result.Targets, targetMetadata{
		Kind:     "s3",
		Location: endpoint + "/" + bucket,
		Prefix:   prefix,
		Format:   format,
		Exists:   exists,
		Writable: exists,
	})
	if !exists {
		result.Warnings = append(result.Warnings, fmt.Sprintf("s3 bucket %q does not exist; sink.Open may try to create it, but production should pre-create buckets and permissions", bucket))
	} else {
		result.Warnings = append(result.Warnings, "s3 context verified bucket visibility; PutObject permission is still proven by preflight/smoke writes")
	}
	if prefix == "" {
		result.Warnings = append(result.Warnings, "sink.config.prefix is empty; use a pipeline-specific prefix to separate replay output")
	}
	return nil
}

func checkWritableDirectory(ctx context.Context, dir string) (bool, bool, error) {
	if err := ctx.Err(); err != nil {
		return false, false, err
	}
	info, statErr := os.Stat(dir)
	exists := statErr == nil
	if statErr != nil && !os.IsNotExist(statErr) {
		return false, false, statErr
	}
	if exists && !info.IsDir() {
		return true, false, fmt.Errorf("path exists but is not a directory")
	}
	if err := os.MkdirAll(dir, 0755); err != nil {
		return exists, false, err
	}
	tmp, err := os.CreateTemp(dir, ".openetl-context-*")
	if err != nil {
		return exists, false, err
	}
	name := tmp.Name()
	if _, err := tmp.WriteString("ok"); err != nil {
		_ = tmp.Close()
		_ = os.Remove(name)
		return exists, false, err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(name)
		return exists, false, err
	}
	if err := os.Remove(name); err != nil {
		return exists, false, err
	}
	return exists, true, nil
}

func introspectKafkaConnection(cfg map[string]any, targetTopic string, result *connectionIntrospection) error {
	brokers := stringSlice(cfg["brokers"])
	if len(brokers) == 0 {
		brokers = []string{"localhost:9092"}
	}
	adminConfig := sarama.NewConfig()
	adminConfig.Version = sarama.V1_1_0_0
	adminConfig.ApiVersionsRequest = false
	adminConfig.Net.DialTimeout = 2 * time.Second
	adminConfig.Net.ReadTimeout = 2 * time.Second
	adminConfig.Net.WriteTimeout = 2 * time.Second
	admin, err := sarama.NewClusterAdmin(brokers, adminConfig)
	if err != nil {
		return err
	}
	defer admin.Close()
	topics, err := admin.ListTopics()
	if err != nil {
		return err
	}
	names := make([]string, 0, len(topics))
	for name := range topics {
		names = append(names, name)
	}
	sort.Strings(names)
	limitedNames := names
	if len(limitedNames) > 100 {
		limitedNames = limitedNames[:100]
	}
	described, _ := admin.DescribeTopics(limitedNames)
	partitionByTopic := map[string][]partitionMetadata{}
	for _, topic := range described {
		for _, p := range topic.Partitions {
			partitionByTopic[topic.Name] = append(partitionByTopic[topic.Name], partitionMetadata{ID: p.ID, Leader: p.Leader})
		}
	}
	for _, name := range limitedNames {
		if len(result.Topics) >= 100 {
			break
		}
		meta := topicMetadata{Name: name, Partitions: partitionByTopic[name]}
		result.Topics = append(result.Topics, meta)
	}
	addKafkaTargetTopicWarning(targetTopic, result)
	return nil
}

func addKafkaTargetTopicWarning(targetTopic string, result *connectionIntrospection) {
	targetTopic = strings.TrimSpace(targetTopic)
	if targetTopic == "" || result == nil {
		return
	}
	for _, topic := range result.Topics {
		if topic.Name == targetTopic {
			return
		}
	}
	result.Warnings = append(result.Warnings, fmt.Sprintf("target topic %q was not found in broker metadata", targetTopic))
	result.Topics = append(result.Topics, topicMetadata{Name: targetTopic})
}

func mysqlColumns(ctx context.Context, db *sql.DB, database, table string) ([]columnMetadata, []string, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT column_name, column_type, is_nullable, column_key
		FROM information_schema.columns
		WHERE table_schema = ? AND table_name = ?
		ORDER BY ordinal_position`, database, stripSchema(table))
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	var cols []columnMetadata
	var pk []string
	for rows.Next() {
		var name, typ, nullable, key string
		if err := rows.Scan(&name, &typ, &nullable, &key); err != nil {
			return nil, nil, err
		}
		cols = append(cols, columnMetadata{Name: name, DataType: typ, Nullable: strings.EqualFold(nullable, "YES")})
		if key == "PRI" {
			pk = append(pk, name)
		}
	}
	return cols, pk, rows.Err()
}

func postgresColumns(ctx context.Context, db *sql.DB, fallbackSchema, table string) ([]columnMetadata, []string, error) {
	schemaName, tableName := splitSchema(fallbackSchema, table)
	rows, err := db.QueryContext(ctx, `
		SELECT c.column_name, c.data_type, c.is_nullable,
		       CASE WHEN kcu.column_name IS NULL THEN false ELSE true END AS is_pk
		FROM information_schema.columns c
		LEFT JOIN information_schema.table_constraints tc
		  ON tc.table_schema = c.table_schema AND tc.table_name = c.table_name AND tc.constraint_type = 'PRIMARY KEY'
		LEFT JOIN information_schema.key_column_usage kcu
		  ON kcu.constraint_name = tc.constraint_name AND kcu.table_schema = tc.table_schema AND kcu.table_name = tc.table_name AND kcu.column_name = c.column_name
		WHERE c.table_schema = $1 AND c.table_name = $2
		ORDER BY c.ordinal_position`, schemaName, tableName)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	var cols []columnMetadata
	var pk []string
	for rows.Next() {
		var name, typ, nullable string
		var isPK bool
		if err := rows.Scan(&name, &typ, &nullable, &isPK); err != nil {
			return nil, nil, err
		}
		cols = append(cols, columnMetadata{Name: name, DataType: typ, Nullable: strings.EqualFold(nullable, "YES")})
		if isPK {
			pk = append(pk, name)
		}
	}
	return cols, pk, rows.Err()
}

func clickHouseColumns(ctx context.Context, db *sql.DB, database, table string) ([]columnMetadata, []string, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT name, type, is_in_primary_key
		FROM system.columns
		WHERE database = ? AND table = ?
		ORDER BY position`, database, stripSchema(table))
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	var cols []columnMetadata
	var pk []string
	for rows.Next() {
		var name, typ string
		var isPK any
		if err := rows.Scan(&name, &typ, &isPK); err != nil {
			return nil, nil, err
		}
		cols = append(cols, columnMetadata{Name: name, DataType: typ, Nullable: strings.Contains(strings.ToLower(typ), "nullable")})
		if isTruthyClickHouseValue(isPK) {
			pk = append(pk, name)
		}
	}
	return cols, pk, rows.Err()
}

func sampleSQLTable(ctx context.Context, db *sql.DB, dialect, table string) ([]map[string]any, error) {
	if !safeDBIdent(table) {
		return nil, nil
	}
	query := fmt.Sprintf("SELECT * FROM %s LIMIT 5", quoteTableName(dialect, table))
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var sample []map[string]any
	for rows.Next() {
		values := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range values {
			ptrs[i] = &values[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		data := map[string]any{}
		for i, col := range cols {
			data[col] = normalizeSQLValue(values[i])
		}
		sample = append(sample, map[string]any{"operation": "INSERT", "data": data})
	}
	return sample, rows.Err()
}

func querySingleColumn(ctx context.Context, db *sql.DB, query string, args ...any) ([]string, error) {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func schemaFromSamples(sample []map[string]any) []columnMetadata {
	seen := map[string]columnMetadata{}
	for _, rec := range sample {
		data, _ := rec["data"].(map[string]any)
		for k, v := range data {
			if _, ok := seen[k]; !ok {
				seen[k] = columnMetadata{Name: k, DataType: inferredType(v), Nullable: v == nil}
			}
		}
	}
	names := make([]string, 0, len(seen))
	for name := range seen {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]columnMetadata, 0, len(names))
	for _, name := range names {
		out = append(out, seen[name])
	}
	return out
}

var safeDBIdentPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$`)

func safeDBIdent(s string) bool { return safeDBIdentPattern.MatchString(s) }

func stripSchema(table string) string {
	if _, t := splitSchema("", table); t != "" {
		return t
	}
	return table
}

func splitSchema(fallback, table string) (string, string) {
	if idx := strings.LastIndex(table, "."); idx > 0 && idx < len(table)-1 {
		return table[:idx], table[idx+1:]
	}
	return fallback, table
}

func quoteTableName(dialect, table string) string {
	parts := strings.Split(table, ".")
	quote := "`"
	if dialect == "postgres" {
		quote = `"`
	}
	for i, part := range parts {
		parts[i] = quote + part + quote
	}
	return strings.Join(parts, ".")
}

func normalizeSQLValue(v any) any {
	switch vv := v.(type) {
	case []byte:
		return string(vv)
	case time.Time:
		return vv.Format(time.RFC3339Nano)
	default:
		return vv
	}
}

func upsertTableMetadata(list []tableMetadata, item tableMetadata) []tableMetadata {
	for i := range list {
		if list[i].Name == item.Name && (item.Schema == "" || list[i].Schema == item.Schema) {
			list[i] = item
			return list
		}
	}
	return append(list, item)
}

func inferredType(v any) string {
	switch v.(type) {
	case bool:
		return "bool"
	case float32, float64:
		return "float"
	case int, int32, int64, uint, uint32, uint64:
		return "int"
	case map[string]any:
		return "object"
	case []any:
		return "array"
	default:
		return "string"
	}
}

func str(cfg map[string]any, key string) string {
	if cfg == nil {
		return ""
	}
	if v, ok := cfg[key].(string); ok {
		return v
	}
	return ""
}

func strDefault(cfg map[string]any, key, fallback string) string {
	if v := str(cfg, key); v != "" {
		return v
	}
	return fallback
}

func intDefault(cfg map[string]any, key string, fallback int) int {
	if cfg == nil {
		return fallback
	}
	switch v := cfg[key].(type) {
	case int:
		return v
	case int64:
		return int(v)
	case float64:
		return int(v)
	case string:
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func boolDefault(cfg map[string]any, key string, fallback bool) bool {
	if cfg == nil {
		return fallback
	}
	if v, ok := cfg[key].(bool); ok {
		return v
	}
	return fallback
}

func stringSlice(v any) []string {
	switch vv := v.(type) {
	case []string:
		return vv
	case []any:
		var out []string
		for _, item := range vv {
			if s, ok := item.(string); ok && s != "" {
				out = append(out, s)
			}
		}
		return out
	case string:
		trimmed := strings.TrimSpace(vv)
		if trimmed == "" {
			return nil
		}
		// Connection updates can carry a string-array field as a JSON string
		// (for example `["broker:9092"]` after an API round trip). Keep
		// introspection consistent with source runtime and pipeline preflight.
		if strings.HasPrefix(trimmed, "[") {
			var decoded []string
			if err := json.Unmarshal([]byte(trimmed), &decoded); err == nil {
				out := make([]string, 0, len(decoded))
				for _, item := range decoded {
					if item = strings.TrimSpace(item); item != "" {
						out = append(out, item)
					}
				}
				return out
			}
		}
		return []string{trimmed}
	default:
		return nil
	}
}

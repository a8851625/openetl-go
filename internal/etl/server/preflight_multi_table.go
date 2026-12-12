package server

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/pipeline"
	"github.com/a8851625/openetl-go/internal/etl/registry"
	"github.com/a8851625/openetl-go/internal/etl/source"
)

// PreflightTableResult describes one real source/target pair. Passed is never
// inferred from an empty dynamic sink schema or a successful connection ping.
type PreflightTableResult struct {
	SourceTable   string                       `json:"source_table"`
	TargetTable   string                       `json:"target_table,omitempty"`
	PrimaryKeys   []string                     `json:"primary_keys,omitempty"`
	SinkKeys      []string                     `json:"sink_keys,omitempty"`
	Snapshot      source.SnapshotTableCoverage `json:"snapshot"`
	VersionMode   string                       `json:"version_mode"`
	VersionColumn string                       `json:"version_column"`
	DeleteColumn  string                       `json:"delete_column"`
	Status        string                       `json:"status"`        // passed | warning | blocked | unknown
	SchemaStatus  string                       `json:"schema_status"` // compatible | auto_create | incompatible | unknown
	Issues        []PreflightIssue             `json:"issues,omitempty"`
	FieldIssues   []PreflightFieldIssue        `json:"field_issues,omitempty"`
	DDLPreview    *PreflightDDLPreview         `json:"ddl_preview,omitempty"`
}

type multiTablePreflightSource struct {
	Schema   mysqlPreflightTableSchema
	Snapshot source.SnapshotTableCoverage
	Issues   []PreflightIssue
}

var describeMultiTablePreflightSources = readMultiTablePreflightSources
var buildMultiTablePreflightSink = registry.BuildSink

func (s *Server) checkMultiTablePreflight(ctx context.Context, spec *pipeline.Spec, result *PreflightResult) bool {
	if spec == nil || !(strings.EqualFold(spec.Source.Type, "mysql_snapshot_cdc") || strings.EqualFold(spec.Source.Type, "mysql_cdc")) ||
		!strings.EqualFold(spec.Sink.Type, "clickhouse") || !isMySQLMultiTableSource(spec) {
		return false
	}
	probeCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	sources, err := describeMultiTablePreflightSources(probeCtx, spec)
	if err != nil {
		// Even when discovery is unavailable, retain the explicit selected-table
		// context. It must not disappear behind a single global failure.
		tables, _ := configuredMySQLSourceTables(spec)
		for _, table := range tables {
			database, name := mysqlPreflightTableTarget(stringField(spec.Source.Config, "database", ""), table)
			sources = append(sources, multiTablePreflightSource{Schema: mysqlPreflightTableSchema{Database: database, Table: name}, Issues: []PreflightIssue{{
				Level: "error", Check: "source-table-describe", Message: err.Error(), Remediation: "verify source connectivity and SELECT privileges for every selected table",
			}}})
		}
		if len(sources) == 0 {
			result.Passed = false
			result.Issues = append(result.Issues, PreflightIssue{Level: "error", Check: "source-table-describe", Message: err.Error(), Remediation: "verify source tables and connectivity"})
		}
	}
	_, wildcard := configuredMySQLSourceTables(spec)
	for _, src := range sources {
		row := PreflightTableResult{
			SourceTable: src.Schema.qualifiedName(), Snapshot: src.Snapshot,
			PrimaryKeys:   append([]string(nil), src.Snapshot.Key...),
			VersionMode:   stringField(spec.Sink.Config, "version_mode", "source_order"),
			VersionColumn: stringField(spec.Sink.Config, "version_column", "_version"),
			DeleteColumn:  stringField(spec.Sink.Config, "delete_column", "_is_deleted"),
			Status:        "unknown", SchemaStatus: "unknown", Issues: append([]PreflightIssue(nil), src.Issues...),
		}
		row.Snapshot.Table = row.SourceTable
		target, mappingKnown := multiTableClickHouseTarget(spec, src.Schema)
		if mappingKnown {
			row.TargetTable = stringField(spec.Sink.Config, "database", "") + "." + target
		}
		row.SinkKeys = stringSliceField(spec.Sink.Config, "pk_columns")
		if sinkDerivesPKFromMetadata(spec) {
			row.SinkKeys = append([]string(nil), row.PrimaryKeys...)
		}
		if len(src.Schema.Columns) > 0 {
			if strings.EqualFold(spec.Source.Type, "mysql_snapshot_cdc") && src.Snapshot.Kind == "none" {
				level := "error"
				if wildcard || boolField(spec.Source.Config, "skip_no_pk_tables", false) {
					level = "warning"
				}
				row.Issues = append(row.Issues, PreflightIssue{Level: level, Check: "snapshot-table-key", Message: "historical rows will not be snapshotted: no usable snapshot key", Remediation: "configure a real stable per-table key before requiring snapshot coverage"})
			}
			if src.Snapshot.Kind == "row_hash" {
				row.Issues = append(row.Issues, PreflightIssue{Level: "warning", Check: "snapshot-row-hash", Message: "content-hash snapshot keys do not prove stable CDC UPDATE/DELETE identity", Remediation: "review the documented keyless-table boundary; use a real business key for mutable synchronization"})
			}
			if len(row.SinkKeys) == 0 {
				row.Issues = append(row.Issues, PreflightIssue{Level: "error", Check: "table-business-key", Message: "no business key is available for this target", Remediation: "use a source primary key and metadata keys, or configure the complete stable sink key"})
			}
			for _, key := range row.SinkKeys {
				if src.Snapshot.Kind == "row_hash" && key == source.SnapshotRowHashColumn {
					continue // runtime-synthesized snapshot key; advanced CDC boundary remains unknown
				}
				if !mysqlPreflightTableHasColumn(src.Schema, key) {
					row.Issues = append(row.Issues, PreflightIssue{Level: "error", Check: "table-business-key", Message: fmt.Sprintf("business key %q is not a source column", key), Remediation: "use this table's actual key columns"})
				}
				for _, column := range src.Schema.Columns {
					if column.Name == key && column.Nullable {
						row.Issues = append(row.Issues, PreflightIssue{Level: "error", Check: "table-business-key", Message: fmt.Sprintf("business key %q is nullable", key), Remediation: "use a complete non-null stable key for replacement and delete identity"})
					}
				}
			}
			var primary []string
			for _, column := range src.Schema.Columns {
				if column.Primary {
					primary = append(primary, column.Name)
				}
			}
			knownUnique := len(primary) > 0 && len(primary) == len(row.SinkKeys)
			for _, key := range primary {
				knownUnique = knownUnique && containsStringFold(row.SinkKeys, key)
			}
			if len(row.SinkKeys) > 0 && !knownUnique {
				row.Issues = append(row.Issues, PreflightIssue{Level: "warning", Check: "table-key-uniqueness-unknown", Message: "the configured business key differs from the source PRIMARY KEY; uniqueness is unverified", Remediation: "verify uniqueness/stability, or use this table's complete source primary key"})
			}
		}
		if !mappingKnown || len(spec.Transforms) != 0 || spec.TableMapping != nil || wildcard || src.Snapshot.Kind == "row_hash" {
			row.Issues = append(row.Issues, PreflightIssue{Level: "warning", Check: "table-schema-unknown", Message: "this advanced routing/transform/snapshot shape is outside direct explicit-table schema validation", Remediation: "verify every post-transform target schema and identity; a warning is not a certified table"})
		} else if len(src.Schema.Columns) > 0 && len(row.SinkKeys) > 0 {
			s.checkMultiTableTarget(probeCtx, spec, src.Schema, target, &row)
		}
		result.Tables = append(result.Tables, row)
	}
	// Collisions are detected on the actual sink resolution, before any start.
	byTarget := map[string][]int{}
	for i, row := range result.Tables {
		if row.TargetTable != "" {
			byTarget[row.TargetTable] = append(byTarget[row.TargetTable], i)
		}
	}
	for target, indices := range byTarget {
		if len(indices) < 2 || len(spec.Transforms) > 0 { // transforms may explicitly filter/normalize
			continue
		}
		for _, i := range indices {
			result.Tables[i].Issues = append(result.Tables[i].Issues, PreflightIssue{Level: "error", Check: "table-target-collision", Message: fmt.Sprintf("%d selected tables resolve to the same target %s", len(indices), target), Remediation: "use distinct per-table targets or split the pipeline"})
		}
	}
	for i := range result.Tables {
		row := &result.Tables[i]
		if row.SchemaStatus == "compatible" || row.SchemaStatus == "auto_create" {
			row.Status = "passed"
		}
		for _, issue := range row.Issues {
			if issue.Level == "error" {
				row.Status = "blocked"
				result.Passed = false
			} else if row.Status == "passed" {
				row.Status = "warning"
			}
			global := issue
			global.Message = row.SourceTable + ": " + global.Message
			result.Issues = append(result.Issues, global)
		}
		result.FieldIssues = append(result.FieldIssues, row.FieldIssues...)
	}
	return true
}

// Mirrors TableMappingProcessor followed by ClickHouse resolveTable. Ambiguous
// glob-rule maps and unrecognized placeholders stay unknown instead of guessing.
func multiTableClickHouseTarget(spec *pipeline.Spec, table mysqlPreflightTableSchema) (string, bool) {
	name := table.Table
	if spec.TableMapping != nil {
		if len(spec.TableMapping.Rules) > 1 {
			return "", false // map iteration cannot certify overlapping runtime rules
		}
		name = spec.TableMapping.MapTableWithDB(table.Database, name)
	}
	template := stringField(spec.Sink.Config, "table_template", "")
	if template != "" {
		name = strings.ReplaceAll(strings.ReplaceAll(template, "{db}", table.Database), "{table}", name)
	} else if fixed := stringField(spec.Sink.Config, "table", ""); fixed != "" {
		name = fixed
	}
	return name, name != "" && !strings.ContainsAny(name, "{}.")
}

func (s *Server) checkMultiTableTarget(ctx context.Context, spec *pipeline.Spec, table mysqlPreflightTableSchema, target string, row *PreflightTableResult) {
	probeSpec := *spec
	probeSpec.Sink.Config = make(map[string]any, len(spec.Sink.Config))
	for key, value := range spec.Sink.Config {
		probeSpec.Sink.Config[key] = value
	}
	probeSpec.Sink.Config["table"] = target
	delete(probeSpec.Sink.Config, "table_template")
	probeSpec.Sink.Config["pk_columns"] = row.SinkKeys
	probeSpec.Sink.Config["pk_columns_from_metadata"] = false
	probeSpec.Sink.Config["optimize_interval_sec"] = 0 // preflight is read-only
	schema := core.SchemaInfo{}
	for _, column := range table.Columns {
		schema.Columns = append(schema.Columns, column.ColumnInfo)
	}
	row.DDLPreview = buildPreflightDDLPreview(&probeSpec, schema)
	sink, err := buildMultiTablePreflightSink(spec.Sink.Type, probeSpec.Sink.Config)
	if err != nil {
		row.Issues = append(row.Issues, PreflightIssue{Level: "error", Check: "sink-config", Message: err.Error(), Remediation: "fix the sink configuration"})
		return
	}
	defer sink.Close()
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := sink.Open(probeCtx); err != nil {
		row.Issues = append(row.Issues, PreflightIssue{Level: "warning", Check: "sink-reachable", Message: err.Error(), Remediation: "restore target connectivity and rerun preflight; this table remains unknown"})
		return
	}
	if validator, ok := sink.(core.TargetContractValidator); ok {
		if err := validator.ValidateTargetContract(probeCtx); err != nil {
			row.SchemaStatus = "incompatible"
			row.Issues = append(row.Issues, PreflightIssue{Level: "error", Check: "sink-target-contract", Message: err.Error(), Remediation: "migrate the target to the documented source-order engine/version/delete contract"})
			return
		}
	}
	validator, ok := sink.(core.SchemaValidator)
	if !ok {
		row.Issues = append(row.Issues, PreflightIssue{Level: "warning", Check: "table-schema-unknown", Message: "target schema validator is unavailable", Remediation: "verify the target manually"})
		return
	}
	partial := &PreflightResult{Passed: true}
	validatePreflightSchema(probeCtx, &probeSpec, validator, schema, partial)
	row.Issues = append(row.Issues, partial.Issues...)
	row.FieldIssues = append(row.FieldIssues, partial.FieldIssues...)
	if !partial.Passed {
		row.SchemaStatus = "incompatible"
		return
	}
	contract, ok := sink.(interface {
		ValidatePreflightTable(context.Context, []string) (bool, error)
	})
	if !ok {
		row.Issues = append(row.Issues, PreflightIssue{Level: "warning", Check: "table-contract-unknown", Message: "target business-key/permission validation is unavailable", Remediation: "verify ORDER BY and write/create grants before starting"})
		return
	}
	exists, err := contract.ValidatePreflightTable(probeCtx, row.SinkKeys)
	if err != nil {
		var unverified interface{ PreflightUnverified() bool }
		if errors.As(err, &unverified) && unverified.PreflightUnverified() {
			row.Issues = append(row.Issues, PreflightIssue{Level: "warning", Check: "table-permissions-unknown", Message: err.Error(), Remediation: "verify effective write/create grants and rerun preflight; table permissions remain unverified"})
			return
		}
		row.SchemaStatus = "incompatible"
		row.Issues = append(row.Issues, PreflightIssue{Level: "error", Check: "table-target-key-permissions", Message: err.Error(), Remediation: "align target ORDER BY with the complete business key and grant INSERT/CREATE TABLE as needed"})
		return
	}
	row.SchemaStatus = "compatible"
	if !exists {
		row.SchemaStatus = "auto_create"
	}
}

func readMultiTablePreflightSources(ctx context.Context, spec *pipeline.Spec) ([]multiTablePreflightSource, error) {
	cfg := spec.Source.Config
	database := stringField(cfg, "database", "")
	dsn := fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?timeout=5s&readTimeout=5s", stringField(cfg, "user", ""), stringField(cfg, "password", ""), stringField(cfg, "host", ""), intField(cfg, "port", 3306), database)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	if err := db.PingContext(ctx); err != nil {
		return nil, err
	}
	return readMultiTablePreflightSourcesDB(ctx, db, spec)
}

func readMultiTablePreflightSourcesDB(ctx context.Context, db *sql.DB, spec *pipeline.Spec) ([]multiTablePreflightSource, error) {
	tables, wildcard := configuredMySQLSourceTables(spec)
	database := stringField(spec.Source.Config, "database", "")
	if wildcard {
		rows, err := db.QueryContext(ctx, "SELECT table_name FROM information_schema.tables WHERE table_schema = ? AND table_type = 'BASE TABLE' ORDER BY table_name", database)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				rows.Close()
				return nil, err
			}
			if !containsStringFold(tables, name) {
				tables = append(tables, name)
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
	}
	if len(tables) == 0 {
		return nil, fmt.Errorf("no source tables resolved")
	}
	var result []multiTablePreflightSource
	for _, configured := range tables {
		dbName, name := mysqlPreflightTableTarget(database, configured)
		item := multiTablePreflightSource{Schema: mysqlPreflightTableSchema{Database: dbName, Table: name}, Snapshot: source.SnapshotTableCoverage{Table: configured, Kind: "unknown"}}
		// Runtime snapshot table names are unqualified within source.database.
		// Do not certify a qualified override that its cursor cannot resolve.
		if dbName != database || configured != name {
			item.Issues = append(item.Issues, PreflightIssue{Level: "warning", Check: "source-table-scope-unknown", Message: "qualified snapshot tables are outside this direct-table profile", Remediation: "use unqualified tables in the selected source database"})
			result = append(result, item)
			continue
		}
		rows, err := db.QueryContext(ctx, "SELECT column_name, column_type, is_nullable, column_key FROM information_schema.columns WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position", dbName, name)
		if err == nil {
			for rows.Next() {
				var col mysqlPreflightColumn
				var nullable, primary string
				if err = rows.Scan(&col.Name, &col.DataType, &nullable, &primary); err != nil {
					break
				}
				col.Nullable = strings.EqualFold(nullable, "YES")
				col.Primary = primary == "PRI"
				item.Schema.Columns = append(item.Schema.Columns, col)
			}
			if err == nil {
				err = rows.Err()
			}
			rows.Close()
		}
		if err == nil && len(item.Schema.Columns) == 0 {
			err = fmt.Errorf("table is missing or schema is not readable")
		}
		if err == nil {
			// Metadata visibility alone does not prove SELECT permission.
			read, readErr := db.QueryContext(ctx, "SELECT * FROM "+mysqlPreflightQuote(dbName)+"."+mysqlPreflightQuote(name)+" LIMIT 0")
			if readErr != nil {
				err = readErr
			} else {
				read.Close()
			}
		}
		if err != nil {
			item.Issues = append(item.Issues, PreflightIssue{Level: "error", Check: "source-table-read", Message: err.Error(), Remediation: "verify table existence and SELECT privileges for this selected table"})
		} else if strings.EqualFold(spec.Source.Type, "mysql_cdc") {
			// CDC has no snapshot cursor. Derive identity from the actual source
			// key without imposing snapshot key/SELECT traversal semantics.
			item.Snapshot.Kind = "none"
			for _, column := range item.Schema.Columns {
				if column.Primary {
					item.Snapshot.Key = append(item.Snapshot.Key, column.Name)
				}
			}
		} else {
			coverage, keyErr := source.ProbeSnapshotCoverage(ctx, db, database, []string{name}, stringField(spec.Source.Config, "pk_column", "id"), stringMapField(spec.Source.Config, "pk_columns"), stringField(spec.Source.Config, "no_pk_snapshot", "skip"))
			if keyErr != nil {
				item.Issues = append(item.Issues, PreflightIssue{Level: "error", Check: "snapshot-table-key", Message: keyErr.Error(), Remediation: "fix this table's snapshot key configuration"})
			} else {
				item.Snapshot = coverage.Entries[0]
			}
		}
		result = append(result, item)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Schema.qualifiedName() < result[j].Schema.qualifiedName() })
	return result, nil
}

func mysqlPreflightQuote(name string) string { return "`" + strings.ReplaceAll(name, "`", "``") + "`" }

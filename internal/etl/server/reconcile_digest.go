package server

import (
	"context"
	"fmt"
	"math/big"
	"regexp"
	"strconv"
	"strings"

	"github.com/a8851625/openetl-go/internal/etl/pipeline"
)

const (
	reconcileScalarMethod   = "sha256-prefix64-sum/v1"
	reconcileScalarEncoding = "scalar-null-length-utf8-hex/v1"
	reconcileScalarRowHash  = "sha256/v1"
	reconcileInputAlias     = "_reconcile_rows"
)

type reconcileDigestPlan struct {
	encoded        string
	rowHash        string
	contribution   string
	numericColumns map[string]bool
}

func reconcileStrictCount(value string) (int64, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, fmt.Errorf("empty row count")
	}
	for _, c := range value {
		if c < '0' || c > '9' {
			return 0, fmt.Errorf("invalid nonnegative row count %q", value)
		}
	}
	count, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("row count outside supported int64 range: %w", err)
	}
	return count, nil
}

func reconcileSingleRow(rows [][]string, cells int) ([]string, error) {
	if len(rows) != 1 || len(rows[0]) != cells {
		return nil, fmt.Errorf("expected one result with %d fields", cells)
	}
	return rows[0], nil
}

func reconcileReadCount(ctx context.Context, side *reconcileSide, ref string) (int64, error) {
	rows, err := side.query(ctx, reconcileCountSQL(side.info.Dialect, ref), []string{"rows"})
	if err != nil {
		return 0, err
	}
	row, err := reconcileSingleRow(rows, 1)
	if err != nil {
		return 0, err
	}
	return reconcileStrictCount(row[0])
}

func reconcileReadDigest(ctx context.Context, side *reconcileSide, ref string, columns []string, expectedRows int64) (string, error) {
	rows, err := side.query(ctx, side.digestSQL(ref, columns), []string{"rows", "digest"})
	if err != nil {
		return "", err
	}
	row, err := reconcileSingleRow(rows, 2)
	if err != nil {
		return "", err
	}
	count, err := reconcileStrictCount(row[0])
	if err != nil {
		return "", err
	}
	if count != expectedRows {
		return "", fmt.Errorf("table changed during comparison; wait for writes to settle and retry")
	}
	digest := strings.TrimSpace(row[1])
	value, ok := new(big.Int).SetString(digest, 10)
	if !ok || (side.digestPlan != nil && value.Sign() < 0) {
		return "", fmt.Errorf("missing or invalid content digest")
	}
	return value.String(), nil
}

func reconcileBucketValues(row []string, buckets int) (int, int64, error) {
	if len(row) != 3 {
		return 0, 0, fmt.Errorf("expected bucket/count/digest")
	}
	bucket, err := reconcileStrictCount(row[0])
	if err != nil || bucket >= int64(buckets) {
		return 0, 0, fmt.Errorf("invalid bucket %q", row[0])
	}
	count, err := reconcileStrictCount(row[1])
	if err != nil {
		return 0, 0, err
	}
	if _, ok := new(big.Int).SetString(strings.TrimSpace(row[2]), 10); !ok {
		return 0, 0, fmt.Errorf("invalid bucket digest")
	}
	return int(bucket), count, nil
}

func reconcileMappedKey(key string, sourceColumns, targetColumns []string) string {
	for i, source := range sourceColumns {
		if strings.EqualFold(key, source) && i < len(targetColumns) {
			return targetColumns[i]
		}
	}
	return key
}

func reconcileLegacyMethod(dialect string) string {
	switch dialect {
	case reconcileDialectMySQL, reconcileDialectDoris:
		return "crc32-sum/v1"
	case reconcileDialectPostgres:
		return "postgres-hashtextextended0-sum/v1"
	case reconcileDialectClickHouse:
		return "clickhouse-siphash64-sum/v1"
	default:
		return "unknown"
	}
}

// A shared label is never enough: the cross-database method is built from
// both actual column types. Other pairs retain their same-method legacy path.
func reconcileSelectDigest(ctx context.Context, src, tgt *reconcileSide, sourceMeta, targetMeta []columnMetadata, sourceColumns, targetColumns []string) (method, encoding, rowMethod, unsupported string, err error) {
	if src.info.Dialect == reconcileDialectMySQL && tgt.info.Dialect == reconcileDialectClickHouse {
		var needsUTC bool
		src.digestPlan, tgt.digestPlan, needsUTC, unsupported = reconcileScalarPlans(sourceMeta, targetMeta, sourceColumns, targetColumns)
		if unsupported != "" {
			return
		}
		if needsUTC {
			var rows [][]string
			rows, err = tgt.query(ctx, "SELECT timezone() AS timezone", []string{"timezone"})
			if err != nil {
				return
			}
			var row []string
			row, err = reconcileSingleRow(rows, 1)
			if err != nil {
				return
			}
			if row[0] != "UTC" && row[0] != "Etc/UTC" {
				unsupported = "DateTime columns without an explicit UTC timezone require a UTC ClickHouse server for this scalar comparison"
				return
			}
		}
		return reconcileScalarMethod, reconcileScalarEncoding, reconcileScalarRowHash, "", nil
	}
	left, right := reconcileLegacyMethod(src.info.Dialect), reconcileLegacyMethod(tgt.info.Dialect)
	if left == "unknown" || left != right {
		return "", "", "", fmt.Sprintf("content comparison is unsupported: source method %s and target method %s have no shared encoding; deep:false compares row counts only", left, right), nil
	}
	return left, "legacy-text-null-marker/v1", strings.TrimSuffix(left, "-sum/v1") + "/v1", "", nil
}

var (
	reconcileMySQLInteger  = regexp.MustCompile(`^(tinyint|smallint|mediumint|int|integer|bigint)(\([0-9]+\))?( unsigned)?$`)
	reconcileCHInteger     = regexp.MustCompile(`^(u?int)(8|16|32|64)$`)
	reconcileMySQLString   = regexp.MustCompile(`^(varchar\([0-9]+\)|tinytext|text|mediumtext|longtext)$`)
	reconcileDecimal       = regexp.MustCompile(`^decimal\(([0-9]+),([0-9]+)\)$`)
	reconcileMySQLDateTime = regexp.MustCompile(`^datetime(?:\(([0-6])\))?$`)
	reconcileCHDateTime    = regexp.MustCompile(`^datetime(?:64\(([0-6])(?:,'([^']+)')?\)|\('([^']+)'\))?$`)
)

func reconcileBareType(typ string) string {
	typ = strings.ToLower(strings.ReplaceAll(strings.TrimSpace(typ), " ", ""))
	for i := 0; i < 4; i++ {
		changed := false
		for _, prefix := range []string{"nullable(", "lowcardinality("} {
			if strings.HasPrefix(typ, prefix) && strings.HasSuffix(typ, ")") {
				typ = typ[len(prefix) : len(typ)-1]
				changed = true
			}
		}
		if !changed {
			break
		}
	}
	return typ
}

func reconcileDecimalScale(typ string) (precision, scale int, ok bool) {
	m := reconcileDecimal.FindStringSubmatch(typ)
	if m == nil {
		return
	}
	precision, _ = strconv.Atoi(m[1])
	scale, _ = strconv.Atoi(m[2])
	ok = precision > 0 && precision <= 38 && scale >= 0 && scale <= 18 && scale <= precision
	return
}

func reconcileScalarPlans(sourceMeta, targetMeta []columnMetadata, sourceColumns, targetColumns []string) (*reconcileDigestPlan, *reconcileDigestPlan, bool, string) {
	metadata := func(cols []columnMetadata) map[string]columnMetadata {
		out := make(map[string]columnMetadata, len(cols))
		for _, col := range cols {
			out[col.Name] = col
		}
		return out
	}
	left, right := metadata(sourceMeta), metadata(targetMeta)
	sourceParts, targetParts := []string{}, []string{}
	sourcePlan := &reconcileDigestPlan{numericColumns: map[string]bool{}}
	targetPlan := &reconcileDigestPlan{numericColumns: map[string]bool{}}
	needsUTC := false
	for i, sourceName := range sourceColumns {
		if i >= len(targetColumns) {
			return nil, nil, false, "column projections do not align"
		}
		targetName := targetColumns[i]
		src, tgt := left[sourceName], right[targetName]
		// Preserve the word separating MySQL's integer and unsigned marker.
		sourceType := strings.ToLower(strings.TrimSpace(src.DataType))
		targetType := reconcileBareType(tgt.DataType)
		kind, scale := "", 0
		sourcePrecision, sourceScale, sourceDecimal := reconcileDecimalScale(reconcileBareType(sourceType))
		targetPrecision, targetScale, targetDecimal := reconcileDecimalScale(targetType)
		sourceTime := reconcileMySQLDateTime.FindStringSubmatch(reconcileBareType(sourceType))
		targetTime := reconcileCHDateTime.FindStringSubmatch(targetType)
		switch {
		case reconcileMySQLInteger.MatchString(sourceType) && reconcileCHInteger.MatchString(targetType):
			kind = "integer"
			sourcePlan.numericColumns[sourceName], targetPlan.numericColumns[targetName] = true, true
		case reconcileMySQLString.MatchString(reconcileBareType(sourceType)) && targetType == "string":
			kind = "string"
		case sourceDecimal && targetDecimal && sourceScale == targetScale && sourcePrecision <= targetPrecision:
			kind, scale = "decimal", sourceScale
		case sourceType == "date" && targetType == "date":
			kind = "date"
		case sourceTime != nil && targetTime != nil:
			sp, _ := strconv.Atoi(sourceTime[1])
			tp, _ := strconv.Atoi(targetTime[1])
			if tp < sp {
				return nil, nil, false, fmt.Sprintf("column %s: target datetime precision is lower than source", sourceName)
			}
			zone := targetTime[2] + targetTime[3]
			if zone != "" && zone != "utc" && zone != "etc/utc" {
				return nil, nil, false, fmt.Sprintf("column %s: datetime timezone %s is unsupported; this method supports UTC", sourceName, zone)
			}
			needsUTC = needsUTC || zone == ""
			kind = "datetime"
		default:
			return nil, nil, false, fmt.Sprintf("column %s: scalar content comparison does not support MySQL %s -> ClickHouse %s; use deep:false for counts only", sourceName, src.DataType, tgt.DataType)
		}
		sourceParts = append(sourceParts, reconcileScalarField(reconcileDialectMySQL, sourceName, kind, scale))
		targetParts = append(targetParts, reconcileScalarField(reconcileDialectClickHouse, targetName, kind, scale))
	}
	sourcePlan.encoded = "CONCAT(" + strings.Join(sourceParts, ",") + ")"
	targetPlan.encoded = "concat(" + strings.Join(targetParts, ",") + ")"
	sourcePlan.rowHash = "SHA2(" + sourcePlan.encoded + ",256)"
	targetPlan.rowHash = "lower(hex(SHA256(" + targetPlan.encoded + ")))"
	sourcePlan.contribution = "CAST(CONV(SUBSTRING(" + sourcePlan.rowHash + ",1,16),16,10) AS DECIMAL(65,0))"
	targetPlan.contribution = "toDecimal256(reinterpretAsUInt64(reverse(substring(SHA256(" + targetPlan.encoded + "),1,8))),0)"
	return sourcePlan, targetPlan, needsUTC, ""
}

func reconcileQualifiedColumn(dialect, name string) string {
	return reconcileQuoteIdent(dialect, reconcileInputAlias) + "." + reconcileQuoteIdent(dialect, name)
}

func reconcileScalarField(dialect, name, kind string, scale int) string {
	col := reconcileQualifiedColumn(dialect, name)
	if dialect == reconcileDialectMySQL {
		text := "CAST(" + col + " AS CHAR CHARACTER SET utf8mb4)"
		if kind == "date" {
			text = "DATE_FORMAT(" + col + ",'%Y-%m-%d')"
		}
		if kind == "datetime" {
			text = "DATE_FORMAT(" + col + ",'%Y-%m-%d %H:%i:%s.%f')"
		}
		return "IF(" + col + " IS NULL,'N;',CONCAT('V',OCTET_LENGTH(" + text + "),':',HEX(" + text + "),';'))"
	}
	text := "toString(" + col + ")"
	if kind == "decimal" {
		text = fmt.Sprintf("toDecimalString(%s,%d)", col, scale)
	}
	if kind == "datetime" {
		text = "formatDateTime(toDateTime64(" + col + ",6),'%Y-%m-%d %H:%i:%s.%f','UTC')"
	}
	text = "ifNull(" + text + ",'')"
	return "if(isNull(" + col + "),'N;',concat('V',toString(length(" + text + ")),':',hex(" + text + "),';'))"
}

func (s *reconcileSide) digestSQL(ref string, columns []string) string {
	if s.digestPlan == nil {
		return reconcileDigestSQL(s.info.Dialect, ref, columns)
	}
	count, sum := "COUNT(*)", "COALESCE(SUM("+s.digestPlan.contribution+"),0)"
	if s.info.Dialect == reconcileDialectClickHouse {
		count, sum = "toString(COUNT(*))", "toString("+sum+")"
	}
	return fmt.Sprintf("SELECT %s AS %s,%s AS %s FROM %s AS %s", count, reconcileQuoteIdent(s.info.Dialect, "rows"), sum, reconcileQuoteIdent(s.info.Dialect, "digest"), ref, reconcileQuoteIdent(s.info.Dialect, reconcileInputAlias))
}

func (s *reconcileSide) numericBucket(key string, buckets int) string {
	col := reconcileQualifiedColumn(s.info.Dialect, key)
	mod := "MOD"
	if s.info.Dialect == reconcileDialectClickHouse {
		mod = "modulo"
	}
	return fmt.Sprintf("%s(%s(%s,%d)+%d,%d)", mod, mod, col, buckets, buckets, buckets)
}

func (s *reconcileSide) bucketSQL(ref string, columns []string, key string, buckets int) string {
	if s.digestPlan == nil {
		return reconcileBucketSQL(s.info.Dialect, ref, columns, key, buckets)
	}
	bucket := s.numericBucket(key, buckets)
	return "SELECT " + bucket + " AS " + reconcileQuoteIdent(s.info.Dialect, "bucket") + "," + strings.TrimPrefix(s.digestSQL(ref, columns), "SELECT ") + " GROUP BY " + bucket + " ORDER BY 1"
}

func (s *reconcileSide) rowSQL(ref string, columns []string, key string, buckets, bucket, limit int) string {
	if s.digestPlan == nil {
		return reconcileRowSQL(s.info.Dialect, ref, columns, key, buckets, bucket, limit)
	}
	keyExpr := "CAST(" + reconcileQualifiedColumn(s.info.Dialect, key) + " AS CHAR CHARACTER SET utf8mb4)"
	if s.info.Dialect == reconcileDialectClickHouse {
		keyExpr = "toString(" + reconcileQualifiedColumn(s.info.Dialect, key) + ")"
	}
	query := fmt.Sprintf("SELECT %s AS %s,%s AS %s FROM %s AS %s", keyExpr, reconcileQuoteIdent(s.info.Dialect, "key"), s.digestPlan.rowHash, reconcileQuoteIdent(s.info.Dialect, "digest"), ref, reconcileQuoteIdent(s.info.Dialect, reconcileInputAlias))
	if bucket >= 0 && buckets > 1 {
		query += fmt.Sprintf(" WHERE %s=%d", s.numericBucket(key, buckets), bucket)
	}
	return fmt.Sprintf("%s ORDER BY 1 LIMIT %d", query, limit)
}

// The same read-only view is used by counts, digests, buckets and samples.
// Disabling PREWHERE prevents a tombstone from being filtered before FINAL.
func reconcileClickHouseCurrentRef(ctx context.Context, side *reconcileSide, spec *pipeline.Spec, targetTable, ref string, columns []columnMetadata) (string, string, error) {
	version := strDefault(spec.Sink.Config, "version_column", "_version")
	deleted := strDefault(spec.Sink.Config, "delete_column", "_is_deleted")
	meta := map[string]string{}
	for _, col := range columns {
		meta[col.Name] = strings.TrimSpace(col.DataType)
	}
	if version == deleted || meta[version] != "UInt64" || meta[deleted] != "UInt8" {
		return "", "target current-state comparison requires distinct UInt64 version and UInt8 tombstone columns matching the source_order contract", nil
	}
	database, table := side.info.Database, targetTable
	if i := strings.LastIndex(targetTable, "."); i > 0 {
		database, table = targetTable[:i], targetTable[i+1:]
	}
	query := fmt.Sprintf("SELECT engine AS engine,engine_full AS engine_full FROM system.tables WHERE database='%s' AND name='%s'", quoteClickHouseString(database), quoteClickHouseString(table))
	rows, err := side.query(ctx, query, []string{"engine", "engine_full"})
	if err != nil {
		return "", "", err
	}
	row, err := reconcileSingleRow(rows, 2)
	if err != nil {
		return "", "", err
	}
	if row[0] != "ReplacingMergeTree" && row[0] != "ReplicatedReplacingMergeTree" {
		return "", "target current-state comparison requires ReplacingMergeTree(version, tombstone)", nil
	}
	args := reconcileEngineArguments(row[1])
	if len(args) < 2 || strings.Trim(strings.TrimSpace(args[len(args)-2]), "`\"'") != version || strings.Trim(strings.TrimSpace(args[len(args)-1]), "`\"'") != deleted {
		return "", "target engine arguments do not match the configured version/tombstone contract", nil
	}
	return "(SELECT * FROM " + ref + " FINAL WHERE " + reconcileQuoteIdent(side.info.Dialect, deleted) + "=0 SETTINGS optimize_move_to_prewhere=0)", "", nil
}

// Parse only the engine argument list, stopping before ORDER BY/SETTINGS.
func reconcileEngineArguments(definition string) []string {
	open := strings.IndexByte(definition, '(')
	if open < 0 {
		return nil
	}
	input := definition[open+1:]
	start, depth := 0, 0
	quote := byte(0)
	args := []string{}
	for i := 0; i < len(input); i++ {
		c := input[i]
		if quote != 0 {
			if c == '\\' {
				i++
				continue
			}
			if c == quote {
				quote = 0
			}
			continue
		}
		switch c {
		case '\'', '"', '`':
			quote = c
		case '(':
			depth++
		case ')':
			if depth == 0 {
				return append(args, strings.TrimSpace(input[start:i]))
			}
			depth--
		case ',':
			if depth == 0 {
				args = append(args, strings.TrimSpace(input[start:i]))
				start = i + 1
			}
		}
	}
	return nil
}

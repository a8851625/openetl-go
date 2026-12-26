package server

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

// checkMySQLTableSelect is a read-only privilege probe. Metadata visibility and
// a connection ping do not prove that the snapshot/batch reader can SELECT.
func checkMySQLTableSelect(ctx context.Context, db *sql.DB, database, table, field string, result *PreflightResult, columns ...string) bool {
	projection := "*"
	if len(columns) > 0 {
		quoted := make([]string, 0, len(columns))
		for _, column := range columns {
			quoted = append(quoted, mysqlPreflightQuote(column))
		}
		projection = strings.Join(quoted, ", ")
	}
	rows, err := db.QueryContext(ctx, "SELECT "+projection+" FROM "+mysqlPreflightQuote(database)+"."+mysqlPreflightQuote(table)+" LIMIT 0")
	if err == nil {
		err = rows.Err()
		if closeErr := rows.Close(); err == nil {
			err = closeErr
		}
	}
	if err == nil {
		return true
	}
	// Driver errors can contain credentials, URLs, SQL or business values. The
	// object location and actionable next step are sufficient for this check.
	message := fmt.Sprintf("cannot SELECT source table %s.%s; read permission or table availability could not be confirmed", database, table)
	action := "ask the connection owner to verify SELECT on this table for the effective account; correct the selected database/table or connection, then check again"
	result.Passed = false
	result.Issues = append(result.Issues, PreflightIssue{Level: "error", Check: "source-table-select", Message: message, Remediation: action})
	result.FieldIssues = append(result.FieldIssues, PreflightFieldIssue{Level: "error", Check: "source-table-select", Field: field, Message: message, Remediation: action})
	return false
}

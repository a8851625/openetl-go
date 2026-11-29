package source

import (
	"fmt"
	"regexp"
)

// MySQL table configuration contains literal names (or "*"), not regexes.
// Canal matches regexes by substring, so both identifiers and their boundaries
// must be explicit: selecting orders must not include orders_archive.
func mysqlTablePatterns(database string, tables []string) []string {
	if len(tables) == 0 {
		tables = []string{"*"}
	}
	patterns := make([]string, 0, len(tables))
	for _, table := range tables {
		pattern := regexp.QuoteMeta(table)
		if table == "*" {
			pattern = ".*"
		}
		patterns = append(patterns, "^"+regexp.QuoteMeta(database)+`\.`+pattern+"$")
	}
	return patterns
}

type mysqlChangedTable struct {
	database string
	table    string
}

// Canal sends parsed OnTableChanged identifiers before OnDDL, but does not
// apply IncludeTableRegex to DDL. Use those identifiers rather than parsing SQL
// a second time. A mixed statement must block instead of applying unselected
// tables or silently dropping the selected table's schema change.
func mysqlDDLTarget(database string, tables []string, changed []mysqlChangedTable) (mysqlChangedTable, bool, error) {
	if len(changed) == 0 {
		return mysqlChangedTable{}, false, fmt.Errorf("MySQL DDL is missing parsed table context")
	}
	selected := 0
	var target mysqlChangedTable
	for _, change := range changed {
		if change.database != database {
			continue
		}
		matches := len(tables) == 0
		for _, table := range tables {
			if table == "*" || table == change.table {
				matches = true
				break
			}
		}
		if matches {
			if selected == 0 {
				target = change
			}
			selected++
		}
	}
	if selected != 0 && selected != len(changed) {
		return mysqlChangedTable{}, false, fmt.Errorf("MySQL DDL spans selected and unselected tables; split the statement to keep source table scope")
	}
	return target, selected > 0, nil
}

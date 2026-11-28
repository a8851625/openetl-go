package ddl

import (
	"fmt"
	"strings"

	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	_ "github.com/pingcap/tidb/pkg/parser/test_driver"
)

// Reuse the MySQL parser already supplied by go-mysql to read the column's
// options. Quoted defaults/comments containing "NOT NULL" are not constraints.
func mysqlAddedColumnNullable(stmt, column string) (bool, error) {
	node, err := parser.New().ParseOneStmt(stmt, "", "")
	if err != nil {
		return false, fmt.Errorf("parse MySQL ADD COLUMN nullability: %w", err)
	}
	alter, ok := node.(*ast.AlterTableStmt)
	if !ok || len(alter.Specs) != 1 || alter.Specs[0].Tp != ast.AlterTableAddColumns || len(alter.Specs[0].NewColumns) != 1 {
		return false, fmt.Errorf("ClickHouse translation requires a single MySQL ADD COLUMN; split the statement")
	}
	definition := alter.Specs[0].NewColumns[0]
	if !strings.EqualFold(definition.Name.Name.O, column) {
		return false, fmt.Errorf("MySQL ADD COLUMN name does not match the translated column")
	}
	for _, option := range definition.Options {
		switch option.Tp {
		case ast.ColumnOptionNotNull, ast.ColumnOptionPrimaryKey, ast.ColumnOptionAutoIncrement:
			return false, nil
		}
	}
	// MySQL scalar columns allow NULL unless an option makes them non-nullable.
	return true, nil
}

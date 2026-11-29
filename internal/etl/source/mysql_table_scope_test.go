package source

import (
	"regexp"
	"testing"

	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
)

func TestMySQLTableSelectionUsesCompleteLiteralIdentifiers(t *testing.T) {
	for _, tc := range []struct {
		name     string
		database string
		tables   []string
		included []string
		excluded []string
	}{
		{"single", "shop", []string{"orders"}, []string{"shop.orders"}, []string{"shop.orders_archive", "shop.preorders", "other.shop.orders", "shop.orders.extra", "shopXorders"}},
		{"multiple", "shop", []string{"orders", "items"}, []string{"shop.orders", "shop.items"}, []string{"shop.items_old", "other.orders"}},
		{"literal punctuation", "shop+v1", []string{"order.s"}, []string{"shop+v1.order.s"}, []string{"shopv1.order.s", "shop+v1.orderXs", "shop+v1.order.s_old"}},
		{"wildcard", "shop+v1", []string{"*"}, []string{"shop+v1.orders", "shop+v1.items"}, []string{"other.orders", "other.shop+v1.orders", "shopv1.orders"}},
		{"empty CDC selection stays within database", "shop", nil, []string{"shop.orders"}, []string{"other.orders", "other.shop.orders"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := &MySQLCDCSource{database: tc.database, tables: tc.tables}
			patterns := source.canalConfig().IncludeTableRegex
			matches := func(identifier string) bool {
				for _, pattern := range patterns {
					if regexp.MustCompile(pattern).MatchString(identifier) {
						return true
					}
				}
				return false
			}
			for _, identifier := range tc.included {
				if !matches(identifier) {
					t.Errorf("selected table %q was excluded", identifier)
				}
			}
			for _, identifier := range tc.excluded {
				if matches(identifier) {
					t.Errorf("unselected table %q was included", identifier)
				}
			}
		})
	}
}

type mysqlDDLHandler interface {
	OnTableChanged(*replication.EventHeader, string, string) error
	OnDDL(*replication.EventHeader, mysql.Position, *replication.QueryEvent) error
}

func TestMySQLDDLSelectionKeepsParsedTableScope(t *testing.T) {
	for _, kind := range []string{"mysql_cdc", "mysql_snapshot_cdc"} {
		t.Run(kind, func(t *testing.T) {
			records := make(chan core.Record, 4)
			var handler mysqlDDLHandler
			var readPosition func() uint32
			if kind == "mysql_cdc" {
				reader := &mysqlCDCRecordReader{
					source:  &MySQLCDCSource{name: "scoped", database: "shop", tables: []string{"orders"}},
					records: records, done: make(chan struct{}), lastPos: 10,
				}
				handler = &mysqlCDCHandler{reader: reader}
				readPosition = func() uint32 { return reader.lastPos }
			} else {
				reader := &snapshotCDCReader{
					source:  &MySQLSnapshotCDCSource{name: "scoped", database: "shop", table: "orders"},
					records: records, done: make(chan struct{}), pos: 10,
				}
				handler = &snapshotCDCHandler{reader: reader}
				readPosition = func() uint32 { return reader.pos }
			}
			ddl := func(position uint32, sql string, tables ...mysqlChangedTable) error {
				t.Helper()
				for _, table := range tables {
					if err := handler.OnTableChanged(nil, table.database, table.table); err != nil {
						t.Fatalf("OnTableChanged: %v", err)
					}
				}
				return handler.OnDDL(nil, mysql.Position{Name: "mysql-bin.000007", Pos: position}, &replication.QueryEvent{Schema: []byte("shop"), Query: []byte(sql)})
			}

			// LIKE mentions the selected table, but only the new table changes.
			if err := ddl(20, "CREATE TABLE shop.orders_archive LIKE shop.orders", mysqlChangedTable{"shop", "orders_archive"}); err != nil {
				t.Fatal(err)
			}
			if len(records) != 0 || readPosition() != 20 {
				t.Fatal("unselected DDL was delivered or stopped read-position progress")
			}
			if err := ddl(30, "ALTER TABLE other.orders ADD value INT", mysqlChangedTable{"other", "orders"}); err != nil || len(records) != 0 {
				t.Fatalf("foreign database DDL: records=%d error=%v", len(records), err)
			}

			sql := "/* migration */ ALTER TABLE `shop`.`orders` ADD `value` INT"
			if err := ddl(40, sql, mysqlChangedTable{"shop", "orders"}); err != nil {
				t.Fatal(err)
			}
			if len(records) != 1 {
				t.Fatalf("selected DDL records=%d, want 1", len(records))
			}
			record := <-records
			if record.Operation != core.OpDDL || record.Metadata.DDL != sql || record.Metadata.Database != "shop" || record.Metadata.Table != "orders" || record.Metadata.BinlogFile != "mysql-bin.000007" || record.Metadata.BinlogPos != 40 || record.Metadata.SourceType != kind {
				t.Fatalf("selected DDL lost its original contract: %+v", record)
			}
			if err := ddl(50, "DROP TABLE shop.orders, shop.orders_archive", mysqlChangedTable{"shop", "orders"}, mysqlChangedTable{"shop", "orders_archive"}); err == nil {
				t.Fatal("mixed selected/unselected DDL must block")
			}
			if len(records) != 0 || readPosition() != 40 {
				t.Fatal("blocked mixed DDL was delivered or advanced the read position")
			}
			// Every callback consumes only its own parsed table context.
			if err := ddl(60, "ALTER TABLE shop.orders_archive ADD value INT", mysqlChangedTable{"shop", "orders_archive"}); err != nil || len(records) != 0 {
				t.Fatalf("stale selected-table context leaked: %v", err)
			}
			if err := ddl(70, "ALTER TABLE shop.orders ADD other INT"); err == nil || len(records) != 0 || readPosition() != 60 {
				t.Fatal("missing parsed table context must block without reusing an earlier table")
			}
		})
	}
}

func TestMySQLWildcardDDLSelectionStillExcludesOtherDatabases(t *testing.T) {
	for _, tables := range [][]string{nil, {"*"}, {"orders", "items"}} {
		selected := []mysqlChangedTable{{"shop", "orders"}, {"shop", "items"}}
		_, emit, err := mysqlDDLTarget("shop", tables, selected)
		if err != nil || !emit {
			t.Fatalf("all selected tables should retain DDL: emit=%v err=%v", emit, err)
		}
		_, emit, err = mysqlDDLTarget("shop", tables, []mysqlChangedTable{{"other", "orders"}})
		if err != nil || emit {
			t.Fatalf("foreign database DDL should be excluded: emit=%v err=%v", emit, err)
		}
	}
}

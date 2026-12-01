package sink

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestClickHousePreflightTableChecksKeyAndGrantsReadOnly(t *testing.T) {
	for _, tc := range []struct {
		name, sorting, wantError string
		exists, insert, create   bool
	}{
		{"existing", "tuple(tenant_id, id)", "", true, true, false},
		{"wrong key", "id", "ORDER BY", true, true, false},
		{"missing insert", "tenant_id, id", "missing INSERT", true, false, false},
		{"new", "", "", false, true, true},
		{"missing create", "", "missing CREATE TABLE", false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			s, err := NewClickHouseSink(map[string]any{"database": "analytics", "table": "orders", "protocol": "http", "auto_create": true})
			if err != nil {
				t.Fatal(err)
			}
			s.httpConn = db
			query := mock.ExpectQuery("SELECT sorting_key FROM system.tables").WithArgs("analytics", "orders")
			if tc.exists {
				query.WillReturnRows(sqlmock.NewRows([]string{"sorting_key"}).AddRow(tc.sorting))
			} else {
				query.WillReturnError(sql.ErrNoRows)
			}
			if tc.wantError != "ORDER BY" {
				mock.ExpectQuery("SELECT arrayJoin").WillReturnRows(sqlmock.NewRows([]string{"role"}))
				grants := sqlmock.NewRows([]string{"grants"})
				if tc.insert {
					grants.AddRow("GRANT INSERT ON analytics.orders TO etl")
				}
				if tc.create {
					grants.AddRow("GRANT CREATE ON analytics.* TO etl")
				}
				mock.ExpectQuery("SHOW GRANTS").WillReturnRows(grants)
			}
			exists, err := s.ValidatePreflightTable(context.Background(), []string{"tenant_id", "id"})
			if exists != tc.exists || (tc.wantError == "" && err != nil) || (tc.wantError != "" && (err == nil || !strings.Contains(err.Error(), tc.wantError))) {
				t.Fatalf("exists=%v err=%v", exists, err)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestClickHousePreflightGrantsRespectScopeRolesAndPartialRevokes(t *testing.T) {
	for _, tc := range []struct {
		name           string
		entities       [][]string
		allowed, known bool
	}{
		{"all", [][]string{{"GRANT SELECT, INSERT, CREATE ON *.* TO etl"}}, true, true},
		{"quoted", [][]string{{"GRANT INSERT ON `analytics`.`orders` TO etl"}}, true, true},
		{"different table", [][]string{{"GRANT INSERT ON analytics.users TO etl"}}, false, true},
		{"partial revoke", [][]string{{"GRANT INSERT ON analytics.* TO etl", "REVOKE INSERT ON analytics.orders FROM etl"}}, false, true},
		{"role union", [][]string{{"GRANT INSERT ON analytics.* TO etl", "REVOKE INSERT ON analytics.orders FROM etl"}, {"GRANT INSERT ON analytics.orders TO writer_role"}}, true, true},
		{"column grants unknown", [][]string{{"GRANT INSERT(id, note) ON analytics.orders TO etl"}}, false, false},
		{"prefix wildcard unknown", [][]string{{"GRANT INSERT ON analytics.orders* TO etl"}}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			allowed, known := clickHousePreflightGrantAllowed(tc.entities, "INSERT", "analytics", "orders")
			if allowed != tc.allowed || known != tc.known {
				t.Fatalf("allowed=%v known=%v", allowed, known)
			}
		})
	}
}

func TestClickHousePreflightSortingKeyRejectsExpressionsAndExtraDimensions(t *testing.T) {
	for _, sorting := range []string{"toUInt64(id)", "id, status", "tuple()", "other_id"} {
		if clickHouseSortingKeyMatches(sorting, []string{"id"}) {
			t.Fatalf("accepted %q", sorting)
		}
	}
}

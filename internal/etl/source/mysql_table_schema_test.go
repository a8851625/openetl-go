package source

import (
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestMySQLTableSetSchemaKeepsSourceTablesAndNullabilitySeparate(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, table := range []string{"orders", "users"} {
		nullable := "YES"
		if table == "users" {
			nullable = "NO"
		}
		mock.ExpectQuery("SELECT column_name, column_type, is_nullable").WithArgs("business", table).
			WillReturnRows(sqlmock.NewRows([]string{"column_name", "column_type", "is_nullable"}).
				AddRow("id", "bigint", "NO").AddRow("note", "varchar(64)", nullable))
	}
	schema, err := describeMySQLTableSetSchema(t.Context(), db, "business", []string{"orders", "users", "orders"})
	if err != nil {
		t.Fatal(err)
	}
	if len(schema.Columns) != 0 || len(schema.TableSchemas) != 2 {
		t.Fatalf("heterogeneous tables must not become a flat schema: %+v", schema)
	}
	if !schema.TableSchemas["business.orders"][1].Nullable || schema.TableSchemas["business.users"][1].Nullable {
		t.Fatalf("source nullability was mixed between tables: %+v", schema)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestMySQLTableSetSchemaDoesNotPublishPartialOrWildcardMetadata(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	unknown, err := describeMySQLTableSetSchema(t.Context(), db, "business", []string{"orders", "*"})
	if err != nil || len(unknown.TableSchemas) != 0 {
		t.Fatalf("wildcards must keep the existing unknown schema boundary: %+v, %v", unknown, err)
	}
	mock.ExpectQuery("SELECT column_name, column_type, is_nullable").WithArgs("business", "orders").
		WillReturnRows(sqlmock.NewRows([]string{"column_name", "column_type", "is_nullable"}).AddRow("id", "bigint", "NO"))
	mock.ExpectQuery("SELECT column_name, column_type, is_nullable").WithArgs("business", "missing").
		WillReturnRows(sqlmock.NewRows([]string{"column_name", "column_type", "is_nullable"}))
	partial, err := describeMySQLTableSetSchema(t.Context(), db, "business", []string{"orders", "missing"})
	if err == nil || !strings.Contains(err.Error(), "missing") || len(partial.TableSchemas) != 0 {
		t.Fatalf("partial source schema cannot masquerade as complete: %+v, %v", partial, err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

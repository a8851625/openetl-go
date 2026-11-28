package server

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestMySQLTablePickerGetsActualSchemaAndOrderedKeys(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tables := []tableMetadata{{Database: "app", Name: "orders"}, {Database: "app", Name: "keyless"}}
	mock.ExpectQuery("SELECT table_name,column_name,column_type,is_nullable").WithArgs("app", "orders", "keyless").
		WillReturnRows(sqlmock.NewRows([]string{"table_name", "column_name", "column_type", "is_nullable"}).
			AddRow("orders", "order_no", "bigint", "NO").AddRow("orders", "tenant_id", "bigint", "NO").
			AddRow("orders", "note", "varchar(100)", "YES").AddRow("keyless", "value", "varchar(100)", "YES"))
	// Index order differs from column order; the identity contract needs it.
	mock.ExpectQuery("SELECT table_name,column_name FROM information_schema.statistics").WithArgs("app", "orders", "keyless").
		WillReturnRows(sqlmock.NewRows([]string{"table_name", "column_name"}).AddRow("orders", "tenant_id").AddRow("orders", "order_no"))
	if err := populateMySQLSourceTableMetadata(t.Context(), db, "app", tables); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(tables[0].PrimaryKey, []string{"tenant_id", "order_no"}) || len(tables[0].Columns) != 3 || !tables[0].Columns[2].Nullable {
		t.Fatalf("orders metadata = %+v", tables[0])
	}
	if len(tables[1].PrimaryKey) != 0 || len(tables[1].Columns) != 1 {
		t.Fatalf("keyless metadata = %+v", tables[1])
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestMySQLTablePickerDoesNotPublishPartialMetadataOnQueryFailure(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tables := []tableMetadata{{Name: "orders"}}
	mock.ExpectQuery("SELECT table_name,column_name,column_type,is_nullable").
		WillReturnRows(sqlmock.NewRows([]string{"table_name", "column_name", "column_type", "is_nullable"}).AddRow("orders", "id", "bigint", "NO"))
	mock.ExpectQuery("SELECT table_name,column_name FROM information_schema.statistics").
		WillReturnError(errors.New("metadata permission denied"))
	err = populateMySQLSourceTableMetadata(t.Context(), db, "app", tables)
	if err == nil || !strings.Contains(err.Error(), "metadata permission denied") {
		t.Fatalf("error = %v", err)
	}
	if len(tables[0].Columns) != 0 || len(tables[0].PrimaryKey) != 0 {
		t.Fatalf("partial schema was published: %+v", tables[0])
	}
}

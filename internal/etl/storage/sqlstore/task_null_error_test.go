package sqlstore_test

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/a8851625/openetl-go/internal/etl/storage"
	"github.com/a8851625/openetl-go/internal/etl/storage/sqlite"
)

// Existing MySQL rows receive SQL NULL when the optional TEXT last_error
// column is added. Reads must preserve the no-error model without rewriting
// that column or discarding a real historical error.
func TestTaskErrorNullCompatibility(t *testing.T) {
	store, err := sqlite.New(filepath.Join(t.TempDir(), "tasks.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	ctx := context.Background()
	if err := store.CreateTask(ctx, &storage.TaskAssignment{TaskID: "legacy", Pipeline: "p", Status: "pending"}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		value any
		want  string
	}{
		{"sql_null", nil, ""}, {"historical_error", "lease expired", "lease expired"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := store.DB().Exec("UPDATE task_assignments SET last_error=? WHERE task_id='legacy'", tc.value); err != nil {
				t.Fatal(err)
			}
			reads := map[string]func() ([]*storage.TaskAssignment, error){
				"get": func() ([]*storage.TaskAssignment, error) {
					row, err := store.GetTask(ctx, "legacy")
					return []*storage.TaskAssignment{row}, err
				},
				"pipeline_list": func() ([]*storage.TaskAssignment, error) { return store.ListTasks(ctx, "p") },
				"dispatch_list": func() ([]*storage.TaskAssignment, error) { return store.ListTasks(ctx, "") },
				"backup_page": func() ([]*storage.TaskAssignment, error) {
					page, err := store.ReadBackupPage(ctx, "task_assignments", nil, 10)
					if err != nil {
						return nil, err
					}
					var rows []*storage.TaskAssignment
					for _, row := range page {
						rows = append(rows, row.Value.(*storage.TaskAssignment))
					}
					return rows, nil
				},
			}
			for name, read := range reads {
				t.Run(name, func(t *testing.T) {
					rows, err := read()
					if err != nil {
						t.Fatal(err)
					}
					if len(rows) != 1 || rows[0] == nil || rows[0].TaskID != "legacy" || rows[0].LastError != tc.want {
						t.Fatalf("historical task changed: %+v", rows)
					}
				})
			}
			var raw sql.NullString
			if err := store.DB().QueryRow("SELECT last_error FROM task_assignments WHERE task_id='legacy'").Scan(&raw); err != nil {
				t.Fatal(err)
			}
			if raw.Valid != (tc.value != nil) || raw.String != tc.want {
				t.Fatalf("read rewrote SQL value: %+v", raw)
			}
		})
	}
}

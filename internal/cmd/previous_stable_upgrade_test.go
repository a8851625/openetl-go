package cmd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	_ "modernc.org/sqlite"
)

// Runs only with official old bytes and the preserved candidate from the ledger.
// The previous stable has no offline maintenance CLI: use its real runtime to
// initialize its own schema and preserve a physical PRE-upgrade rollback dump.
func TestPreviousStableUpgradeCLI(t *testing.T) {
	old, candidate := os.Getenv("BACKUP_PREVIOUS_STABLE_BINARY"), os.Getenv("BACKUP_CLI_BINARY")
	if old == "" {
		t.Skip("requires official v0.2.9 bytes and preserved candidate")
	}
	if candidate == "" {
		t.Fatal("candidate executable required")
	}
	dir := t.TempDir()
	backend := os.Getenv("BACKUP_CLI_BACKEND")
	config := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(config, []byte("etl:\n  enabled: true\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, binary := range []string{old, candidate} {
		body, err := os.ReadFile(binary)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("executable %s sha256=%x", filepath.Base(binary), sha256.Sum256(body))
	}
	cleanEnv := func(dsn string) []string {
		var env []string
		for _, value := range os.Environ() {
			if !strings.HasPrefix(value, "ETL_") {
				env = append(env, value)
			}
		}
		if dsn != "" {
			env = append(env, "ETL_STORAGE_DSN="+dsn)
		}
		return env
	}
	args := func(data, dsn string) []string {
		result := []string{"--config", config, "--storage", backend, "--data-dir", data, "--plugins-dir", filepath.Join(data, "plugins")}
		if dsn != "" {
			result = append(result, "--storage-dsn", dsn)
		}
		return result
	}
	oldRuntime := func(data, dsn string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Join(data, "specs"), 0700); err != nil {
			t.Fatal(err)
		}
		port := func() string {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			value := strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)
			if err := listener.Close(); err != nil {
				t.Fatal(err)
			}
			return value
		}
		apiPort := port()
		command := exec.Command(old, append(args(data, dsn), "--specs-dir", filepath.Join(data, "specs"), "--host", "127.0.0.1", "--port", port(), "--etl-api-host", "127.0.0.1", "--etl-api-port", apiPort)...)
		command.Dir, command.Env = dir, cleanEnv(dsn)
		log, err := os.CreateTemp(dir, "old-runtime-*.log")
		if err != nil {
			t.Fatal(err)
		}
		defer log.Close()
		command.Stdout, command.Stderr = log, log
		if err := command.Start(); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- command.Wait() }()
		defer func() {
			_ = command.Process.Signal(os.Interrupt)
			select {
			case err := <-done:
				if err != nil {
					body, _ := os.ReadFile(log.Name())
					t.Errorf("old runtime exit: %v\n%s", err, body)
				}
			case <-time.After(10 * time.Second):
				_ = command.Process.Kill()
				<-done
				t.Error("old runtime did not stop within 10s")
			}
		}()
		client := &http.Client{Timeout: time.Second}
		deadline := time.Now().Add(45 * time.Second)
		for time.Now().Before(deadline) {
			response, err := client.Get("http://127.0.0.1:" + apiPort + "/api/v2/pipelines")
			if err == nil {
				body, readErr := io.ReadAll(response.Body)
				response.Body.Close()
				if response.StatusCode == 200 && readErr == nil && json.Valid(body) {
					return
				}
			}
			select {
			case err := <-done:
				done <- err
				body, _ := os.ReadFile(log.Name())
				t.Fatalf("old runtime exited before API ready: %v\n%s", err, body)
			default:
			}
			time.Sleep(100 * time.Millisecond)
		}
		body, _ := os.ReadFile(log.Name())
		t.Fatalf("old runtime readiness timed out\n%s", body)
	}
	open := func(data, dsn string) *sql.DB {
		driver := "sqlite"
		if backend == "sqlite" {
			dsn = filepath.Join(data, "etl.db")
		} else if backend == "mysql" {
			driver = "mysql"
		} else {
			driver = "pgx"
		}
		db, err := sql.Open(driver, dsn)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Ping(); err != nil {
			t.Fatal(err)
		}
		return db
	}
	active, fresh, rollback := filepath.Join(dir, "active"), filepath.Join(dir, "fresh"), filepath.Join(dir, "rollback")
	dsn, restoreDSN, rollbackDSN := os.Getenv("BACKUP_CLI_DSN"), os.Getenv("BACKUP_CLI_RESTORE_DSN"), os.Getenv("BACKUP_CLI_ROLLBACK_DSN")
	if backend != "sqlite" && (dsn == "" || restoreDSN == "" || rollbackDSN == "") {
		t.Fatal("three owned databases required")
	}
	if backend != "sqlite" && !strings.Contains(dsn, "/openetl_previous_stable") {
		t.Fatal("previous stable requires its isolated owned database")
	}
	if err := os.MkdirAll(active, 0700); err != nil {
		t.Fatal(err)
	}
	emptyDB := open(active, dsn)
	var existing int
	schemaQuery := "SELECT COUNT(*) FROM sqlite_master WHERE type='table'"
	if backend == "mysql" {
		schemaQuery = "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE()"
	}
	if backend == "postgresql" {
		schemaQuery = "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='public'"
	}
	if err := emptyDB.QueryRow(schemaQuery).Scan(&existing); err != nil {
		t.Fatal(err)
	}
	if err := emptyDB.Close(); err != nil {
		t.Fatal(err)
	}
	if existing != 0 {
		t.Fatal("previous stable initialization requires an empty database")
	}
	oldRuntime(active, dsn)
	db := open(active, dsn)
	defer db.Close()
	// Snapshot every column of the actual old schema; new migration defaults are
	// excluded, while all old NULL/string/ID/position values remain comparable.
	tables := []string{"pipelines", "pipeline_versions", "checkpoints", "dead_letters", "audit_logs", "run_history", "workers", "task_assignments", "plugins", "connections", "settings"}
	columns := map[string][]string{}
	for _, table := range tables {
		rows, err := db.Query("SELECT * FROM " + table + " WHERE 1=0")
		if err != nil {
			t.Fatal(err)
		}
		columns[table], err = rows.Columns()
		rows.Close()
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range columns["pipelines"] {
		if name == "generation" || name == "desired_state" {
			t.Fatal("official old runtime did not produce the expected old pipeline schema")
		}
	}
	wasm := filepath.Join(active, "plugins", "parser.wasm")
	if err := os.MkdirAll(filepath.Dir(wasm), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(wasm, []byte("\x00asm\x01\x00\x00\x00"), 0600); err != nil {
		t.Fatal(err)
	}
	quote := func(value string) string { return "'" + strings.ReplaceAll(value, "'", "''") + "'" }
	input := filepath.Join(dir, "empty.jsonl")
	if err := os.WriteFile(input, nil, 0600); err != nil {
		t.Fatal(err)
	}
	spec := "name: stable-fixture\nsource:\n  type: file\n  config:\n    path: " + input + "\n    format: json\nsink:\n  type: file_sink\n  config:\n    output_dir: " + filepath.Join(dir, "output") + "\n    format: jsonl\nbatch_size: 1\n"
	record := `{"operation":"insert","data":{"id":1},"before":null,"metadata":{"source":"file","table":"fixture","timestamp":"2026-09-01T00:00:00Z"}}`
	recordHash := fmt.Sprintf("%x", sha256.Sum256([]byte(record)))
	queries := []string{
		"INSERT INTO pipelines (id,name,spec_yaml,status) VALUES ('stable-id','stable-fixture'," + quote(spec) + ",'stopped')",
		"INSERT INTO pipeline_versions (pipeline,version,spec_yaml) VALUES ('stable-id',7," + quote(spec) + ")",
		`INSERT INTO checkpoints (job_name,source,position,timestamp) VALUES ('stable-id','file','{"offset":42}',CURRENT_TIMESTAMP)`,
		"INSERT INTO dead_letters (job_name,record_json,error,error_class,attempt,record_hash,pipeline_version,dag_node) VALUES ('stable-id'," + quote(record) + ",'old failure','schema',2," + quote(recordHash) + ",7,'')",
		"INSERT INTO audit_logs (action,method,path,target,remote) VALUES ('fixture','POST','/fixture','stable-id','fixture')",
		"INSERT INTO run_history (job_name,status,started_at,finished_at,records_read,records_failed) VALUES ('stable-id','failed',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,99,4)",
		`INSERT INTO workers (id,host,port,last_heartbeat,labels) VALUES ('old-worker','127.0.0.1',1,CURRENT_TIMESTAMP,'{"zone":"fixture"}')`,
		`INSERT INTO task_assignments (task_id,pipeline,worker_id,status,assigned_at,started_at,finished_at,required_labels) VALUES ('old-task','stable-id','old-worker','pending',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,'{"zone":"fixture"}')`,
		"INSERT INTO plugins (name,kind,wasm_path,version,manifest_json,enabled) VALUES ('parser','transform'," + quote(wasm) + ",'1.0.0',''," + map[bool]string{true: "false", false: "0"}[backend == "postgresql"] + ")",
		`INSERT INTO connections (name,kind,type,config_json,last_status,last_error,last_tested_at) VALUES ('old-source','source','file','{"path":"fixture.jsonl"}','ok','',CURRENT_TIMESTAMP)`,
		"INSERT INTO settings (" + map[bool]string{true: "`key`", false: "key"}[backend == "mysql"] + ",value) VALUES ('fixture.setting','preserved')",
	}
	for _, query := range queries {
		if _, err := db.Exec(query); err != nil {
			t.Fatalf("old schema seed: %v\n%s", err, query)
		}
	}
	capture := func(db *sql.DB) map[string][][]any {
		result := map[string][][]any{}
		for _, table := range tables {
			var names []string
			for _, name := range columns[table] {
				if backend == "mysql" {
					names = append(names, "`"+name+"`")
				} else {
					names = append(names, `"`+name+`"`)
				}
			}
			rows, err := db.Query("SELECT " + strings.Join(names, ",") + " FROM " + table + " ORDER BY " + names[0])
			if err != nil {
				t.Fatal(err)
			}
			for rows.Next() {
				values, pointers := make([]any, len(names)), make([]any, len(names))
				for i := range values {
					pointers[i] = &values[i]
				}
				if err := rows.Scan(pointers...); err != nil {
					t.Fatal(err)
				}
				for i, value := range values {
					if body, ok := value.([]byte); ok {
						values[i] = string(body)
					}
					if stamp, ok := value.(time.Time); ok {
						values[i] = stamp.UTC()
					}
					// The Storage contract treats nil and empty label maps equally;
					// preserve nonempty selectors, regardless of JSON key ordering.
					if (table == "workers" && columns[table][i] == "labels") || (table == "task_assignments" && columns[table][i] == "required_labels") {
						labels := map[string]string{}
						if err := json.Unmarshal([]byte(fmt.Sprint(values[i])), &labels); err != nil {
							t.Fatal(err)
						}
						if labels == nil {
							labels = map[string]string{}
						}
						values[i] = labels
					}
					if table == "plugins" && columns[table][i] == "wasm_path" {
						body, err := os.ReadFile(fmt.Sprint(values[i]))
						if err != nil {
							t.Fatal(err)
						}
						values[i] = fmt.Sprintf("sha256:%x", sha256.Sum256(body))
					}
				}
				result[table] = append(result[table], values)
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			rows.Close()
		}
		return result
	}
	before := capture(db)
	encoded, _ := json.Marshal(before)
	t.Logf("previous stable complete inventory sha256=%x (11 tables)", sha256.Sum256(encoded))
	var dump []byte
	if backend == "sqlite" {
		if _, err := db.Exec("PRAGMA wal_checkpoint(TRUNCATE)"); err != nil {
			t.Fatal(err)
		}
		var err error
		dump, err = os.ReadFile(filepath.Join(active, "etl.db"))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(rollback, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(rollback, "etl.db"), dump, 0600); err != nil {
			t.Fatal(err)
		}
	} else {
		cli, container := os.Getenv("CONTAINER_CLI"), os.Getenv("BACKUP_CONTAINER")
		if cli == "" || container == "" {
			t.Fatal("owned container required")
		}
		var export, restore []string
		if backend == "mysql" {
			export = []string{"exec", container, "mysqldump", "-uroot", "-pbackup-drill-only", "--single-transaction", "openetl_previous_stable"}
			restore = []string{"exec", "-i", container, "mysql", "-uroot", "-pbackup-drill-only", "openetl_rollback"}
		} else {
			export = []string{"exec", "-e", "PGPASSWORD=backup-drill-only", container, "pg_dump", "-h127.0.0.1", "-Upostgres", "openetl_previous_stable"}
			restore = []string{"exec", "-i", "-e", "PGPASSWORD=backup-drill-only", container, "psql", "-h127.0.0.1", "-Upostgres", "-v", "ON_ERROR_STOP=1", "openetl_rollback"}
		}
		command := exec.Command(cli, export...)
		var err error
		dump, err = command.Output()
		if err != nil {
			t.Fatal(err)
		}
		command = exec.Command(cli, restore...)
		command.Stdin = bytes.NewReader(dump)
		if body, err := command.CombinedOutput(); err != nil {
			t.Fatalf("physical rollback restore: %v\n%s", err, body)
		}
	}
	t.Logf("PRE-upgrade physical rollback dump sha256=%x", sha256.Sum256(dump))
	run := func(data, dsn string, more ...string) {
		ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cancel()
		command := exec.CommandContext(ctx, candidate, append(args(data, dsn), more...)...)
		command.Env = cleanEnv(dsn)
		command.Dir = dir
		if body, err := command.CombinedOutput(); err != nil {
			t.Fatalf("candidate maintenance: %v\n%s", err, body)
		}
	}
	backupFile := filepath.Join(dir, "candidate-backup.json")
	run(active, dsn, "--backup-file", backupFile)
	run(active, dsn, "--backup-file", backupFile)
	if after := capture(db); !reflect.DeepEqual(before, after) {
		t.Fatalf("upgrade changed old inventory\nbefore=%v\nafter=%v", before, after)
	}
	restoreStarted := time.Now().UTC().Add(-time.Second)
	run(fresh, restoreDSN, "--restore-file", backupFile)
	restoreFinished := time.Now().UTC().Add(time.Second)
	freshDB := open(fresh, restoreDSN)
	defer freshDB.Close()
	afterRestore := capture(freshDB)
	// Settings exposes a key/value map, not historical update timestamps. An
	// explicit restore is a new SetSetting operation: require its bounded real
	// timestamp, then compare all persisted values against the old inventory.
	for column, name := range columns["settings"] {
		if name != "updated_at" {
			continue
		}
		if len(afterRestore["settings"]) != len(before["settings"]) {
			t.Fatal("restored settings count mismatch")
		}
		for index, row := range afterRestore["settings"] {
			stamp, ok := row[column].(time.Time)
			if !ok || stamp.Before(restoreStarted) || stamp.After(restoreFinished) {
				t.Fatal("restored setting timestamp is not the actual restore operation")
			}
			row[column] = before["settings"][index][column]
		}
	}
	if after := afterRestore; !reflect.DeepEqual(before, after) {
		t.Fatalf("isolated restore changed old inventory\nbefore=%v\nafter=%v", before, after)
	}
	rollbackDB := open(rollback, rollbackDSN)
	defer rollbackDB.Close()
	if after := capture(rollbackDB); !reflect.DeepEqual(before, after) {
		t.Fatal("physical PRE-upgrade rollback inventory mismatch")
	}
	oldRuntime(rollback, rollbackDSN)
	t.Log("official v0.2.9 schema initialization, candidate upgrade/reopen, isolated restore, old-byte physical rollback/API reopen PASS; no business pipeline execution or deployment RTO/RPO claimed")
}

//go:build integration

package server

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"net/http"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
)

// A real account with INSERT metadata visibility but no SELECT reproduces the
// gap; no sqlmock or fabricated HTTP outcome participates in this contract.
func TestPreRunChecksRealMySQLPermissionCorrection(t *testing.T) {
	host := os.Getenv("MYSQL_HOST")
	if host == "" {
		if os.Getenv("OPENETL_PRE_RUN_STRICT") == "1" {
			t.Fatal("MYSQL_HOST is required for real pre-run checks")
		}
		t.Skip("MYSQL_HOST is not set; real MySQL permissions were not tested")
	}
	port := os.Getenv("MYSQL_PORT")
	if port == "" {
		port = "3306"
	}
	cfg := mysql.NewConfig()
	cfg.User, cfg.Passwd = os.Getenv("MYSQL_USER"), os.Getenv("MYSQL_PASSWORD")
	if cfg.User == "" {
		cfg.User = "root"
	}
	cfg.Net, cfg.Addr = "tcp", net.JoinHostPort(host, port)
	cfg.DBName = os.Getenv("MYSQL_DATABASE")
	if cfg.DBName == "" {
		cfg.DBName = "dzh3136_go"
	}
	cfg.Timeout, cfg.ReadTimeout = 5*time.Second, 5*time.Second
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		t.Fatal("real MySQL fixture unavailable")
	}
	name := fmt.Sprintf("prerun_%d", time.Now().UnixNano())
	query := func(statement string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, statement); err != nil {
			t.Fatalf("fixture mutation failed: %T", err)
		}
	}
	query("CREATE TABLE " + mysqlPreflightQuote(name) + " (id INT PRIMARY KEY)")
	defer db.ExecContext(context.Background(), "DROP TABLE "+mysqlPreflightQuote(name))
	query("CREATE USER '" + name + "'@'%' IDENTIFIED BY 'pre_run_fixture_only'")
	defer db.ExecContext(context.Background(), "DROP USER '"+name+"'@'%'")
	target := mysqlPreflightQuote(cfg.DBName) + "." + mysqlPreflightQuote(name)
	query("GRANT INSERT ON " + target + " TO '" + name + "'@'%'")
	_, ts := newTestHTTPServer(t)
	defer ts.Close()
	portNumber, err := strconv.Atoi(port)
	if err != nil {
		t.Fatal(err)
	}
	spec := map[string]any{"name": name,
		"source": map[string]any{"type": "mysql_batch", "config": map[string]any{"host": host, "port": portNumber, "user": name, "password": "pre_run_fixture_only", "database": cfg.DBName, "table": name}},
		"sink":   map[string]any{"type": "file_sink", "config": map[string]any{"output_dir": t.TempDir(), "format": "jsonl"}}}
	validate := func(want int) map[string]any {
		t.Helper()
		status, body := pipelineContractRequest(t, ts.URL, http.MethodPost, "/api/v2/specs/validate", map[string]any{"spec": spec})
		if status != want {
			t.Fatalf("validate status=%d want=%d", status, want)
		}
		return body
	}
	body := validate(http.StatusBadRequest)
	issue := pipelineContractIssue(t, pipelineContractIssues(t, body), "source-table-select")
	if issue["remediation"] == "" {
		t.Fatal("permission failure has no correction step")
	}
	query("GRANT SELECT ON " + target + " TO '" + name + "'@'%'")
	validate(http.StatusOK)
	// Permissions can change after validation. Create must still check them.
	query("REVOKE SELECT ON " + target + " FROM '" + name + "'@'%'")
	payload := map[string]any{"spec": spec, "submission_key": uuid.NewString()}
	status, body := pipelineContractRequest(t, ts.URL, http.MethodPost, "/api/v2/pipelines", payload)
	if status != http.StatusBadRequest {
		t.Fatalf("stale check accepted: %d", status)
	}
	pipelineContractIssue(t, pipelineContractIssues(t, body), "source-table-select")
	query("GRANT SELECT ON " + target + " TO '" + name + "'@'%'")
	validate(http.StatusOK)
	status, body = pipelineContractRequest(t, ts.URL, http.MethodPost, "/api/v2/pipelines", payload)
	if status != http.StatusOK || body["id"] == "" {
		t.Fatalf("corrected submission status=%d", status)
	}
	id := body["id"]
	status, body = pipelineContractRequest(t, ts.URL, http.MethodPost, "/api/v2/pipelines", payload)
	if status != http.StatusOK || body["id"] != id {
		t.Fatal("retry did not retain submission receipt")
	}
}

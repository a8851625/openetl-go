//go:build integration

package source

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/google/uuid"
)

// Run only on an isolated MySQL fixture: this adjusts the fixture's binlog
// retention and purges its logs, but never resets the binlog lineage.
func TestMySQLSourceLogRetentionIntegration(t *testing.T) {
	if os.Getenv("OPENETL_RETENTION_ISOLATED_MYSQL") != "1" {
		t.Skip("OPENETL_RETENTION_ISOLATED_MYSQL=1 required for isolated log-retention fixture")
	}
	db, err := sql.Open("mysql", os.Getenv("MYSQL_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var version string
	var expiry int64
	var autoPurge bool
	if err := db.QueryRow("SELECT VERSION(),@@GLOBAL.binlog_expire_logs_seconds,@@GLOBAL.binlog_expire_logs_auto_purge").Scan(&version, &expiry, &autoPurge); err != nil {
		t.Fatal(err)
	}
	t.Logf("MySQL %s, original binlog_expire_logs_seconds=%d, auto_purge=%t", version, expiry, autoPurge)
	execSQL := func(query string) {
		t.Helper()
		if _, err := db.Exec(query); err != nil {
			t.Fatal(err)
		}
	}
	defer func() {
		if _, err := db.Exec(fmt.Sprintf("SET GLOBAL binlog_expire_logs_auto_purge=%t", autoPurge)); err != nil {
			t.Errorf("restore binlog auto-purge: %v", err)
		}
		if _, err := db.Exec(fmt.Sprintf("SET GLOBAL binlog_expire_logs_seconds=%d", expiry)); err != nil {
			t.Errorf("restore binlog TTL: %v", err)
		}
	}()
	execSQL("SET GLOBAL binlog_expire_logs_auto_purge=ON")
	execSQL("SET GLOBAL binlog_expire_logs_seconds=86400")
	table := "retention_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	execSQL("CREATE TABLE " + table + " (id BIGINT PRIMARY KEY, version BIGINT NOT NULL, value VARCHAR(100))")
	defer db.Exec("DROP TABLE " + table)
	logPosition := func() core.Checkpoint {
		t.Helper()
		var file, ignored string
		var pos uint32
		// MySQL 8.0 SHOW MASTER STATUS has exactly these five columns.
		if err := db.QueryRow("SHOW MASTER STATUS").Scan(&file, &pos, &ignored, &ignored, &ignored); err != nil {
			t.Fatal(err)
		}
		raw, _ := json.Marshal(mysqlCDCPosition{File: file, Pos: pos})
		return core.Checkpoint{Source: "mysql_cdc", Position: raw}
	}
	config := map[string]any{"host": os.Getenv("MYSQL_HOST"), "port": 3306, "user": os.Getenv("MYSQL_USER"),
		"password": os.Getenv("MYSQL_PASSWORD"), "database": os.Getenv("MYSQL_DATABASE"), "tables": []any{table},
		"cdc_on_binlog_purged": "fail"}
	if raw := os.Getenv("MYSQL_PORT"); raw != "" {
		port, err := strconv.Atoi(raw)
		if err != nil {
			t.Fatal(err)
		}
		config["port"] = port
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	var readerSequence int
	readFrom := func(cp core.Checkpoint) core.RecordReader {
		t.Helper()
		readerSequence++
		copyConfig := make(map[string]any)
		for key, value := range config {
			copyConfig[key] = value
		}
		copyConfig["server_id"] = 20000 + readerSequence
		src, err := NewMySQLCDCSource(copyConfig)
		if err != nil {
			t.Fatal(err)
		}
		reader, err := src.Open(ctx, &cp)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = reader.Close() })
		return reader
	}
	cp := logPosition()
	execSQL("INSERT INTO " + table + " VALUES (1,1,'v1-1')")
	reader := readFrom(cp)
	rec, err := reader.Read(ctx)
	if err != nil || fmt.Sprint(rec.Data["id"]) != "1" || fmt.Sprint(rec.Data["version"]) != "1" || rec.Data["value"] != "v1-1" {
		t.Fatalf("retained key/version/content: %+v %v", rec, err)
	}
	// CheckpointForRecord pins the ACKed row, not the reader's read-ahead.
	acked, err := reader.(core.RecordCheckpointer).CheckpointForRecord(ctx, rec)
	if err != nil {
		t.Fatal(err)
	}
	reader.Close()
	var inserts []string
	for id := 2; id <= 100; id++ {
		inserts = append(inserts, fmt.Sprintf("(%d,1,'v1-%d')", id, id))
	}
	execSQL("INSERT INTO " + table + " VALUES " + strings.Join(inserts, ","))
	execSQL("UPDATE " + table + " SET version=2,value='v2-2' WHERE id=2")
	execSQL("DELETE FROM " + table + " WHERE id=3")
	resumed := readFrom(acked)
	// Binlog checkpoints can precede the ACKed row's transaction. Accept
	// that row again without skipping any of the unacknowledged range.
	rec, err = resumed.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(rec.Data["id"]) == "1" {
		if fmt.Sprint(rec.Data["version"]) != "1" || rec.Data["value"] != "v1-1" || rec.Operation != core.OpInsert {
			t.Fatalf("ACKed replay changed key/version/content: %+v", rec)
		}
		t.Log("at-least-once restart repeated the ACKed id=1/version=1; all unacknowledged events remain required")
		rec, err = resumed.Read(ctx)
	}
	for id := 2; id <= 100; id++ {
		if err != nil || fmt.Sprint(rec.Data["id"]) != strconv.Itoa(id) || fmt.Sprint(rec.Data["version"]) != "1" || rec.Data["value"] != fmt.Sprintf("v1-%d", id) || rec.Operation != core.OpInsert {
			t.Fatalf("retained restart id=%d key/version/content: %+v %v", id, rec, err)
		}
		rec, err = resumed.Read(ctx)
	}
	if err != nil || fmt.Sprint(rec.Data["id"]) != "2" || fmt.Sprint(rec.Data["version"]) != "2" || rec.Data["value"] != "v2-2" || rec.Operation != core.OpUpdate {
		t.Fatalf("retained update key/version/content: %+v %v", rec, err)
	}
	rec, err = resumed.Read(ctx)
	if err != nil || fmt.Sprint(rec.Data["id"]) != "3" || fmt.Sprint(rec.Data["version"]) != "1" || rec.Operation != core.OpDelete {
		t.Fatalf("retained delete key/version: %+v %v", rec, err)
	}
	resumed.Close()
	t.Logf("retained restart: checkpoint=%s; 100 stable keys, unacknowledged inserts 2..100, id=2/version=2 update and id=3 delete recovered", acked.Position)

	for _, mode := range []string{"time-expiry", "forced-purge"} {
		t.Run(mode, func(t *testing.T) {
			execSQL("SET GLOBAL binlog_expire_logs_seconds=86400")
			execSQL("FLUSH BINARY LOGS")
			old := logPosition()
			var oldPos mysqlCDCPosition
			if err := json.Unmarshal(old.Position, &oldPos); err != nil {
				t.Fatal(err)
			}
			gapID := 101
			if mode == "forced-purge" {
				gapID = 102
			}
			execSQL(fmt.Sprintf("INSERT INTO %s VALUES (%d,1,'unacknowledged-%d')", table, gapID, gapID))
			// Close the checkpointed log before aging it: rotating an active log
			// updates its modification time, restarting MySQL's expiration age.
			execSQL("FLUSH BINARY LOGS")
			retainedLogs := func() []string {
				t.Helper()
				rows, err := db.Query("SHOW BINARY LOGS")
				if err != nil {
					t.Fatal(err)
				}
				defer rows.Close()
				var retained []string
				for rows.Next() {
					var file, encrypted string
					var size uint64
					if err := rows.Scan(&file, &size, &encrypted); err != nil {
						t.Fatal(err)
					}
					retained = append(retained, file)
				}
				if err := rows.Err(); err != nil {
					t.Fatal(err)
				}
				return retained
			}
			if mode == "time-expiry" {
				execSQL("SET GLOBAL binlog_expire_logs_seconds=1")
				var effective int64
				var enabled bool
				if err := db.QueryRow("SELECT @@GLOBAL.binlog_expire_logs_seconds,@@GLOBAL.binlog_expire_logs_auto_purge").Scan(&effective, &enabled); err != nil {
					t.Fatal(err)
				}
				if effective != 1 || !enabled {
					t.Fatalf("TTL fixture settings: seconds=%d auto_purge=%t", effective, enabled)
				}
				t.Logf("closed log=%s; effective TTL=%ds auto_purge=%t", oldPos.File, effective, enabled)
				// Expiration runs at rotation. Poll actual logs with a bounded
				// deadline; this branch never issues PURGE or resets lineage.
				deadline := time.Now().Add(20 * time.Second)
				for {
					time.Sleep(1100 * time.Millisecond)
					execSQL("FLUSH BINARY LOGS")
					if !slices.Contains(retainedLogs(), oldPos.File) {
						break
					}
					if time.Now().After(deadline) {
						t.Fatalf("closed log %s did not expire with TTL=%d and auto_purge=%t; retained=%v", oldPos.File, effective, enabled, retainedLogs())
					}
				}
			} else {
				current := logPosition()
				var newest mysqlCDCPosition
				if err := json.Unmarshal(current.Position, &newest); err != nil {
					t.Fatal(err)
				}
				execSQL("PURGE BINARY LOGS TO '" + newest.File + "'")
			}
			retained := retainedLogs()
			if len(retained) == 0 || slices.Contains(retained, oldPos.File) {
				t.Fatalf("fixture did not remove checkpointed log %s; retained=%v", oldPos.File, retained)
			}
			gapReader := readFrom(old)
			_, err = gapReader.Read(ctx)
			requireRetentionGap(t, err, "mysql_cdc")
			gapReader.Close()
			if string(old.Position) != string(logPositionBytes(oldPos)) {
				t.Fatal("gap rewrote source cursor")
			}
			t.Logf("%s: unavailable=%s, oldest=%s, unacknowledged key=%d/version=1, checkpoint preserved; history irrecoverable without same-lineage backup", mode, old.Position, retained[0], gapID)
		})
	}
}

func logPositionBytes(pos mysqlCDCPosition) []byte { raw, _ := json.Marshal(pos); return raw }

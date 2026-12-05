//go:build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/e2e/harness"
	"github.com/a8851625/openetl-go/internal/etl/storage"
)

// This is asserted on the supplied candidate in each native/HTTP single/multi
// table crash path. It reads real persisted events, not mocked API responses.
func verifyPathDiagnosticTimeline(t *testing.T, srv *harness.Server, name string) {
	t.Helper()
	if os.Getenv("E2E_DIAGNOSTICS") != "1" {
		return
	}
	body, err := srv.Get("/api/v2/pipelines")
	if err != nil {
		t.Fatal(err)
	}
	var inventory struct {
		Pipelines []struct{ ID, Name string } `json:"pipelines"`
	}
	if err = json.Unmarshal(body, &inventory); err != nil {
		t.Fatal(err)
	}
	id := ""
	for _, p := range inventory.Pipelines {
		if p.Name == name {
			id = p.ID
		}
	}
	if id == "" {
		t.Fatalf("missing stable ID for %s", name)
	}
	deadline := time.Now().Add(20 * time.Second)
	var last string
	for time.Now().Before(deadline) {
		body, err = srv.Get("/api/v2/events?pipeline_id=" + id + "&limit=1000")
		if err != nil {
			time.Sleep(100 * time.Millisecond)
			continue
		}
		last = string(body)
		var page struct {
			Items    []*storage.DiagnosticEvent `json:"items"`
			Observer struct {
				Dropped    uint64 `json:"dropped"`
				SaveFailed uint64 `json:"save_failed"`
				Invalid    uint64 `json:"invalid"`
			} `json:"observer"`
		}
		if err = json.Unmarshal(body, &page); err != nil {
			t.Fatal(err)
		}
		if page.Observer.Dropped != 0 || page.Observer.SaveFailed != 0 || page.Observer.Invalid != 0 {
			t.Fatal("incident timeline incomplete: " + last)
		}
		starts := map[string]bool{}
		acks := map[string]bool{}
		checkpoints := 0
		lastID := int64(0)
		for _, e := range page.Items {
			if e.ID <= lastID || e.PipelineID != id || e.RunID == "" || e.RunHistoryID == 0 {
				t.Fatalf("invalid event identity/cursor: %+v", e)
			}
			lastID = e.ID
			switch e.Kind {
			case "start":
				starts[e.RunID] = true
			case "sink_ack":
				if e.BatchID == "" {
					t.Fatal("ack missing batch")
				}
				acks[e.BatchID] = true
			case "checkpoint":
				if e.Outcome == "success" {
					checkpoints++
					if len(e.PositionSHA256) != 64 || !acks[e.BatchID] {
						t.Fatalf("checkpoint missing ack/digest: %+v", e)
					}
				}
			}
		}
		if len(starts) >= 3 && len(acks) > 0 && checkpoints > 0 {
			for _, secret := range []string{harness.MySQLSyncPassword, harness.CHPassword, "Crash Window 4", "Carol"} {
				if secret != "" && strings.Contains(last, secret) {
					t.Fatal("event contains credentials/business value")
				}
			}
			t.Logf("diagnostics persisted across crash: starts=%d ack_batches=%d checkpoints=%d stable_id=%s", len(starts), len(acks), checkpoints, id)
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal(fmt.Sprintf("current candidate diagnostic timeline incomplete: %s", last))
}

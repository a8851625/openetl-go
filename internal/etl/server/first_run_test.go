package server

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"
)

func TestFirstRunEmptyTableAndAcknowledgementBoundaries(t *testing.T) {
	missing, exists := false, true
	for _, test := range []struct {
		name  string
		value firstRunTable
		want  string
	}{
		{"waiting", firstRunTable{}, "waiting_for_first_batch"},
		{"read is not ack", firstRunTable{Read: 100}, "in_flight"},
		{"ack is not verification", firstRunTable{Read: 100, Acknowledged: 100}, "written_pending_verification"},
		{"empty target unknown", firstRunTable{EmptySnapshot: true}, "empty_source_target_unknown"},
		{"empty missing target", firstRunTable{EmptySnapshot: true, TargetExists: &missing}, "empty_source_target_missing"},
		{"empty existing target is not match", firstRunTable{EmptySnapshot: true, TargetExists: &exists}, "empty_source_pending_verification"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := tableFirstRunStage(test.value); got != test.want {
				t.Fatalf("got %s want %s", got, test.want)
			}
		})
	}
}

func TestFirstRunAPIUsesLatestRunAndDoesNotReuseResetGeneration(t *testing.T) {
	f := newServerFaultFixture(t)
	id := createServerFaultPipeline(t, f, false, "first-run", "one")
	get := func() firstRunReport {
		response := specCryptoRequest(t, f.server, http.MethodGet, "/api/v2/pipelines/"+id+"/first-run", nil)
		if response.Code != 200 {
			t.Fatalf("first-run status %d", response.Code)
		}
		var report firstRunReport
		if json.Unmarshal(response.Body.Bytes(), &report) != nil {
			t.Fatal("invalid first-run report")
		}
		return report
	}
	if report := get(); report.Stage != "saved" || report.CurrentRunKnown {
		t.Fatal("saved task used an old run")
	}
	response := specCryptoRequest(t, f.server, http.MethodPost, "/api/v2/pipelines/"+id+"/start", nil)
	if response.Code != 200 {
		t.Fatal("start failed")
	}
	select {
	case <-f.server.pipelines[id].Done():
	case <-time.After(5 * time.Second):
		t.Fatal("run did not finish")
	}
	if report := get(); !report.CurrentRunKnown || report.Generation != 1 || report.Acknowledged != 1 || report.Stage != "written_pending_verification" {
		t.Fatalf("finished run lost its acknowledgement: %+v", report)
	}
	response = specCryptoRequest(t, f.server, http.MethodPost, "/api/v2/pipelines/"+id+"/stop", nil)
	if response.Code != 200 {
		t.Fatal("stop failed")
	}
	response = specCryptoRequest(t, f.server, http.MethodPost, "/api/v2/pipelines/"+id+"/checkpoint/reset", nil)
	if response.Code != 200 {
		t.Fatal("reset failed")
	}
	if report := get(); report.CurrentRunKnown || report.Acknowledged != 0 {
		t.Fatal("reset reused previous generation writes")
	}
}

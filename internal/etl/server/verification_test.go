package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/storage"
)

func TestVerificationProjectionAndFreshness(t *testing.T) {
	now := time.Now().UTC()
	s := &Server{}
	identity := verificationIdentity{Generation: 2, SpecVersion: 3, RunIdentity: "run", ConnectionRevisions: map[string]string{"warehouse": "rev"}}
	report := &reconcileReport{PipelineID: "task", Verdict: "match", FinishedAt: now,
		Source: reconcileSideInfo{Endpoint: "secret-endpoint"}, Verification: &verificationMetadata{Identity: identity, State: "recent"},
		Tables: []reconcileTableReport{{Verdict: "match", SourceRows: 0, TargetRows: 0, SourceRowsKnown: true, TargetRowsKnown: true, ContentCompared: true, DigestMethod: "tested-method", SourceDigest: "business-digest", Detail: "secret error", RowDiffs: []reconcileRowDiff{{Key: "business-key", SourceRow: "business-row"}}}}}
	data, err := json.Marshal(safeVerificationReport(report))
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{"secret-endpoint", "secret error", "business-digest", "business-key", "business-row"} {
		if strings.Contains(string(data), secret) {
			t.Fatal("summary leaked excluded value")
		}
	}
	if !strings.Contains(string(data), "tested-method") {
		t.Fatal("method was lost")
	}
	if state, _ := verificationState(report, identity, nil, now); state != "recent" {
		t.Fatal("unchanged verification always stale")
	}
	changed := identity
	changed.Written++
	if state, _ := verificationState(report, changed, nil, now); state != "historical" {
		t.Fatal("new write retained current match")
	}
	if state, _ := verificationState(report, identity, nil, now.Add(verificationFreshFor+time.Second)); state != "historical" {
		t.Fatal("expired match")
	}
	if state, _ := verificationState(report, identity, errors.New("unreadable"), now); state != "unknown" {
		t.Fatal("read error retained match")
	}
	if s.verificationRevision("credential") == (&Server{}).verificationRevision("credential") {
		t.Fatal("restart or offline dictionary identity reused")
	}
}

func TestVerificationAPIRecoveryErrorsAndConfiguration(t *testing.T) {
	f := newServerFaultFixture(t)
	id := createServerFaultPipeline(t, f, false, "verification", "one")
	request := func(method, suffix string) *reconcileReport {
		response := specCryptoRequest(t, f.server, method, "/api/v2/pipelines/"+id+suffix, nil)
		if method == http.MethodPost {
			if response.Code != 400 {
				t.Fatalf("unsupported status %d: %s", response.Code, response.Body.String())
			}
			return nil
		}
		if response.Code != 200 {
			t.Fatalf("latest status %d: %s", response.Code, response.Body.String())
		}
		var result struct {
			PipelineID string           `json:"pipeline_id"`
			Report     *reconcileReport `json:"report"`
		}
		if json.Unmarshal(response.Body.Bytes(), &result) != nil || result.PipelineID != id {
			t.Fatal("wrong object")
		}
		return result.Report
	}
	if request("GET", "/reconcile/latest") != nil {
		t.Fatal("invented verification")
	}
	request("POST", "/reconcile")
	report := request("GET", "/reconcile/latest")
	if report == nil || report.Verdict != "unsupported" || !report.Verification.Persisted || report.Verification.State != "recent" {
		t.Fatalf("unsupported lost: %+v", report)
	}
	before := report.Verification.Identity
	text, err := f.server.specStore.Get(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.server.specStore.SaveWithID(context.Background(), id, "verification", text+"\n# revised\n", "stopped"); err != nil {
		t.Fatal(err)
	}
	report = request("GET", "/reconcile/latest")
	if !sameVerificationIdentity(report.Verification.Identity, before) {
		t.Fatal("historical identity was rewritten")
	}
	if report.Verification.State != "historical" {
		t.Fatal("spec update retained current result")
	}
	store := storage.UnwrapStorage(f.server.store).(interface{ SetFailureInjector(func(string) error) })
	for _, operation := range []string{"verification.read", "verification.save"} {
		store.SetFailureInjector(func(op string) error {
			if op == operation {
				return errors.New("controlled failure")
			}
			return nil
		})
		method, path := "GET", "/reconcile/latest"
		if operation == "verification.save" {
			method, path = "POST", "/reconcile"
		}
		response := specCryptoRequest(t, f.server, method, "/api/v2/pipelines/"+id+path, nil)
		if response.Code != 503 {
			t.Fatalf("%s was hidden: %d", operation, response.Code)
		}
		store.SetFailureInjector(nil)
	}
	// A second API process reads the same summary but cannot label it current.
	other, err := NewServer(f.store, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	response := specCryptoRequest(t, other, "GET", "/api/v2/pipelines/"+id+"/reconcile/latest", nil)
	if response.Code != 200 || !strings.Contains(response.Body.String(), `"state":"historical"`) {
		t.Fatal("restart lost summary or reused current state", response.Code, response.Body.String())
	}
}

func TestVerificationConnectionRepairChangesRevision(t *testing.T) {
	f := newServerFaultFixture(t)
	id := createServerFaultPipeline(t, f, false, "connection-verification", "one")
	ctx := context.Background()
	text, err := f.server.specStore.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	text = strings.Replace(text, "source:\n", "source:\n    connection: verification-source\n", 1)
	if err := f.store.SaveConnection(ctx, &storage.ConnectionEntry{Name: "verification-source", Kind: "source", Type: "file", Config: map[string]any{"password": "first-private-value"}}); err != nil {
		t.Fatal(err)
	}
	if err := f.server.specStore.SaveWithID(ctx, id, "connection-verification", text, "stopped"); err != nil {
		t.Fatal(err)
	}
	a, _, err := f.server.verificationContext(ctx, id, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(a.ConnectionRevisions) != 1 {
		t.Fatal("connection revision absent", text)
	}
	if err := f.store.SaveConnection(ctx, &storage.ConnectionEntry{Name: "verification-source", Kind: "source", Type: "file", Config: map[string]any{"password": "repaired-private-value"}}); err != nil {
		t.Fatal(err)
	}
	b, _, err := f.server.verificationContext(ctx, id, nil)
	if err != nil {
		t.Fatal(err)
	}
	if sameVerificationIdentity(a, b) {
		t.Fatal("connection repair reused revision")
	}
	encoded, _ := json.Marshal(b)
	if strings.Contains(string(encoded), "private-value") {
		t.Fatal("identity leaked credential")
	}
}

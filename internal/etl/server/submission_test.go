package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
)

func TestSubmissionAPI(t *testing.T) {
	f := newServerFaultFixture(t)
	key := uuid.NewString()
	spec := recoverySpec(false, "same-name", f.sourcePath, filepath.Join(filepath.Dir(f.sourcePath), "output"), "test-secret", "one")
	body := map[string]any{"spec": spec, "submission_key": key}
	var wg sync.WaitGroup
	ids := make(chan string, 8)
	codes := make(chan int, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			response := specCryptoRequest(t, f.server, http.MethodPost, "/api/v2/pipelines", body)
			codes <- response.Code
			var result struct {
				ID string `json:"id"`
			}
			json.Unmarshal(response.Body.Bytes(), &result)
			ids <- result.ID
		}()
	}
	wg.Wait()
	close(ids)
	close(codes)
	for code := range codes {
		if code != 200 {
			t.Fatalf("concurrent create status %d", code)
		}
	}
	id := ""
	for got := range ids {
		if id == "" {
			id = got
		}
		if got == "" || got != id {
			t.Fatal("concurrent create returned distinct IDs")
		}
	}
	rows, err := f.store.ListPipelines(context.Background())
	if err != nil || len(rows) != 1 {
		t.Fatal("multiple persisted pipelines", err)
	}
	versions, err := f.store.ListPipelineVersions(context.Background(), id)
	if err != nil || len(versions) != 1 {
		t.Fatal("multiple versions", err)
	}
	if rows[0].DesiredState != "stopped" {
		t.Fatal("keyed create became an implicit start intent")
	}
	lookup := specCryptoRequest(t, f.server, http.MethodPost, "/api/v2/submissions/lookup", map[string]any{"submission_key": key})
	if lookup.Code != 200 || !strings.Contains(lookup.Body.String(), id) {
		t.Fatal("lookup failed")
	}
	for _, secret := range []string{"test-secret", "spec_hash", "key_hash", "spec_yaml", key} {
		if strings.Contains(lookup.Body.String(), secret) {
			t.Fatal("receipt exposed internal material")
		}
	}
	changed := recoverySpec(false, "changed", f.sourcePath, filepath.Join(filepath.Dir(f.sourcePath), "output"), "test-secret", "one")
	conflict := specCryptoRequest(t, f.server, http.MethodPost, "/api/v2/pipelines", map[string]any{"spec": changed, "submission_key": key})
	if conflict.Code != 409 {
		t.Fatal("different spec did not conflict")
	}
	body["submission_key"] = uuid.NewString()
	if response := specCryptoRequest(t, f.server, http.MethodPost, "/api/v2/pipelines", body); response.Code != 200 {
		t.Fatal("same name new key rejected")
	}
	// A server restart restores existing runtime identities from metadata.
	restarted, err := NewServer(f.store, filepath.Join(filepath.Dir(f.sourcePath), "pipes"))
	if err != nil {
		t.Fatal(err)
	}
	if err := restarted.RestoreFromDB(context.Background()); err != nil {
		t.Fatal(err)
	}
	if restarted.pipelines[id] == nil {
		t.Fatal("restart did not restore the same runtime ID")
	}
	lookup = specCryptoRequest(t, restarted, http.MethodPost, "/api/v2/submissions/lookup", map[string]any{"submission_key": key})
	if lookup.Code != 200 || !strings.Contains(lookup.Body.String(), id) {
		t.Fatal("restart lost receipt")
	}
	if err := f.store.DeletePipeline(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	lookup = specCryptoRequest(t, restarted, http.MethodPost, "/api/v2/submissions/lookup", map[string]any{"submission_key": key})
	if lookup.Code != 410 {
		t.Fatal("deleted task could be reused")
	}
}

func TestSubmissionAPISaveAndReadFailures(t *testing.T) {
	f := newServerFaultFixture(t)
	key := uuid.NewString()
	spec := recoverySpec(false, "failure", f.sourcePath, filepath.Join(filepath.Dir(f.sourcePath), "output"), "secret", "one")
	f.store.SetFailureInjector(func(op string) error {
		if op == "submission.save" {
			return errors.New("controlled failure")
		}
		return nil
	})
	response := specCryptoRequest(t, f.server, http.MethodPost, "/api/v2/pipelines", map[string]any{"spec": spec, "submission_key": key})
	if response.Code < 400 {
		t.Fatal("receipt failure reported success")
	}
	f.store.SetFailureInjector(nil)
	rows, err := f.store.ListPipelines(context.Background())
	if err != nil || len(rows) != 0 || len(f.server.pipelines) != 0 {
		t.Fatal("failed receipt leaked pipeline")
	}
	lookup := specCryptoRequest(t, f.server, http.MethodPost, "/api/v2/submissions/lookup", map[string]any{"submission_key": key})
	if lookup.Code != 404 {
		t.Fatal("failed save retained success receipt")
	}
	f.store.SetFailureInjector(func(op string) error {
		if op == "submission.read" {
			return errors.New("controlled failure")
		}
		return nil
	})
	lookup = specCryptoRequest(t, f.server, http.MethodPost, "/api/v2/submissions/lookup", map[string]any{"submission_key": key})
	if lookup.Code != 503 {
		t.Fatal("storage read failure reported not found")
	}
	f.store.SetFailureInjector(nil)
	response = specCryptoRequest(t, f.server, http.MethodPost, "/api/v2/pipelines", map[string]any{"spec": spec, "submission_key": key})
	if response.Code != 200 {
		t.Fatal("same key retry after atomic failure failed")
	}
	for _, key := range []string{"wrong", uuid.NewSHA1(uuid.Nil, []byte("wrong-version")).String()} {
		response = specCryptoRequest(t, f.server, http.MethodPost, "/api/v2/submissions/lookup", map[string]any{"submission_key": key})
		if response.Code != 400 {
			t.Fatal("invalid key accepted")
		}
	}
	if count, err := f.store.CountObjects(context.Background()); err != nil || count.SubmissionReceipts != 1 {
		t.Fatal("receipt inventory incorrect")
	}
}

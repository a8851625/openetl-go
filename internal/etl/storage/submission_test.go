package storage_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/storage"
	"github.com/a8851625/openetl-go/internal/etl/storage/backup"
	"github.com/a8851625/openetl-go/internal/etl/storage/sqlite"
)

func TestSubmissionReceipts(t *testing.T) {
	for name, factory := range map[string]func(*testing.T) (storage.Storage, func()){"sqlite": newSQLiteStore, "mysql": newMySQLStore, "postgres": newPostgresStore} {
		t.Run(name, func(t *testing.T) {
			s, cleanup := factory(t)
			defer cleanup()
			ctx := context.Background()
			p := storage.NewPipelineSpecStore(s)
			faults := s.(interface{ SetFailureInjector(func(string) error) })
			for _, operation := range []string{"pipeline.current", "pipeline.version", "submission.save"} {
				faults.SetFailureInjector(func(op string) error {
					if op == operation {
						return errors.New("controlled failure")
					}
					return nil
				})
				now := time.Now().UTC()
				r := &storage.SubmissionReceipt{KeyHash: storage.SubmissionHash([]byte(operation)), SpecHash: storage.SubmissionHash([]byte("request")), PipelineID: operation, CreatedAt: now, ExpiresAt: now.Add(time.Hour)}
				if _, _, err := p.SaveWithSubmission(ctx, operation, "same-name", "name: same-name\n", r); err == nil {
					t.Fatal("injected save succeeded")
				}
				faults.SetFailureInjector(nil)
				rows, err := s.ListPipelines(ctx)
				if err != nil || len(rows) != 0 {
					t.Fatal("failed save leaked pipeline", err)
				}
				versions, err := s.ListPipelineVersions(ctx, operation)
				if err != nil || len(versions) != 0 {
					t.Fatal("failed save leaked version", err)
				}
				got, err := p.GetSubmission(ctx, r.KeyHash)
				if err != nil || got != nil {
					t.Fatal("failed save leaked receipt", err)
				}
			}
			key := storage.SubmissionHash([]byte("concurrent"))
			hash := storage.SubmissionHash([]byte("same-request"))
			var wg sync.WaitGroup
			ids := make(chan string, 12)
			failures := make(chan error, 12)
			for i := 0; i < 12; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					now := time.Now().UTC()
					id := fmt.Sprintf("submission-%d", i)
					r := &storage.SubmissionReceipt{KeyHash: key, SpecHash: hash, PipelineID: id, CreatedAt: now, ExpiresAt: now.Add(time.Hour)}
					got, _, err := p.SaveWithSubmission(ctx, id, "same-name", "name: same-name\n", r)
					if err != nil {
						failures <- err
						return
					}
					ids <- got.PipelineID
				}(i)
			}
			wg.Wait()
			close(ids)
			close(failures)
			for err := range failures {
				t.Fatal(err)
			}
			winner := ""
			for id := range ids {
				if winner == "" {
					winner = id
				}
				if winner != id {
					t.Fatal("concurrent submission produced multiple IDs")
				}
			}
			rows, err := s.ListPipelines(ctx)
			if err != nil || len(rows) != 1 {
				t.Fatal("concurrent submission did not retain one pipeline", err)
			}
			versions, err := s.ListPipelineVersions(ctx, winner)
			if err != nil || len(versions) != 1 {
				t.Fatal("concurrent submission allocated extra versions", err)
			}
			now := time.Now().UTC()
			different := &storage.SubmissionReceipt{KeyHash: key, SpecHash: storage.SubmissionHash([]byte("different-request")), PipelineID: "different", CreatedAt: now, ExpiresAt: now.Add(time.Hour)}
			if _, _, err := p.SaveWithSubmission(ctx, "different", "same-name", "name: different\n", different); !errors.Is(err, storage.ErrSubmissionConflict) {
				t.Fatal("different request did not conflict", err)
			}
			different.KeyHash = storage.SubmissionHash([]byte("new-intent"))
			if _, _, err := p.SaveWithSubmission(ctx, "different", "same-name", "name: same-name\n", different); err != nil {
				t.Fatal("different key with same name rejected", err)
			}
			snap, err := backup.Export(ctx, s, backup.Options{})
			if err != nil {
				t.Fatal(err)
			}
			if len(snap.SubmissionReceipts) != 2 {
				t.Fatal("backup omitted receipts")
			}
			if err := backup.Restore(ctx, s, snap, backup.Options{ClearBeforeRestore: true}); err != nil {
				t.Fatal(err)
			}
			retained, err := p.GetSubmission(ctx, key)
			if err != nil || retained == nil || retained.PipelineID != winner {
				t.Fatal("restore lost original submission", err)
			}
			db := s.(interface{ DB() *sql.DB }).DB()
			query := "UPDATE submission_receipts SET created_at=?,expires_at=? WHERE key_hash=?"
			if name == "postgres" {
				query = "UPDATE submission_receipts SET created_at=$1,expires_at=$2 WHERE key_hash=$3"
			}
			if _, err := db.ExecContext(ctx, query, time.Now().Add(-2*time.Hour), time.Now().Add(-time.Hour), key); err != nil {
				t.Fatal(err)
			}
			different.KeyHash = key
			if _, _, err := p.SaveWithSubmission(ctx, "different", "same-name", "name: same-name\n", different); !errors.Is(err, storage.ErrSubmissionExpired) {
				t.Fatal("expired key was reused", err)
			}
		})
	}
}

func TestSubmissionMigrationAndReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metadata.db")
	s, err := sqlite.New(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.DB().Exec("DROP TABLE submission_receipts"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.DB().Exec("DELETE FROM _schema_version WHERE version=38"); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s, err = sqlite.New(path)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	r := &storage.SubmissionReceipt{KeyHash: storage.SubmissionHash([]byte("reopen")), SpecHash: storage.SubmissionHash([]byte("request")), PipelineID: "original", CreatedAt: now, ExpiresAt: now.Add(time.Hour)}
	if _, _, err := storage.NewPipelineSpecStore(s).SaveWithSubmission(context.Background(), "original", "original", "name: original\n", r); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s, err = sqlite.New(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	got, err := storage.NewPipelineSpecStore(s).GetSubmission(context.Background(), r.KeyHash)
	if err != nil || got == nil || got.PipelineID != "original" {
		t.Fatal("reopen did not recover submission", err)
	}
}

func TestSubmissionEncryptedDigestAndRotation(t *testing.T) {
	for name, factory := range map[string]func(*testing.T) (storage.Storage, func()){"sqlite": newSQLiteStore, "mysql": newMySQLStore, "postgres": newPostgresStore} {
		t.Run(name, func(t *testing.T) {
			s, cleanup := factory(t)
			defer cleanup()
			ctx := context.Background()
			key1 := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{1}, 32))
			key2 := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{2}, 32))
			cipher1, err := storage.NewSpecCipher("one", key1, "")
			if err != nil {
				t.Fatal(err)
			}
			p := storage.NewPipelineSpecStore(s, cipher1)
			now := time.Now().UTC()
			canonical := []byte(`{"name":"private","password":"inline-test-password"}`)
			r := &storage.SubmissionReceipt{KeyHash: storage.SubmissionHash([]byte("private-key")), SpecHash: storage.SubmissionHash(canonical), PipelineID: "private-id", CreatedAt: now, ExpiresAt: now.Add(time.Hour)}
			if _, _, err := p.SaveWithSubmission(ctx, "private-id", "private", "name: private\nsource:\n  type: file\n  config:\n    api_token: inline-test-password\n", r); err != nil {
				t.Fatal(err)
			}
			retained, err := p.GetSubmission(ctx, r.KeyHash)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.HasPrefix(retained.SpecHash, "enc:v1:") {
				t.Fatal("encrypted configuration added a plaintext request-digest oracle")
			}
			if match, err := p.SubmissionMatches(retained, r.SpecHash); err != nil || !match {
				t.Fatal("protected digest cannot match original request", err)
			}
			if _, replayed, err := p.SaveWithSubmission(ctx, "retry-id", "private", "name: private\n", &storage.SubmissionReceipt{KeyHash: r.KeyHash, SpecHash: r.SpecHash, PipelineID: "retry-id", CreatedAt: now, ExpiresAt: now.Add(time.Hour)}); err != nil || !replayed {
				t.Fatal("fresh encryption nonce prevented replay", err)
			}
			previous, _ := json.Marshal(map[string]string{"one": key1})
			cipher2, err := storage.NewSpecCipher("two", key2, string(previous))
			if err != nil {
				t.Fatal(err)
			}
			rotated := storage.NewPipelineSpecStore(s, cipher2)
			if match, err := rotated.SubmissionMatches(retained, r.SpecHash); err != nil || !match {
				t.Fatal("previous key cannot recover original submission", err)
			}
			withoutPrevious, _ := storage.NewSpecCipher("two", key2, "")
			if _, err := storage.DecodeSubmissionDigest(retained.SpecHash, withoutPrevious); !errors.Is(err, storage.ErrSpecEncryptionKeyUnavailable) {
				t.Fatal("missing digest key did not fail explicitly", err)
			}
			snap, err := backup.Export(ctx, s, backup.Options{})
			if err != nil {
				t.Fatal(err)
			}
			blob, _ := json.Marshal(snap)
			if strings.Contains(string(blob), r.SpecHash) || strings.Contains(string(blob), "inline-test-password") {
				t.Fatal("backup exposed credential comparison material")
			}
			if err := backup.Restore(ctx, s, snap, backup.Options{ClearBeforeRestore: true}); err != nil {
				t.Fatal(err)
			}
			restored, err := rotated.GetSubmission(ctx, r.KeyHash)
			if err != nil || restored.PipelineID != r.PipelineID {
				t.Fatal("backup lost encrypted receipt identity", err)
			}
			if match, err := rotated.SubmissionMatches(restored, r.SpecHash); err != nil || !match {
				t.Fatal("restored digest cannot match original request", err)
			}
		})
	}
}

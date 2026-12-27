//go:build e2e

package harness

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestServerIsolatedConfigAndRestart(t *testing.T) {
	s, err := NewServer("isolated-config")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close(); _ = os.RemoveAll(s.WorkDir) })
	for attempt := 0; attempt < 2; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		err := s.Start(ctx)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Get("/api/v2/health"); err != nil {
			t.Fatal(err)
		}
		if err := s.Kill(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestServerEarlyExitRetainsErrorAndReapsProcess(t *testing.T) {
	s := fixtureServer(t, "echo 'fixture startup failed' >&2; exit 7")
	started := time.Now()
	err := s.Start(context.Background())
	if err == nil || !strings.Contains(err.Error(), "exit status 7") || !strings.Contains(err.Error(), "fixture startup failed") {
		t.Fatalf("startup error lost: %v", err)
	}
	if time.Since(started) > 5*time.Second || s.cmd != nil {
		t.Fatal("exited process was not promptly reaped")
	}
}

func TestServerHealthWaitCancellationStopsProcess(t *testing.T) {
	s := fixtureServer(t, "exec sleep 30")
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	started := time.Now()
	err := s.Start(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("startup cancellation lost: %v", err)
	}
	if time.Since(started) > 5*time.Second || s.cmd != nil {
		t.Fatal("cancelled startup did not stop and reap its process")
	}
}

func fixtureServer(t *testing.T, script string) *Server {
	t.Helper()
	dir := t.TempDir()
	bin := filepath.Join(dir, "fixture-server")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\n"+script+"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	s := &Server{BinPath: bin, WorkDir: dir, logPath: filepath.Join(dir, "server.log")}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

//go:build e2e

package harness

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/testcontainers/testcontainers-go"
)

func TestPodmanAPIHost(t *testing.T) {
	for _, tc := range []struct {
		name, dockerHost, containerHost, goos, socket, want, failure string
	}{
		{name: "injected socket", containerHost: "unix:///runner/podman.sock", want: "unix:///runner/podman.sock"},
		{name: "explicit API", dockerHost: "tcp://127.0.0.1:1234", want: "tcp://127.0.0.1:1234"},
		{name: "machine API", goos: "darwin", socket: "/machine/api.sock", want: "unix:///machine/api.sock"},
		{name: "ambiguous machine", goos: "darwin", socket: "/a.sock\n/b.sock", failure: "one absolute API socket"},
		{name: "conflicting providers", dockerHost: "unix:///a.sock", containerHost: "unix:///b.sock", failure: "different endpoints"},
		{name: "missing Linux API", goos: "linux", failure: "endpoint is required"},
		{name: "SSH CLI endpoint", containerHost: "ssh://machine/run/podman.sock", failure: "unix:// or tcp://"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := podmanAPIHost(tc.dockerHost, tc.containerHost, tc.goos, func() (string, error) { return tc.socket, nil })
			if tc.failure != "" {
				if err == nil || !strings.Contains(err.Error(), tc.failure) {
					t.Fatalf("got %q, %v; want failure %q", got, err, tc.failure)
				}
			} else if err != nil || got != tc.want {
				t.Fatalf("got %q, %v; want %q", got, err, tc.want)
			}
		})
	}
}

func TestPodmanMachineInspectionFailure(t *testing.T) {
	_, err := podmanAPIHost("", "", "darwin", func() (string, error) { return "", errors.New("VM does not exist") })
	if err == nil || !strings.Contains(err.Error(), "VM does not exist") {
		t.Fatal(err)
	}
}

func TestRuntimeInheritsPodmanEndpointAndChecksAPIAgain(t *testing.T) {
	cli := filepath.Join(t.TempDir(), "podman")
	if err := os.WriteFile(cli, []byte("#!/bin/sh\nexit 99\n"), 0700); err != nil {
		t.Fatal(err)
	}
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if calls > 1 {
			http.Error(w, "fixture API offline", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("API-Version", "1.41")
		_, _ = w.Write([]byte("OK"))
	}))
	defer server.Close()
	host := strings.Replace(server.URL, "http://", "tcp://", 1)
	t.Setenv("CONTAINER_CLI", cli)
	t.Setenv("DOCKER_HOST", "")
	t.Setenv("CONTAINER_HOST", host)
	t.Setenv("DOCKER_TLS_VERIFY", "")
	t.Setenv("DOCKER_CERT_PATH", "")
	t.Setenv("TESTCONTAINERS_RYUK_DISABLED", "false")
	if err := prepareContainerRuntime(context.Background()); err != nil {
		t.Fatal(err)
	}
	if os.Getenv("DOCKER_HOST") != host || os.Getenv("TESTCONTAINERS_RYUK_DISABLED") != "false" {
		t.Fatal("endpoint was not inherited or explicit reaper setting changed")
	}
	if err := prepareContainerRuntime(context.Background()); err == nil || !strings.Contains(err.Error(), "fixture API offline") {
		t.Fatalf("API failure hidden by previous success: %v", err)
	}
}

type cleanupContainer struct {
	testcontainers.Container
	err    error
	called bool
}

func (c *cleanupContainer) Terminate(context.Context) error {
	c.called = true
	return c.err
}

func TestCloseAllAttemptsEveryFixtureAndPreservesDataOnFailure(t *testing.T) {
	mysql, ch, rp := &cleanupContainer{err: errors.New("termination denied")}, &cleanupContainer{}, &cleanupContainer{}
	mysqlInst = &MySQLInstance{Container: mysql}
	chInst = &ClickHouseInstance{Container: ch}
	rpInst = &RedpandaInstance{Container: rp}
	dir := t.TempDir()
	dependencyDataDirs = []string{dir}
	t.Cleanup(func() { mysqlInst = nil; chInst = nil; rpInst = nil; dependencyDataDirs = nil })
	if err := CloseAll(context.Background()); err == nil || !strings.Contains(err.Error(), "termination denied") {
		t.Fatalf("cleanup error lost: %v", err)
	}
	if !mysql.called || !ch.called || !rp.called {
		t.Fatal("one failed cleanup prevented other fixtures from terminating")
	}
	if _, err := os.Stat(dir); err != nil {
		t.Fatalf("data removed while fixture may still be running: %v", err)
	}
	mysql.err = nil
	if err := CloseAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("owned data not removed after successful cleanup: %v", err)
	}
}

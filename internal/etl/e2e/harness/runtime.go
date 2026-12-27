//go:build e2e

package harness

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/docker/docker/client"
)

var runtimeMu sync.Mutex

// prepareContainerRuntime aligns the CLI and testcontainers subprocess paths.
// Check the actual API on every new dependency, before testcontainers caches a
// provider or panics while discovering a missing socket. Never infer readiness
// from a socket file or a prior successful probe.
func prepareContainerRuntime(ctx context.Context) error {
	runtimeMu.Lock()
	defer runtimeMu.Unlock()
	cli := os.Getenv("CONTAINER_CLI")
	if cli == "" {
		cli = "docker"
		if _, err := exec.LookPath(cli); err != nil {
			cli = "podman"
		}
	}
	if _, err := exec.LookPath(cli); err != nil {
		return fmt.Errorf("container CLI %q unavailable: %w", cli, err)
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if filepath.Base(cli) == "podman" {
		host, err := podmanAPIHost(os.Getenv("DOCKER_HOST"), os.Getenv("CONTAINER_HOST"), runtime.GOOS, func() (string, error) {
			out, err := exec.CommandContext(ctx, cli, "machine", "inspect", "--format", "{{.ConnectionInfo.PodmanSocket.Path}}").CombinedOutput()
			if err != nil {
				return "", fmt.Errorf("podman machine inspect: %w: %s", err, strings.TrimSpace(string(out)))
			}
			return strings.TrimSpace(string(out)), nil
		})
		if err != nil {
			return fmt.Errorf("podman Docker API configuration: %w; %s", err, PodmanHint)
		}
		if err := os.Setenv("DOCKER_HOST", host); err != nil {
			return err
		}
		if _, set := os.LookupEnv("TESTCONTAINERS_RYUK_DISABLED"); !set {
			if err := os.Setenv("TESTCONTAINERS_RYUK_DISABLED", "true"); err != nil {
				return err
			}
		}
	}
	docker, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		return fmt.Errorf("container API client: %w", err)
	}
	defer docker.Close()
	if _, err := docker.Ping(ctx); err != nil {
		return fmt.Errorf("container Docker API ping failed: %w; %s", err, PodmanHint)
	}
	return nil
}

func podmanAPIHost(dockerHost, containerHost, goos string, inspect func() (string, error)) (string, error) {
	if dockerHost != "" && containerHost != "" && dockerHost != containerHost {
		return "", fmt.Errorf("DOCKER_HOST and CONTAINER_HOST select different endpoints; align them before running e2e")
	}
	host := dockerHost
	if host == "" {
		host = containerHost
	}
	if host == "" && goos == "darwin" {
		path, err := inspect()
		if err != nil {
			return "", err
		}
		if !strings.HasPrefix(path, "/") || strings.Contains(path, "\n") {
			return "", fmt.Errorf("podman machine did not return one absolute API socket")
		}
		host = "unix://" + path
	}
	if host == "" {
		return "", fmt.Errorf("Podman Docker API endpoint is required (DOCKER_HOST or CONTAINER_HOST)")
	}
	parsed, err := url.Parse(host)
	if err != nil || (parsed.Scheme != "unix" && parsed.Scheme != "tcp") ||
		(parsed.Scheme == "unix" && !filepath.IsAbs(parsed.Path)) ||
		(parsed.Scheme == "tcp" && parsed.Host == "") {
		return "", fmt.Errorf("Podman endpoint must use unix:// or tcp:// for testcontainers")
	}
	return host, nil
}

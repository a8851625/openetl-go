//go:build e2e

package harness

import (
	"context"
	"testing"

	"github.com/testcontainers/testcontainers-go"
)

type cleanupContainer struct {
	testcontainers.Container
	calls int
}

func (c *cleanupContainer) Terminate(context.Context) error {
	c.calls++
	return nil
}

func TestCloseAllTerminatesRedpanda(t *testing.T) {
	if rpInst != nil || mysqlInst != nil || chInst != nil {
		t.Fatal("cleanup regression must run without live fixtures")
	}
	c := &cleanupContainer{}
	rpInst = &RedpandaInstance{Container: c}
	CloseAll(context.Background())
	CloseAll(context.Background())
	if c.calls != 1 || rpInst != nil {
		t.Fatalf("terminate calls=%d, instance=%v", c.calls, rpInst)
	}
}

func TestRedpandaHealthRequiresAcknowledgement(t *testing.T) {
	for _, tc := range []struct {
		output string
		code   int
		want   bool
	}{
		{"", 0, false}, {"Healthy: false", 0, false},
		{"Healthy: true", 1, false}, {"Cluster health overview\nHealthy: true\n", 0, true},
		{"Healthy:                          true\n", 0, true},
	} {
		if got := redpandaHealthy(tc.output, tc.code, nil); got != tc.want {
			t.Errorf("output=%q code=%d got=%v want=%v", tc.output, tc.code, got, tc.want)
		}
	}
}

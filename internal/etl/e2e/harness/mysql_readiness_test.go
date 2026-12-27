//go:build e2e

package harness

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestMySQLBootstrapRequiresActualSQLResult(t *testing.T) {
	calls := 0
	err := waitMySQLBootstrap(context.Background(), time.Second, time.Millisecond, "query", func(context.Context) (execOutput, int, error) {
		calls++
		if calls == 1 {
			return execOutput{}, 0, nil
		}
		return execOutput{stdout: "1\n"}, 0, nil
	})
	if err != nil || calls != 2 {
		t.Fatalf("err=%v calls=%d; empty successful exec must not admit fixture", err, calls)
	}
}

func TestMySQLBootstrapRetriesConnectionFailure(t *testing.T) {
	calls := 0
	err := waitMySQLBootstrap(context.Background(), time.Second, time.Millisecond, "grants", func(context.Context) (execOutput, int, error) {
		calls++
		if calls == 1 {
			return execOutput{stderr: "ERROR 2002: socket unavailable"}, 1, nil
		}
		return execOutput{stdout: "1\n", stderr: "password warning"}, 0, nil
	})
	if err != nil || calls != 2 {
		t.Fatalf("err=%v calls=%d; transient failure must retry through SQL acknowledgement", err, calls)
	}
}

func TestMySQLBootstrapTimeoutPreservesSQLFailure(t *testing.T) {
	err := waitMySQLBootstrap(context.Background(), 5*time.Millisecond, time.Millisecond, "grants", func(context.Context) (execOutput, int, error) {
		return execOutput{stderr: "ERROR 1045: access denied"}, 1, nil
	})
	if err == nil || (!strings.Contains(err.Error(), "timeout") && !errors.Is(err, context.DeadlineExceeded)) || !strings.Contains(err.Error(), "ERROR 1045") {
		t.Fatalf("want timeout with last SQL failure, got %v", err)
	}
}

func TestMySQLBootstrapDoesNotProbeCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls := 0
	err := waitMySQLBootstrap(ctx, time.Second, time.Millisecond, "query", func(context.Context) (execOutput, int, error) {
		calls++
		return execOutput{stdout: "1"}, 0, nil
	})
	if !errors.Is(err, context.Canceled) || calls != 0 {
		t.Fatalf("cancelled readiness admitted fixture: err=%v calls=%d", err, calls)
	}
}

func TestMySQLBootstrapBoundsBlockedQuery(t *testing.T) {
	err := waitMySQLBootstrap(context.Background(), 5*time.Millisecond, time.Millisecond, "query", func(ctx context.Context) (execOutput, int, error) {
		<-ctx.Done()
		return execOutput{}, 0, ctx.Err()
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("SQL exec did not receive readiness deadline: %v", err)
	}
}

func TestMySQLBootstrapCancellationPreservesCause(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	err := waitMySQLBootstrap(ctx, time.Second, time.Millisecond, "query", func(context.Context) (execOutput, int, error) {
		cancel()
		return execOutput{}, 0, errors.New("exec connection closed")
	})
	if !errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), "exec connection closed") {
		t.Fatalf("want cancellation with last exec error, got %v", err)
	}
}

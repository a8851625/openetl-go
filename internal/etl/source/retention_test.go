package source

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/jackc/pgx/v5/pgconn"
)

func requireRetentionGap(t *testing.T, err error, code string) {
	t.Helper()
	var actionable *core.CheckpointValidationError
	if !errors.As(err, &actionable) || actionable.ErrorCode() != "checkpoint."+code+".retention_gap" || actionable.ErrorRemediation() == "" {
		t.Fatalf("expected actionable %s retention gap, got %v", code, err)
	}
}

func TestFileRetentionRestartAndRecovery(t *testing.T) {
	for _, format := range []string{"json", "csv"} {
		t.Run(format, func(t *testing.T) {
			ctx := context.Background()
			path := filepath.Join(t.TempDir(), "input."+format)
			content := "{\"id\":1}\n{\"id\":2}\n{\"id\":3}\n"
			if format == "csv" {
				content = "id\n1\n2\n3\n"
			}
			write := func(body string) {
				t.Helper()
				if err := os.WriteFile(path, []byte(body), 0600); err != nil {
					t.Fatal(err)
				}
			}
			write(content)
			src, err := NewFileSource(map[string]any{"path": path, "format": format})
			if err != nil {
				t.Fatal(err)
			}
			r, err := src.Open(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			first, err := r.Read(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := r.ReadBatch(ctx, 10); err != nil {
				t.Fatal(err)
			}
			cp, err := r.(core.RecordCheckpointer).CheckpointForRecord(ctx, first)
			if err != nil {
				t.Fatal(err)
			}
			r.Close()
			original := string(cp.Position)
			for _, change := range []string{"retained", "append", "truncated", "replaced", "expired", "restored"} {
				switch change {
				case "retained", "restored":
					write(content)
				case "append":
					write(content + map[string]string{"json": "{\"id\":4}\n", "csv": "4\n"}[format])
				case "truncated":
					write("")
				case "replaced":
					write(map[string]string{"json": "{\"id\":9}\n{\"id\":2}\n{\"id\":3}\n", "csv": "id\n9\n2\n3\n"}[format])
				case "expired":
					if err := os.Remove(path); err != nil {
						t.Fatal(err)
					}
				}
				resumed, err := src.Open(ctx, &cp)
				if change == "truncated" || change == "replaced" || change == "expired" {
					requireRetentionGap(t, err, "file")
					if resumed != nil {
						t.Fatal("invalid cursor opened a reader")
					}
				} else {
					if err != nil {
						t.Fatalf("%s: %v", change, err)
					}
					rec, err := resumed.Read(ctx)
					if err != nil || (rec.Data["id"] != float64(2) && rec.Data["id"] != "2") {
						t.Fatalf("%s skipped unacknowledged id 2: %+v %v", change, rec, err)
					}
					resumed.Close()
				}
				if string(cp.Position) != original {
					t.Fatal("source changed the durable cursor")
				}
			}
		})
	}
}

func TestFileLegacyRetentionGap(t *testing.T) {
	for _, format := range []string{"json", "csv"} {
		for _, raw := range []string{`{"offset":99}`, `{"offset":1,"byte_offset":999}`} {
			t.Run(format+raw, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "input")
				body := "{\"id\":1}\n"
				if format == "csv" {
					body = "id\n1\n"
				}
				if err := os.WriteFile(path, []byte(body), 0600); err != nil {
					t.Fatal(err)
				}
				src, _ := NewFileSource(map[string]any{"path": path, "format": format})
				_, err := src.Open(context.Background(), &core.Checkpoint{Position: json.RawMessage(raw)})
				requireRetentionGap(t, err, "file")
			})
		}
	}
}

func TestClosedSourceChannelsPreserveRetentionErrorAndBufferedRecords(t *testing.T) {
	for i := 0; i < 100; i++ {
		records, errs := make(chan core.Record, 1), make(chan error, 1)
		errs <- retentionGap("mysql_cdc", "binlog expired")
		close(records)
		close(errs)
		_, err := (&mysqlCDCRecordReader{records: records, errors: errs}).Read(context.Background())
		requireRetentionGap(t, err, "mysql_cdc")
	}
	for i := 0; i < 100; i++ {
		records, errs := make(chan core.Record, 1), make(chan error, 1)
		records <- core.Record{Data: map[string]any{"id": 1}}
		close(records)
		close(errs)
		r := &mysqlCDCRecordReader{records: records, errors: errs}
		rec, err := r.Read(context.Background())
		if err != nil || rec.Data["id"] != 1 {
			t.Fatalf("closed error channel discarded buffered record: %+v %v", rec, err)
		}
		if _, err := r.Read(context.Background()); err != io.EOF {
			t.Fatalf("end: %v", err)
		}
	}
}

func TestKafkaRetentionRangeAndNoAutomaticReset(t *testing.T) {
	s, _ := NewKafkaSource(map[string]any{"topic": "test"})
	config, err := s.buildSaramaConfig()
	if err != nil {
		t.Fatal(err)
	}
	if config.Consumer.Group.ResetInvalidOffsets || config.Consumer.Offsets.AutoCommit.Enable {
		t.Fatal("unsafe offset reset/auto-commit enabled")
	}
	for _, tc := range []struct {
		last, oldest, newest int64
		gap                  bool
	}{
		{-1, 0, 10, false}, {4, 5, 10, false}, {9, 5, 10, false}, {3, 5, 10, true}, {10, 5, 10, true},
	} {
		err := validateKafkaRetainedRange(0, tc.last, tc.oldest, tc.newest)
		if tc.gap {
			requireRetentionGap(t, err, "kafka")
		} else if err != nil {
			t.Fatal(err)
		}
	}
	requireRetentionGap(t, kafkaRetentionError(sarama.ErrOffsetOutOfRange), "kafka")
	if errors.Is(kafkaRetentionError(io.EOF), io.EOF) {
		t.Fatal("network EOF became source completion")
	}
}

func TestKafkaRetentionRangeFromBrokerOffsets(t *testing.T) {
	broker := sarama.NewMockBroker(t, 0)
	defer broker.Close()
	broker.SetHandlerByMap(map[string]sarama.MockResponse{
		"MetadataRequest": sarama.NewMockMetadataResponse(t).SetBroker(broker.Addr(), broker.BrokerID()).SetLeader("orders", 0, broker.BrokerID()),
		"OffsetRequest":   sarama.NewMockOffsetResponse(t).SetOffset("orders", 0, sarama.OffsetOldest, 5).SetOffset("orders", 0, sarama.OffsetNewest, 10),
	})
	config := sarama.NewConfig()
	config.Version = sarama.V2_1_0_0
	client, err := sarama.NewClient([]string{broker.Addr()}, config)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	r := &kafkaReader{source: &KafkaSource{topic: "orders"}, client: client}
	if err := r.validateRetainedOffsets(map[int32]int64{0: 4}); err != nil {
		t.Fatalf("last ACK 4 should resume at retained offset 5: %v", err)
	}
	for _, last := range []int64{3, 10} {
		requireRetentionGap(t, r.validateRetainedOffsets(map[int32]int64{0: last}), "kafka")
	}
}

func TestKafkaRetentionRebalanceUsesDurableACKNotCandidate(t *testing.T) {
	session := newFakeSession()
	defer session.cancel()
	session.claims = map[string][]int32{"orders": {0}}
	r := &kafkaReader{source: &KafkaSource{topic: "orders"}, startOffsets: map[int32]int64{0: 3, 1: 3},
		committedOffsets: map[int32]int64{0: 3}, sessions: map[int32]sarama.ConsumerGroupSession{0: session}}
	cp := core.Checkpoint{Position: json.RawMessage(`{"topic":"orders","offsets":{"0":7}}`)}
	if err := r.AckCheckpoint(context.Background(), cp); err != nil {
		t.Fatal(err)
	}
	if _, err := r.CheckpointForRecord(context.Background(), core.Record{Metadata: core.Metadata{Partition: 0, Offset: 10}}); err != nil {
		t.Fatal(err)
	}
	if err := (&kafkaHandler{reader: r}).Setup(session); err != nil {
		t.Fatal(err)
	}
	session.mu.Lock()
	defer session.mu.Unlock()
	if session.reset[0] != 8 || len(session.reset) != 1 {
		t.Fatalf("rebalance reset=%v; must use durable 7+1 and only claimed partition", session.reset)
	}
}

func TestPostgresSlotRetentionGap(t *testing.T) {
	for _, tc := range []struct {
		exists             bool
		restart, confirmed string
		gap                bool
	}{
		{true, "0/10", "0/20", false}, {false, "", "", true}, {true, "", "", true},
		{true, "0/30", "0/30", true}, {true, "0/10", "0/30", true},
	} {
		err := validatePGSlotRetention("0/20", tc.exists, tc.restart, tc.confirmed)
		if tc.gap {
			requireRetentionGap(t, err, "postgres_cdc")
		} else if err != nil {
			t.Fatal(err)
		}
	}
}

func TestPostgresExplicitWALLossIsTerminal(t *testing.T) {
	for _, err := range []error{
		&pgconn.PgError{Code: "58P01", Message: "requested WAL segment 0001 has already been removed"},
		&pgconn.PgError{Code: "55000", Message: "replication slot test has been invalidated"},
		&pgconn.PgError{Code: "42704", Message: "replication slot test does not exist"},
	} {
		requireRetentionGap(t, postgresRetentionError(err), "postgres_cdc")
	}
	if postgresRetentionError(io.EOF) != io.EOF {
		t.Fatal("disconnect mislabeled as lost WAL")
	}
}

func TestStreamingSourceRetentionAndNetworkEOFAreNotCompletion(t *testing.T) {
	for _, name := range []string{"mysql_cdc", "postgres_cdc"} {
		for _, terminal := range []bool{false, true} {
			records, errs := make(chan core.Record), make(chan error, 1)
			if terminal {
				errs <- retentionGap(name, "history no longer retained")
			} else {
				errs <- fmt.Errorf("network disconnected: %w", io.EOF)
			}
			var r core.RecordReader = &mysqlCDCRecordReader{records: records, errors: errs}
			if name == "postgres_cdc" {
				r = &pgCDCReader{records: records, errors: errs}
			}
			_, err := r.Read(context.Background())
			if terminal {
				requireRetentionGap(t, err, name)
			} else if err == nil || errors.Is(err, io.EOF) {
				t.Fatalf("%s network error became completion: %v", name, err)
			}
		}
	}
}

// Sarama Close returns residual consumer errors as well as LeaveGroup errors.
// Model that behavior while controlling the final session-teardown error.
type retentionCloseGroup struct {
	sarama.ConsumerGroup
	errors     chan error
	closeError error
	closeCount int
}

func (g *retentionCloseGroup) Errors() <-chan error { return g.errors }
func (g *retentionCloseGroup) Close() error {
	g.closeCount++
	close(g.errors)
	err := g.closeError
	for residual := range g.errors {
		err = residual
	}
	return err
}

type retentionCloseClient struct {
	sarama.Client
	closeError error
	closeCount int
}

func (c *retentionCloseClient) Close() error {
	c.closeCount++
	return c.closeError
}

func TestKafkaRetentionCloseSeparatesConsumptionAndResourceErrors(t *testing.T) {
	for _, resourceFailure := range []bool{false, true} {
		t.Run(fmt.Sprintf("resource-failure=%t", resourceFailure), func(t *testing.T) {
			group := &retentionCloseGroup{errors: make(chan error, 2)}
			client := &retentionCloseClient{}
			leaveErr, clientErr := errors.New("LeaveGroup failed"), errors.New("client release failed")
			if resourceFailure {
				group.closeError, client.closeError = leaveErr, clientErr
			}
			consumeCtx, cancel := context.WithCancel(context.Background())
			r := &kafkaReader{group: group, client: client, done: make(chan struct{}), errors: make(chan error, 4),
				consumeCancel: cancel, consumeDone: make(chan struct{})}
			go func() {
				<-consumeCtx.Done()
				// Error emitted while releasing the final session after stop.
				group.errors <- &sarama.ConsumerError{Topic: "orders", Partition: 0, Err: io.EOF}
				close(r.consumeDone)
			}()
			var wg sync.WaitGroup
			for i := 0; i < 2; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					err := r.Close()
					if resourceFailure {
						if !errors.Is(err, leaveErr) || !errors.Is(err, clientErr) {
							t.Errorf("lost actual closure error: %v", err)
						}
					} else if err != nil {
						t.Errorf("consumption error blocked closed runtime restart: %v", err)
					}
				}()
			}
			wg.Wait()
			if group.closeCount != 1 || client.closeCount != 1 || !r.isClosed() {
				t.Fatal("owned resources not closed exactly once")
			}
			ctx, ctxCancel := context.WithTimeout(context.Background(), time.Second)
			defer ctxCancel()
			_, err := r.Read(ctx)
			if err == nil || errors.Is(err, io.EOF) || !strings.Contains(err.Error(), "EOF") {
				t.Fatalf("lost retryable consumption diagnostic: %v", err)
			}
		})
	}
}

// Exercise the shipped source and real Sarama group/client over its wire mock.
// Live Redpanda restart remains covered by the mandatory Debezium E2E case.
func TestKafkaRetentionCloseAndReopenWire(t *testing.T) {
	broker := sarama.NewMockBroker(t, 0)
	defer broker.Close()
	expired := &sarama.FetchResponse{Version: 10}
	expired.AddError("orders", 0, sarama.ErrOffsetOutOfRange)
	responses := map[string]sarama.MockResponse{
		"MetadataRequest":        sarama.NewMockMetadataResponse(t).SetBroker(broker.Addr(), broker.BrokerID()).SetLeader("orders", 0, broker.BrokerID()),
		"OffsetRequest":          sarama.NewMockOffsetResponse(t).SetOffset("orders", 0, sarama.OffsetOldest, 0).SetOffset("orders", 0, sarama.OffsetNewest, 1),
		"FindCoordinatorRequest": sarama.NewMockFindCoordinatorResponse(t).SetCoordinator(sarama.CoordinatorGroup, "retention-group", broker),
		"JoinGroupRequest":       sarama.NewMockJoinGroupResponse(t).SetGroupProtocol(sarama.RangeBalanceStrategyName).SetMemberId("member"),
		"SyncGroupRequest":       sarama.NewMockSyncGroupResponse(t).SetMemberAssignment(&sarama.ConsumerGroupMemberAssignment{Topics: map[string][]int32{"orders": {0}}}),
		"OffsetFetchRequest":     sarama.NewMockOffsetFetchResponse(t).SetOffset("retention-group", "orders", 0, 0, "", sarama.ErrNoError),
		"HeartbeatRequest":       sarama.NewMockHeartbeatResponse(t),
		"LeaveGroupRequest":      sarama.NewMockLeaveGroupResponse(t),
		"FetchRequest":           sarama.NewMockWrapper(expired),
	}
	broker.SetHandlerByMap(responses)
	src, err := NewKafkaSource(map[string]any{"brokers": []any{broker.Addr()}, "topic": "orders", "group_id": "retention-group", "initial_offset": "oldest"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	opened, err := src.Open(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	r := opened.(*kafkaReader)
	defer r.Close()
	for len(r.group.Errors()) == 0 {
		select {
		case <-ctx.Done():
			t.Fatal("wire fixture did not queue a consumer error")
		case <-time.After(10 * time.Millisecond):
		}
	}
	if err := r.Close(); err != nil || !r.client.Closed() {
		t.Fatalf("wire group/client shutdown: closed=%t err=%v", r.client.Closed(), err)
	}
	_, err = r.Read(ctx)
	requireRetentionGap(t, err, "kafka")
	cp, err := r.Snapshot(ctx)
	if err != nil || string(cp.Position) != `{"topic":"orders","offsets":{}}` {
		t.Fatalf("closing advanced unacknowledged source offsets: %s %v", cp.Position, err)
	}
	responses["FetchRequest"] = sarama.NewMockSequence(
		sarama.NewMockFetchResponse(t, 1).SetMessage("orders", 0, 0, sarama.StringEncoder(`{"id":1,"version":1}`)),
		sarama.NewMockFetchResponse(t, 1))
	broker.SetHandlerByMap(responses)
	reopened, err := src.Open(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	rec, err := reopened.Read(ctx)
	if err != nil || rec.Data["id"] != float64(1) || rec.Data["version"] != float64(1) {
		t.Fatalf("reopened wire source key/version: %+v %v", rec, err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

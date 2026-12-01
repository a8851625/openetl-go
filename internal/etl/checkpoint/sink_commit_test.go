package checkpoint

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/a8851625/openetl-go/internal/etl/core"
)

type commitMetadataSink struct {
	metadata map[string]any
	err      error
}

func TestSinkWriteReceiptsFreezeAndCoverCheckpoint(t *testing.T) {
	records := []core.Record{
		{Data: map[string]any{"id": 1}, Metadata: core.Metadata{Table: "orders", Offset: 11}},
		{Data: map[string]any{"id": 2}, Metadata: core.Metadata{Table: "users", Offset: 22}},
	}
	native := map[string]any{"token": "first", "tables": map[string]any{"orders": 1}}
	s := commitMetadataSink{metadata: native}
	first, err := CaptureSinkWriteReceipt(t.Context(), s, records[:1])
	if err != nil {
		t.Fatal(err)
	}
	native["token"] = "second"
	native["tables"].(map[string]any)["orders"] = 999
	second, err := CaptureSinkWriteReceipt(t.Context(), s, records[1:])
	if err != nil {
		t.Fatal(err)
	}
	// The provider is now unavailable; the captured acknowledgements alone
	// must prove the two earlier writes, including their original tokens.
	s.err = errors.New("later failed write invalidated provider")
	meta, err := BuildSinkCommitMetadataFromReceipts(s, records, []SinkWriteReceipt{first, second}, "")
	if err != nil {
		t.Fatal(err)
	}
	if first.Native["token"] != "first" || first.Native["tables"].(map[string]any)["orders"] != json.Number("1") {
		t.Fatalf("first receipt was mutated: %#v", first)
	}
	if meta["record_count"] != 2 || meta["native"].(map[string]any)["token"] != "second" {
		t.Fatalf("legacy metadata: %#v", meta)
	}
	encoded, err := BuildEnvelope(json.RawMessage(`{"offset":22}`), nil, meta)
	if err != nil {
		t.Fatal(err)
	}
	env, ok, err := ParseEnvelope(encoded)
	if err != nil || !ok || len(env.SinkCommit["writes"].([]any)) != 2 {
		t.Fatalf("v1 envelope: %#v, %v", env, err)
	}
	for name, receipts := range map[string][]SinkWriteReceipt{
		"missing": {first}, "reordered": {second, first}, "duplicate": {first, first},
		"not acknowledged": {{Sink: s.Name(), RecordCount: 2, BatchSHA256: first.BatchSHA256}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := BuildSinkCommitMetadataFromReceipts(s, records, receipts, ""); err == nil {
				t.Fatal("unproven coverage accepted")
			}
		})
	}
	records[0].Data["id"] = 7
	if _, err := BuildSinkCommitMetadataFromReceipts(s, records, []SinkWriteReceipt{first, second}, ""); err == nil {
		t.Fatal("changed payload accepted")
	}
}

func TestSinkWriteReceiptRejectsUnpersistableMetadata(t *testing.T) {
	_, err := CaptureSinkWriteReceipt(t.Context(), commitMetadataSink{metadata: map[string]any{"token": make(chan int)}}, []core.Record{{}})
	if err == nil {
		t.Fatal("unpersistable provider metadata accepted")
	}
}

func (s commitMetadataSink) Name() string                               { return "commit-test" }
func (s commitMetadataSink) Open(context.Context) error                 { return nil }
func (s commitMetadataSink) Write(context.Context, []core.Record) error { return nil }
func (s commitMetadataSink) Close() error                               { return nil }
func (s commitMetadataSink) SinkCommitMetadata(context.Context) (map[string]any, error) {
	return s.metadata, s.err
}

func TestBuildSinkCommitMetadata(t *testing.T) {
	records := []core.Record{{
		Data:     map[string]any{"id": 7},
		Metadata: core.Metadata{Source: "kafka", Table: "orders", Partition: 2, Offset: 41},
	}}
	meta, err := BuildSinkCommitMetadata(context.Background(), commitMetadataSink{
		metadata: map[string]any{"transaction": "tx-7"},
	}, records, "sink-node")
	if err != nil {
		t.Fatalf("BuildSinkCommitMetadata: %v", err)
	}
	if meta["sink"] != "commit-test" || meta["node"] != "sink-node" || meta["record_count"] != 1 {
		t.Fatalf("metadata = %#v", meta)
	}
	if meta["last_batch_sha256"] == "" {
		t.Fatalf("missing batch digest: %#v", meta)
	}
	native, ok := meta["native"].(map[string]any)
	if !ok || native["transaction"] != "tx-7" {
		t.Fatalf("native metadata = %#v", meta["native"])
	}
}

func TestBuildSinkCommitMetadataFailure(t *testing.T) {
	_, err := BuildSinkCommitMetadata(context.Background(), commitMetadataSink{err: errors.New("commit token unavailable")}, nil, "")
	if err == nil {
		t.Fatal("BuildSinkCommitMetadata = nil error")
	}
}

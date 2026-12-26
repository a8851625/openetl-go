package source

import (
	"context"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/IBM/sarama"

	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/registry"
	"github.com/a8851625/openetl-go/internal/etl/sink"
)

func init() {
	registry.RegisterSource("kafka", func(config map[string]any) (core.Source, error) {
		return NewKafkaSource(config)
	})
}

type KafkaSource struct {
	name          string
	brokers       []string
	topic         string
	groupID       string
	format        string
	keyColumn     string
	valueColumn   string
	initialOffset string

	// onParseError controls what happens when a message fails to parse in the
	// configured format: "raw" (default, pre-existing: fall back to storing the
	// raw payload under data["value"]), "skip" (drop the message), or "dlq"
	// (route to the pipeline DLQ via the error channel so it lands in the DLQ
	// store with full context).
	onParseError string
	// expandKeyJSON unfolds a JSON-object message key into virtual __key_<col>
	// columns (e.g. the per-table PK JSON emitted by OpenETL CDC sinks).
	expandKeyJSON bool
	// tombstonePolicy controls records with a nil message value: "delete"
	// (treat as OpDelete; kafka log-compaction semantics) or "skip" (drop).
	tombstonePolicy string

	// Consumer fetch / throughput knobs (mapped to sarama.Config).
	fetchMinBytes       int // Consumer.Fetch.Min
	fetchMaxBytes       int // Consumer.Fetch.Default
	fetchMaxWaitMs      int // Consumer.MaxWaitTime
	channelBufferSize   int // ChannelBufferSize
	maxProcessingTimeMs int // Consumer.MaxProcessingTime
	maxOpenRequests     int // Net.MaxOpenRequests

	// Security
	saslUser      string
	saslPassword  string
	saslMechanism string
	tls           bool
	tlsSkipVerify bool
}

func NewKafkaSource(config map[string]any) (*KafkaSource, error) {
	s := &KafkaSource{
		name:                "kafka",
		format:              "json",
		groupID:             "etl-consumer",
		initialOffset:       "newest",
		fetchMinBytes:       1,           // sarama default
		fetchMaxBytes:       1024 * 1024, // 1MB, sarama default
		fetchMaxWaitMs:      500,         // sarama default (ms)
		channelBufferSize:   256,         // sarama default
		maxProcessingTimeMs: 100,         // sarama default (ms)
		maxOpenRequests:     5,           // sarama default
	}
	if v, ok := config["name"].(string); ok {
		s.name = v
	}
	s.brokers = append(s.brokers, readStringSlice(config, "brokers")...)
	if v, ok := config["topic"].(string); ok {
		s.topic = v
	}
	if v, ok := config["group_id"].(string); ok {
		s.groupID = v
	}
	if v, ok := config["format"].(string); ok {
		s.format = v
	}
	if v, ok := config["key_column"].(string); ok {
		s.keyColumn = v
	}
	if v, ok := config["value_column"].(string); ok {
		s.valueColumn = v
	}
	if v, ok := config["initial_offset"].(string); ok && (v == "oldest" || v == "newest") {
		s.initialOffset = v
	}
	if v, ok := config["on_parse_error"].(string); ok {
		switch v {
		case "raw", "skip", "dlq":
			s.onParseError = v
		default:
			return nil, fmt.Errorf("kafka on_parse_error must be raw, skip or dlq, got %q", v)
		}
	}
	if s.onParseError == "" {
		s.onParseError = "raw"
	}
	if v, ok := config["expand_key_json"].(bool); ok {
		s.expandKeyJSON = v
	}
	if v, ok := config["tombstone_policy"].(string); ok {
		switch v {
		case "delete", "skip":
			s.tombstonePolicy = v
		default:
			return nil, fmt.Errorf("kafka tombstone_policy must be delete or skip, got %q", v)
		}
	}
	if s.tombstonePolicy == "" {
		s.tombstonePolicy = "delete"
	}
	if v, ok := config["sasl_user"].(string); ok {
		s.saslUser = v
	}
	if v, ok := config["sasl_password"].(string); ok {
		s.saslPassword = v
	}
	if v, ok := config["sasl_mechanism"].(string); ok {
		s.saslMechanism = v
	}
	if v, ok := config["tls"].(bool); ok {
		s.tls = v
	}
	if v, ok := config["tls_skip_verify"].(bool); ok {
		s.tlsSkipVerify = v
	}
	// Consumer fetch / throughput knobs. Zero or negative values keep the
	// struct defaults (matching sarama.NewConfig) so existing pipelines stay
	// unchanged when the fields are omitted from YAML.
	if v := readInt(config, "fetch_min_bytes", 0); v > 0 {
		s.fetchMinBytes = v
	}
	if v := readInt(config, "fetch_max_bytes", 0); v > 0 {
		s.fetchMaxBytes = v
	}
	if v := readInt(config, "fetch_max_wait_ms", 0); v > 0 {
		s.fetchMaxWaitMs = v
	}
	if v := readInt(config, "channel_buffer_size", 0); v > 0 {
		s.channelBufferSize = v
	}
	if v := readInt(config, "max_processing_time_ms", 0); v > 0 {
		s.maxProcessingTimeMs = v
	}
	if v := readInt(config, "max_open_requests", 0); v > 0 {
		s.maxOpenRequests = v
	}
	if len(s.brokers) == 0 {
		s.brokers = []string{"localhost:9092"}
	}
	return s, nil
}

func (s *KafkaSource) Name() string { return s.name }

func (s *KafkaSource) buildSaramaConfig() (*sarama.Config, error) {
	config := sarama.NewConfig()
	config.Consumer.Return.Errors = true
	// The runner persists its checkpoint before acknowledging the consumer
	// group. Sarama's periodic auto-commit would advance the broker offset
	// while records are still in flight, so it must remain disabled.
	config.Consumer.Offsets.AutoCommit.Enable = false
	// Expired/truncated offsets must fail visibly, never jump to Initial.
	config.Consumer.Group.ResetInvalidOffsets = false
	config.Version = sarama.V2_1_0_0

	if s.initialOffset == "oldest" {
		config.Consumer.Offsets.Initial = sarama.OffsetOldest
	} else {
		config.Consumer.Offsets.Initial = sarama.OffsetNewest
	}

	// Apply consumer fetch / throughput knobs before Validate().
	if s.fetchMinBytes > 0 {
		config.Consumer.Fetch.Min = int32(s.fetchMinBytes)
	}
	if s.fetchMaxBytes > 0 {
		config.Consumer.Fetch.Default = int32(s.fetchMaxBytes)
	}
	if s.fetchMaxWaitMs > 0 {
		config.Consumer.MaxWaitTime = time.Duration(s.fetchMaxWaitMs) * time.Millisecond
	}
	if s.channelBufferSize > 0 {
		config.ChannelBufferSize = s.channelBufferSize
	}
	if s.maxProcessingTimeMs > 0 {
		config.Consumer.MaxProcessingTime = time.Duration(s.maxProcessingTimeMs) * time.Millisecond
	}
	if s.maxOpenRequests > 0 {
		config.Net.MaxOpenRequests = s.maxOpenRequests
	}

	if s.saslUser != "" {
		config.Net.SASL.Enable = true
		config.Net.SASL.User = s.saslUser
		config.Net.SASL.Password = s.saslPassword
		switch s.saslMechanism {
		case "SCRAM-SHA-256", "scram-sha-256":
			config.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient {
				return sink.NewSCRAMClient(sha256.New)
			}
			config.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA256
		case "SCRAM-SHA-512", "scram-sha-512":
			config.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient {
				return sink.NewSCRAMClient(sha512.New)
			}
			config.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA512
		default:
			config.Net.SASL.Mechanism = sarama.SASLTypePlaintext
		}
	}

	if s.tls {
		config.Net.TLS.Enable = true
		config.Net.TLS.Config = &tls.Config{
			InsecureSkipVerify: s.tlsSkipVerify,
		}
	}

	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("invalid kafka config: %w", err)
	}
	return config, nil
}

func (s *KafkaSource) Open(ctx context.Context, cp *core.Checkpoint) (core.RecordReader, error) {
	if err := s.ValidateCheckpoint(ctx, cp); err != nil {
		return nil, err
	}
	config, err := s.buildSaramaConfig()
	if err != nil {
		return nil, err
	}

	client, err := sarama.NewClient(s.brokers, config)
	if err != nil {
		return nil, fmt.Errorf("create kafka client: %w", err)
	}
	group, err := sarama.NewConsumerGroupFromClient(s.groupID, client)
	if err != nil {
		client.Close()
		return nil, fmt.Errorf("create consumer group (brokers %v, group %s): %w", s.brokers, s.groupID, err) // P5-15: WHERE context
	}

	reader := &kafkaReader{
		source:           s,
		group:            group,
		client:           client,
		saramaConfig:     config,
		records:          make(chan core.Record, 1024),
		errors:           make(chan error, 64),
		done:             make(chan struct{}),
		closeOnce:        sync.Once{},
		offsets:          make(map[int32]int64),
		committedOffsets: make(map[int32]int64),
		sessions:         make(map[int32]sarama.ConsumerGroupSession),
		cpInitial:        cp,
	}

	if cp != nil && len(cp.Position) > 0 && string(cp.Position) != "{}" {
		var pos kafkaPosition
		if err := json.Unmarshal(cp.Position, &pos); err == nil && len(pos.Offsets) > 0 {
			reader.startOffsets = pos.Offsets
			for p, off := range pos.Offsets {
				reader.committedOffsets[p] = off
			}
			if err := reader.validateRetainedOffsets(pos.Offsets); err != nil {
				group.Close()
				client.Close()
				return nil, err
			}
		}
	}

	// Close cancels only after the runner has reached its durability boundary.
	consumeCtx, consumeCancel := context.WithCancel(ctx)
	reader.consumeCancel = consumeCancel
	reader.consumeDone = make(chan struct{})
	handler := &kafkaHandler{reader: reader}

	go func() {
		defer close(reader.consumeDone)
		defer close(reader.records)
		// Reconnect loop: on transient errors, retry after backoff.
		backoff := time.Second
		const maxBackoff = 30 * time.Second
		for {
			select {
			case <-reader.done:
				return
			default:
			}

			consumeErr := group.Consume(consumeCtx, []string{s.topic}, handler)
			if consumeErr != nil {
				if ctx.Err() != nil || reader.isClosed() {
					return
				}
				reported := kafkaRetentionError(consumeErr)
				var actionable *core.CheckpointValidationError
				if errors.As(reported, &actionable) {
					select {
					case reader.errors <- reported:
					case <-reader.done:
					case <-ctx.Done():
					}
					return
				}
				select {
				case reader.errors <- reported:
				default:
				}
				select {
				case <-consumeCtx.Done():
					return
				case <-time.After(backoff):
				case <-reader.done:
					return
				}
				backoff *= 2
				if backoff > maxBackoff {
					backoff = maxBackoff
				}
				continue
			}

			if ctx.Err() != nil || reader.isClosed() {
				return
			}
			backoff = time.Second
		}
	}()

	return reader, nil
}

type kafkaHandler struct {
	reader *kafkaReader
}

func (h *kafkaHandler) Setup(sess sarama.ConsumerGroupSession) error {
	h.reader.mu.Lock()
	defer h.reader.mu.Unlock()
	for _, partitions := range sess.Claims() {
		for _, p := range partitions {
			h.reader.sessions[p] = sess
		}
	}
	if h.reader.startOffsets != nil {
		claimed := make(map[int32]int64)
		for _, p := range sess.Claims()[h.reader.source.topic] {
			if off, ok := h.reader.startOffsets[p]; ok {
				claimed[p] = off
			}
		}
		if err := h.reader.validateRetainedOffsets(claimed); err != nil {
			return err
		}
		for partition, off := range claimed {
			sess.ResetOffset(h.reader.source.topic, partition, off+1, "")
			sess.MarkOffset(h.reader.source.topic, partition, off+1, "")
		}
	}
	return nil
}

func (h *kafkaHandler) Cleanup(sarama.ConsumerGroupSession) error {
	h.reader.mu.Lock()
	h.reader.sessions = make(map[int32]sarama.ConsumerGroupSession)
	h.reader.mu.Unlock()
	return nil
}

func (h *kafkaHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case msg, ok := <-claim.Messages():
			if !ok {
				return nil
			}
			rec := core.Record{
				Operation: core.OpInsert,
				Metadata: core.Metadata{
					Source:      h.reader.source.name,
					SourceType:  core.SourceTypeKafka,
					SourcePhase: "stream",
					Table:       h.reader.source.topic,
					Timestamp:   msg.Timestamp,
					Partition:   msg.Partition,
					Offset:      msg.Offset,
				},
			}
			if msg.Value != nil {
				rec.Metadata.RawPayload = append([]byte(nil), msg.Value...)
			}
			// CH-C3: headers join the unified event identity (key/timestamp/
			// partition/offset). Copied defensively — sarama reuses buffers.
			if len(msg.Headers) > 0 {
				hdrs := make(map[string][]byte, len(msg.Headers))
				for _, h := range msg.Headers {
					if h == nil || len(h.Key) == 0 {
						continue
					}
					hdrs[string(h.Key)] = append([]byte(nil), h.Value...)
				}
				if len(hdrs) > 0 {
					rec.Metadata.Headers = hdrs
				}
			}

			data := make(map[string]any)
			if h.reader.source.keyColumn != "" && msg.Key != nil {
				data[h.reader.source.keyColumn] = string(msg.Key)
			}
			if msg.Key != nil {
				rec.Metadata.Key = string(msg.Key)
				rec.Metadata.PrimaryKeyColumns = primaryKeyColumnsFromKafkaKey(msg.Key)
			}

			if msg.Value == nil {
				// Tombstone (log-compaction delete marker).
				if h.reader.source.tombstonePolicy == "skip" {
					continue
				}
				rec.Operation = core.OpDelete
				rec.Data = map[string]any{"__tombstone": true}
				h.reader.mu.Lock()
				if current, ok := h.reader.offsets[msg.Partition]; !ok || msg.Offset > current {
					h.reader.offsets[msg.Partition] = msg.Offset
				}
				h.reader.mu.Unlock()
				select {
				case h.reader.records <- rec:
				case <-session.Context().Done():
					return nil
				case <-h.reader.done:
					return nil
				}
				continue
			}

			parseOK := true
			switch {
			case h.reader.source.format == "canal_json":
				parseOK = tryCanalJSON(msg.Value, &rec, data)
			case h.reader.source.format == "envelope":
				// Two envelope shapes are accepted:
				//  1. Debezium-style (emitted by the kafka sink since the schema
				//     propagation change): {payload:{before,after,source,op,ts_ms},
				//     schema:{fields:[{field:after,fields:[{field:col,type:...}]}]}}.
				//     Preferred: restores op/before/after and column types from schema.
				//  2. Legacy OpenETL envelope: {event_id,op,table,key,data,timestamp,
				//     column_types}.
				if tryDebeziumEnvelope(msg.Value, &rec, data) {
					// populated above
				} else {
					var env struct {
						EventID           string            `json:"event_id"`
						Op                string            `json:"op"`
						Table             string            `json:"table"`
						Key               string            `json:"key"`
						Data              map[string]any    `json:"data"`
						Before            map[string]any    `json:"before"`
						Timestamp         string            `json:"timestamp"`
						ColumnTypes       map[string]string `json:"column_types"`
						PrimaryKeyColumns []string          `json:"primary_key_columns"`
					}
					if err := json.Unmarshal(msg.Value, &env); err == nil && env.Data != nil {
						rec.Metadata.FormatContractID = core.FormatContractOpenETLEnvelopeV1
						switch env.Op {
						case "UPDATE":
							rec.Operation = core.OpUpdate
						case "DELETE":
							rec.Operation = core.OpDelete
						default:
							rec.Operation = core.OpInsert
						}
						if env.Table != "" {
							rec.Metadata.Table = env.Table
						}
						if env.Key != "" {
							rec.Metadata.Key = env.Key
							if len(env.PrimaryKeyColumns) == 0 {
								rec.Metadata.PrimaryKeyColumns = primaryKeyColumnsFromKafkaKey([]byte(env.Key))
							}
						}
						if len(env.PrimaryKeyColumns) > 0 {
							rec.Metadata.PrimaryKeyColumns = append([]string(nil), env.PrimaryKeyColumns...)
						}
						if env.Before != nil {
							rec.Before = env.Before
							rec.Metadata.BeforeImageState = core.BeforeImageStateFull
						}
						if len(env.ColumnTypes) > 0 {
							rec.Metadata.ColumnTypes = env.ColumnTypes
						}
						for k, v := range env.Data {
							data[k] = v
						}
					} else {
						data["value"] = string(msg.Value)
					}
				}
			case h.reader.source.format == "json" && h.reader.source.valueColumn == "":
				var parsed map[string]any
				if err := json.Unmarshal(msg.Value, &parsed); err == nil {
					for k, v := range parsed {
						data[k] = v
					}
				} else {
					parseOK = false
				}
			case h.reader.source.valueColumn != "":
				data[h.reader.source.valueColumn] = string(msg.Value)
			default:
				data["value"] = string(msg.Value)
			}

			if !parseOK {
				switch h.reader.source.onParseError {
				case "skip":
					continue
				case "dlq":
					data["value"] = string(msg.Value)
					rec.Rejection = &core.RecordRejection{
						Code:        "kafka_message_parse_failed",
						Message:     fmt.Sprintf("kafka message parse failed (format %s, topic %s partition %d offset %d)", h.reader.source.format, msg.Topic, msg.Partition, msg.Offset),
						Class:       core.ErrorClassData,
						Remediation: "fix the producer payload for the configured format, then inspect or replay the durable DLQ item; use on_parse_error=raw only for an explicitly append-only raw path",
					}
				default: // raw: pre-existing behavior
					data["value"] = string(msg.Value)
				}
			}

			// Optional: expand a JSON-object message key into virtual __key_<col>
			// columns (e.g. the per-table PK JSON emitted by OpenETL CDC sinks).
			if h.reader.source.expandKeyJSON && msg.Key != nil {
				var keyObj map[string]any
				if err := json.Unmarshal(msg.Key, &keyObj); err == nil {
					for k, v := range keyObj {
						data["__key_"+k] = v
					}
				}
			}

			rec.Data = data

			h.reader.mu.Lock()
			if current, ok := h.reader.offsets[msg.Partition]; !ok || msg.Offset > current {
				h.reader.offsets[msg.Partition] = msg.Offset
			}
			h.reader.mu.Unlock()

			select {
			case h.reader.records <- rec:
			case <-session.Context().Done():
				return nil
			case <-h.reader.done:
				return nil
			}
		case <-session.Context().Done():
			return nil
		case <-h.reader.done:
			return nil
		}
	}
}

type kafkaReader struct {
	source           *KafkaSource
	group            sarama.ConsumerGroup
	client           sarama.Client
	saramaConfig     *sarama.Config
	records          chan core.Record
	errors           chan error
	done             chan struct{}
	closed           bool
	closeOnce        sync.Once
	closeErr         error
	consumeCancel    context.CancelFunc
	consumeDone      chan struct{}
	mu               sync.Mutex
	offsets          map[int32]int64
	committedOffsets map[int32]int64
	sessions         map[int32]sarama.ConsumerGroupSession
	startOffsets     map[int32]int64
	cpInitial        *core.Checkpoint
}

func (r *kafkaReader) isClosed() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.closed
}

func (r *kafkaReader) Read(ctx context.Context) (core.Record, error) {
	select {
	case err := <-r.errors:
		return core.Record{}, kafkaRetentionError(err)
	default:
	}
	groupErrors := r.consumerGroupErrors()
	select {
	case rec, ok := <-r.records:
		if !ok {
			return core.Record{}, fmt.Errorf("kafka stream closed")
		}
		return rec, nil
	case err := <-r.errors:
		return core.Record{}, kafkaRetentionError(err)
	case err, ok := <-groupErrors:
		if !ok || err == nil {
			return core.Record{}, fmt.Errorf("kafka consumer group closed")
		}
		// Broker disconnects are often reported as io.EOF. Do not wrap that
		// sentinel: pipeline.handleReadError treats io.EOF as a finite source
		// completion, while Kafka must reconnect and continue streaming.
		return core.Record{}, kafkaRetentionError(err)
	case <-ctx.Done():
		return core.Record{}, ctx.Err()
	}
}

func (r *kafkaReader) consumerGroupErrors() <-chan error {
	if r.group == nil {
		return nil
	}
	return r.group.Errors()
}

func (r *kafkaReader) ReadBatch(ctx context.Context, n int) ([]core.Record, error) {
	var batch []core.Record
	timeout := time.After(5 * time.Second)
	for i := 0; i < n; i++ {
		select {
		case rec, ok := <-r.records:
			if !ok {
				return batch, nil
			}
			batch = append(batch, rec)
		case <-timeout:
			return batch, nil
		case <-ctx.Done():
			return batch, ctx.Err()
		}
	}
	return batch, nil
}

func (r *kafkaReader) Snapshot(ctx context.Context) (core.Checkpoint, error) {
	r.mu.Lock()
	snapshot := make(map[int32]int64, len(r.committedOffsets))
	for k, v := range r.committedOffsets {
		snapshot[k] = v
	}
	r.mu.Unlock()

	pos := kafkaPosition{Topic: r.source.topic, Offsets: snapshot}
	raw, err := json.Marshal(pos)
	if err != nil {
		return core.Checkpoint{}, fmt.Errorf("marshal kafka position: %w", err)
	}
	return core.Checkpoint{
		Source:    r.source.name,
		Position:  raw,
		Timestamp: time.Now(),
	}, nil
}

// CheckpointForRecord merges the record's offset into the durable-checkpoint
// candidate map
// so multi-partition batches don't lose other partitions' progress. Only the
// given record's partition advances; other partitions keep their last
// committed value (NOT the read-ahead offset), preventing checkpoint skips.
// It deliberately has no Sarama side effects. AckCheckpoint performs the
// external consumer-group acknowledgement after the checkpoint store returns
// successfully.
func (r *kafkaReader) CheckpointForRecord(ctx context.Context, rec core.Record) (core.Checkpoint, error) {
	partition := rec.Metadata.Partition
	offset := rec.Metadata.Offset

	r.mu.Lock()
	if current, ok := r.committedOffsets[partition]; !ok || offset > current {
		r.committedOffsets[partition] = offset
	}
	snapshot := make(map[int32]int64, len(r.committedOffsets))
	for k, v := range r.committedOffsets {
		snapshot[k] = v
	}
	r.mu.Unlock()

	pos := kafkaPosition{
		Topic:   r.source.topic,
		Offsets: snapshot,
	}
	raw, err := json.Marshal(pos)
	if err != nil {
		return core.Checkpoint{}, fmt.Errorf("marshal kafka checkpoint: %w", err)
	}
	return core.Checkpoint{
		Source:    r.source.name,
		Position:  raw,
		Timestamp: time.Now(),
	}, nil
}

// AckCheckpoint acknowledges the Kafka consumer-group offsets represented by
// a checkpoint. It is called only after the checkpoint store has durably saved
// the same source position. Missing consumer sessions are treated as an error:
// silently skipping the external acknowledgement would make the ordering
// contract unverifiable and could strand the checkpoint at a rebalance.
func (r *kafkaReader) AckCheckpoint(ctx context.Context, cp core.Checkpoint) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var pos kafkaPosition
	if len(cp.Position) == 0 || !json.Valid(cp.Position) {
		return fmt.Errorf("kafka checkpoint position is not valid JSON")
	}
	if err := json.Unmarshal(cp.Position, &pos); err != nil {
		return fmt.Errorf("decode kafka checkpoint: %w", err)
	}
	if pos.Topic != "" && pos.Topic != r.source.topic {
		return fmt.Errorf("kafka checkpoint topic %q does not match source topic %q", pos.Topic, r.source.topic)
	}
	if len(pos.Offsets) == 0 {
		return nil
	}

	type pendingMark struct {
		session   sarama.ConsumerGroupSession
		partition int32
		offset    int64
	}
	r.mu.Lock()
	// This method is invoked only after the SQL checkpoint has been saved.
	// Rebalances must use that durable position, not the original startup CP
	// or CheckpointForRecord's candidate/read-ahead map.
	if r.startOffsets == nil {
		r.startOffsets = make(map[int32]int64)
	}
	for p, off := range pos.Offsets {
		r.startOffsets[p] = off
	}
	marks := make([]pendingMark, 0, len(pos.Offsets))
	for partition, lastOffset := range pos.Offsets {
		session, ok := r.sessions[partition]
		if !ok || session == nil {
			r.mu.Unlock()
			return fmt.Errorf("kafka consumer session unavailable for partition %d", partition)
		}
		marks = append(marks, pendingMark{
			session:   session,
			partition: partition,
			offset:    lastOffset + 1,
		})
	}
	r.mu.Unlock()

	// A ConsumerGroupSession usually owns all partitions in this reader. Mark
	// every partition first, then commit once per distinct session. Sarama's
	// session values are pointers in production; the small identity helper also
	// keeps tests with value-backed fakes safe.
	committed := make([]sarama.ConsumerGroupSession, 0, len(marks))
	for _, mark := range marks {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := mark.session.Context().Err(); err != nil {
			return fmt.Errorf("kafka consumer session ended before checkpoint ack for partition %d: %w", mark.partition, err)
		}
		mark.session.MarkOffset(r.source.topic, mark.partition, mark.offset, "")
		duplicate := false
		for _, existing := range committed {
			if sameConsumerSession(existing, mark.session) {
				duplicate = true
				break
			}
		}
		if !duplicate {
			committed = append(committed, mark.session)
		}
	}
	for _, session := range committed {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := session.Context().Err(); err != nil {
			return fmt.Errorf("kafka consumer session ended before offset commit: %w", err)
		}
		session.Commit()
		select {
		case err, ok := <-r.consumerGroupErrors():
			if ok && err != nil {
				return fmt.Errorf("commit kafka consumer-group offset: %w", err)
			}
		default:
		}
	}
	return nil
}

func sameConsumerSession(a, b sarama.ConsumerGroupSession) bool {
	// Sarama's concrete session is a pointer. Non-pointer implementations are
	// conservatively treated as distinct so this helper never relies on an
	// interface's dynamic value being comparable.
	av := reflect.ValueOf(a)
	bv := reflect.ValueOf(b)
	if !av.IsValid() || !bv.IsValid() || av.Type() != bv.Type() {
		return false
	}
	if av.Kind() != reflect.Pointer {
		return false
	}
	return av.Pointer() == bv.Pointer()
}

func (r *kafkaReader) Close() error {
	r.closeOnce.Do(func() {
		r.mu.Lock()
		r.closed = true
		r.mu.Unlock()
		close(r.done)
		if r.consumeCancel != nil {
			r.consumeCancel()
		}
		if r.consumeDone != nil {
			// Consume returns after claims, cleanup and heartbeat have stopped.
			// LeaveGroup/client closure must not race that session teardown.
			<-r.consumeDone
		}
		if r.group != nil {
			// Sarama Close drains Errors and returns the last queued *consume*
			// error as if resource closure failed. Collect those after Consume
			// has stopped; preserve them on the reader's diagnostic channel.
			groupErrors := r.group.Errors()
		drain:
			for {
				select {
				case consumeErr, ok := <-groupErrors:
					if !ok {
						break drain
					}
					if consumeErr != nil {
						select {
						case r.errors <- kafkaRetentionError(consumeErr):
						default:
						}
					}
				default:
					break drain
				}
			}
			if err := r.group.Close(); err != nil {
				r.closeErr = fmt.Errorf("close kafka consumer group: %w", err)
			}
		}
		// NewConsumerGroupFromClient does not own the client. Always release
		// it, including when LeaveGroup fails, and retain the actual error.
		if r.client != nil {
			if err := r.client.Close(); err != nil {
				r.closeErr = errors.Join(r.closeErr, fmt.Errorf("close kafka client: %w", err))
			}
		}
	})
	return r.closeErr
}

type kafkaPosition struct {
	Topic   string          `json:"topic"`
	Offsets map[int32]int64 `json:"offsets"`
}

// asMapKV is a local map[string]any type assertion helper.
func asMapKV(v any) (map[string]any, bool) {
	m, ok := v.(map[string]any)
	return m, ok
}

// debeziumOp maps a Debezium op code to a core operation.
func debeziumOp(v any) core.OpType {
	s, _ := v.(string)
	switch s {
	case "u":
		return core.OpUpdate
	case "d":
		return core.OpDelete
	default: // c (create), r (read/snapshot), or anything else
		return core.OpInsert
	}
}

// columnTypesFromConnectSchemaKV mirrors the debezium_cdc transform: it walks
// schema.fields[] for the named row field (after/before) and returns
// field-name -> Connect primitive type, which downstream sinks pass to
// MapSourceType to derive target DDL.
func columnTypesFromConnectSchemaKV(schema map[string]any, rowField string) map[string]string {
	fields, ok := schema["fields"].([]any)
	if !ok {
		return nil
	}
	for _, item := range fields {
		fm, ok := asMapKV(item)
		if !ok {
			continue
		}
		name, _ := fm["field"].(string)
		if name != rowField {
			continue
		}
		nested, ok := fm["fields"].([]any)
		if !ok {
			continue
		}
		out := make(map[string]string, len(nested))
		for _, nf := range nested {
			nfm, ok := asMapKV(nf)
			if !ok {
				continue
			}
			fn, _ := nfm["field"].(string)
			if fn == "" {
				continue
			}
			typ, _ := nfm["type"].(string)
			if logical, _ := nfm["name"].(string); logical != "" && logical != fn {
				typ = logical
			}
			if typ != "" {
				out[fn] = typ
			}
		}
		if len(out) > 0 {
			return out
		}
	}
	return nil
}

// tryCanalJSON parses an Alibaba canal JSON flat message
// (https://github.com/alibaba/canal, the canal server's MQ producer mode):
//
//	{"type":"INSERT","database":"db","table":"t","ts":...,"es":...,
//	 "sqlType":{...},"mysqlType":{...},"data":[{...}],"old":[{...}]}
//
// Each data element becomes one record. Canal flat messages are
// single-event, so this parser handles the common per-message single row;
// multi-row array messages are unsupported (canal server emits one message
// per row in flat mode by default). DDL/query messages return false so the
// caller's on_parse_error policy applies (or a downstream DDL-aware
// transform sees the raw payload).
func tryCanalJSON(raw []byte, rec *core.Record, data map[string]any) bool {
	var env struct {
		Type      string            `json:"type"`
		Database  string            `json:"database"`
		Table     string            `json:"table"`
		SQL       string            `json:"sql"`
		IsDDL     bool              `json:"isDdl"`
		PKs       []string          `json:"pkNames"`
		SQLType   map[string]int32  `json:"sqlType"`
		MySQLType map[string]string `json:"mysqlType"`
		Data      []map[string]any  `json:"data"`
		Old       json.RawMessage   `json:"old"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return false
	}
	switch env.Type {
	case "INSERT":
		rec.Operation = core.OpInsert
	case "UPDATE":
		rec.Operation = core.OpUpdate
	case "DELETE":
		rec.Operation = core.OpDelete
	case "TRUNCATE", "REPLACE", "ALTER", "CREATE", "ERASE", "QUERY", "DDL":
		// DDL and non-DML messages: let the caller's policy decide.
		return false
	default:
		return false
	}
	if len(env.Data) == 0 {
		return false
	}
	// Single-row messages only: multi-row arrays would need batch emission
	// which ConsumeClaim's single-record shape cannot express here.
	if len(env.Data) > 1 {
		return false
	}
	rec.Metadata.FormatContractID = core.FormatContractCanalJSONV1
	for k, v := range env.Data[0] {
		data[k] = v
	}
	if env.Database != "" {
		rec.Metadata.Database = env.Database
	}
	if env.Table != "" {
		rec.Metadata.Table = env.Table
	}
	if rec.Operation == core.OpUpdate {
		before, state := parseCanalBeforeImage(env.Old, env.PKs)
		rec.Before = before
		rec.Metadata.BeforeImageState = state
	}
	// mysqlType carries declared column types (e.g. "bigint", "varchar(32)") —
	// the same ColumnTypes contract mysql_batch/canal-driven sources fill, so
	// auto_create sinks resolve real source types instead of name hints.
	if len(env.MySQLType) > 0 {
		rec.Metadata.ColumnTypes = env.MySQLType
	}
	if len(env.PKs) > 0 {
		rec.Metadata.PrimaryKeyColumns = append([]string(nil), env.PKs...)
		key := make(map[string]any, len(env.PKs))
		for _, pk := range env.PKs {
			v, ok := data[pk]
			if rec.Operation == core.OpUpdate && canalBeforeStateUsable(rec.Metadata.BeforeImageState) {
				if oldValue, exists := rec.Before[pk]; exists {
					v, ok = oldValue, true
				}
			}
			if ok {
				key[pk] = v
			}
		}
		if len(key) > 0 {
			if b, err := json.Marshal(key); err == nil {
				rec.Metadata.Key = string(b)
			}
		}
	}
	return true
}

// parseCanalBeforeImage preserves the original old-array state. Canal v1 old
// maps contain only changed columns; an explicit empty/partial object is
// therefore usable, while an absent/null/empty-array/invalid old value cannot
// prove UPDATE identity and must fail closed in core.RecordIdentity.
func parseCanalBeforeImage(raw json.RawMessage, primaryKeys []string) (map[string]any, core.BeforeImageState) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return nil, core.BeforeImageStateAbsent
	}
	if trimmed == "null" {
		return nil, core.BeforeImageStateNull
	}
	var rows []map[string]any
	if err := json.Unmarshal(raw, &rows); err != nil || len(rows) > 1 {
		return nil, core.BeforeImageStateInvalid
	}
	if len(rows) == 0 {
		return nil, core.BeforeImageStateEmptyArray
	}
	before := rows[0]
	if len(before) == 0 {
		return before, core.BeforeImageStatePresentEmpty
	}
	for _, primaryKey := range primaryKeys {
		if _, ok := before[primaryKey]; !ok {
			return before, core.BeforeImageStatePartial
		}
	}
	return before, core.BeforeImageStateFull
}

func canalBeforeStateUsable(state core.BeforeImageState) bool {
	switch state {
	case core.BeforeImageStatePresentEmpty, core.BeforeImageStatePartial, core.BeforeImageStateFull:
		return true
	default:
		return false
	}
}

// tryDebeziumEnvelope parses a Debezium-style envelope written by the kafka
// sink. Returns true when it recognized and populated the record; false lets
// the caller fall back to the legacy OpenETL envelope.
func tryDebeziumEnvelope(raw []byte, rec *core.Record, data map[string]any) bool {
	var root map[string]any
	if err := json.Unmarshal(raw, &root); err != nil {
		return false
	}
	payload, ok := asMapKV(root["payload"])
	if !ok {
		return false
	}
	// Require the Debezium marker: payload must carry op (and usually after/before).
	if _, ok := payload["op"]; !ok {
		return false
	}
	rec.Metadata.FormatContractID = core.FormatContractDebeziumEnvelopeV1
	rec.Operation = debeziumOp(payload["op"])
	if after, ok := asMapKV(payload["after"]); ok {
		for k, v := range after {
			data[k] = v
		}
	}
	if before, ok := asMapKV(payload["before"]); len(before) > 0 && ok {
		rec.Before = before
		rec.Metadata.BeforeImageState = core.BeforeImageStateFull
	}
	if src, ok := asMapKV(payload["source"]); ok {
		if db, ok := src["db"].(string); ok && db != "" {
			rec.Metadata.Database = db
		}
		if tbl, ok := src["table"].(string); ok && tbl != "" {
			rec.Metadata.Table = tbl
		}
		// Note: source.event_id is a dedup-only identifier emitted by the kafka
		// sink; it is NOT the per-table primary key. The per-table PK JSON object
		// travels in the Kafka message key (msg.Key), which ConsumeClaim already
		// restored into rec.Metadata.Key at line ~331. Overwriting it here with
		// event_id would break pk_columns_from_metadata downstream (DELETE
		// records would lose their complete identity and fail closed before
		// reaching a metadata-PK sink).
		if file, ok := src["file"].(string); ok && file != "" {
			rec.Metadata.BinlogFile = file
		}
		if pos, ok := src["pos"].(float64); ok {
			rec.Metadata.BinlogPos = uint32(pos)
		}
		if columns := stringSliceKV(src["primary_key_columns"]); len(columns) > 0 {
			rec.Metadata.PrimaryKeyColumns = columns
		}
	}
	if schema, ok := asMapKV(root["schema"]); ok {
		if ct := columnTypesFromConnectSchemaKV(schema, "after"); len(ct) > 0 {
			rec.Metadata.ColumnTypes = ct
		}
	}
	if len(data) == 0 {
		data["value"] = string(raw)
	}
	return true
}

func stringSliceKV(value any) []string {
	items, ok := value.([]any)
	if !ok {
		if strings, ok := value.([]string); ok {
			return append([]string(nil), strings...)
		}
		return nil
	}
	result := make([]string, 0, len(items))
	for _, item := range items {
		text, ok := item.(string)
		if !ok {
			return nil
		}
		result = append(result, text)
	}
	return result
}

// primaryKeyColumnsFromKafkaKey extracts the complete field declaration from
// the JSON-object key used by Debezium/OpenETL envelopes. Schemaful Kafka
// Connect keys prefer schema.fields; schemaless keys use the payload/object
// field set. Scalar keys cannot prove a metadata-PK declaration.
func primaryKeyColumnsFromKafkaKey(raw []byte) []string {
	value := strings.TrimSpace(string(raw))
	if value == "" {
		return nil
	}
	var decoded any
	for attempts := 0; attempts < 2; attempts++ {
		if err := json.Unmarshal([]byte(value), &decoded); err != nil {
			return nil
		}
		if nested, ok := decoded.(string); ok {
			value = strings.TrimSpace(nested)
			continue
		}
		break
	}
	object, ok := decoded.(map[string]any)
	if !ok {
		return nil
	}
	if schema, ok := object["schema"].(map[string]any); ok {
		if fields, ok := schema["fields"].([]any); ok {
			columns := make([]string, 0, len(fields))
			for _, fieldValue := range fields {
				field, ok := fieldValue.(map[string]any)
				if !ok {
					return nil
				}
				name, ok := field["field"].(string)
				if !ok || strings.TrimSpace(name) == "" {
					return nil
				}
				columns = append(columns, name)
			}
			if len(columns) > 0 {
				return columns
			}
		}
	}
	if payload, ok := object["payload"].(map[string]any); ok {
		object = payload
	} else if key, ok := object["key"].(map[string]any); ok && len(object) == 1 {
		object = key
	}
	columns := make([]string, 0, len(object))
	for column := range object {
		if strings.TrimSpace(column) != "" && column != "schema" {
			columns = append(columns, column)
		}
	}
	sort.Strings(columns)
	return columns
}

func kafkaRetentionError(err error) error {
	if errors.Is(err, sarama.ErrOffsetOutOfRange) || errors.Is(err, sarama.ErrUnknownTopicOrPartition) {
		return retentionGap("kafka", "Kafka source position is outside the retained partition range or the topic/partition no longer exists")
	}
	var actionable *core.CheckpointValidationError
	if errors.As(err, &actionable) {
		return err
	}
	if err == nil {
		return fmt.Errorf("kafka stream closed")
	}
	// Network EOF is a retryable connector error, never finite-source EOF.
	return fmt.Errorf("kafka consumer group: %v", err)
}

func (r *kafkaReader) validateRetainedOffsets(offsets map[int32]int64) error {
	if r.client == nil {
		return nil
	} // isolated handler tests only
	for partition, last := range offsets {
		oldest, err := r.client.GetOffset(r.source.topic, partition, sarama.OffsetOldest)
		if err != nil {
			return kafkaRetentionError(err)
		}
		newest, err := r.client.GetOffset(r.source.topic, partition, sarama.OffsetNewest)
		if err != nil {
			return kafkaRetentionError(err)
		}
		if err := validateKafkaRetainedRange(partition, last, oldest, newest); err != nil {
			return err
		}
	}
	return nil
}

func validateKafkaRetainedRange(partition int32, last, oldest, newest int64) error {
	if last == math.MaxInt64 || last+1 < oldest || last+1 > newest {
		return retentionGap("kafka", fmt.Sprintf("partition %d checkpoint last offset %d cannot resume in retained next-offset range [%d,%d]", partition, last, oldest, newest))
	}
	return nil
}

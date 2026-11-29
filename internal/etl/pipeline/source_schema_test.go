package pipeline

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/a8851625/openetl-go/internal/etl/core"
)

type sourceSchemaSink struct {
	schemaValidatingSink
	received core.SchemaInfo
}

type tableSchemaTestSource struct{ schemaSource }

func (s *tableSchemaTestSource) Open(context.Context, *core.Checkpoint) (core.RecordReader, error) {
	atomic.AddInt32(&s.openCalls, 1)
	return nil, errors.New("stop after table schema publication")
}

type tableSchemaTestSink struct {
	schemaValidatingSink
	received map[string][]core.ColumnInfo
}

func (s *tableSchemaTestSink) SetSourceTableSchemas(schemas map[string][]core.ColumnInfo) {
	s.received = schemas
}

func TestRunnerPassesQualifiedSourceTableSchemasBeforeRead(t *testing.T) {
	for _, wrapped := range []bool{false, true} {
		src := &tableSchemaTestSource{schemaSource: schemaSource{schema: core.SchemaInfo{TableSchemas: map[string][]core.ColumnInfo{
			"business.orders": {{Name: "note", DataType: "varchar(64)", Nullable: true}},
			"business.users":  {{Name: "note", DataType: "bigint"}},
		}}}}
		snk := &tableSchemaTestSink{schemaValidatingSink: schemaValidatingSink{validateErr: errors.New("flat validation must not run")}}
		var target core.Sink = snk
		if wrapped {
			target = &SinkWriteHook{Hooks: &MetricsHooks{}, Sink: snk}
		}
		runner := &Runner{spec: &Spec{Name: "source-table-schema"}, source: src, sink: target}
		err := runner.Start(t.Context())
		if err == nil || !strings.Contains(err.Error(), "stop after table schema publication") {
			t.Fatalf("Start(wrapped=%v) = %v", wrapped, err)
		}
		if atomic.LoadInt32(&src.openCalls) != 1 || !reflect.DeepEqual(snk.received, src.schema.TableSchemas) {
			t.Fatalf("table schema did not arrive before reads: %+v", snk.received)
		}
	}
}

func (s *sourceSchemaSink) SetSourceSchema(schema core.SchemaInfo) {
	s.received = core.SchemaInfo{Columns: append([]core.ColumnInfo(nil), schema.Columns...)}
}

func TestRunnerPassesSourceNullabilityThroughMetricsHook(t *testing.T) {
	for _, wrapped := range []bool{false, true} {
		t.Run(map[bool]string{false: "direct", true: "metrics_hook"}[wrapped], func(t *testing.T) {
			src := &schemaSource{schema: core.SchemaInfo{Columns: []core.ColumnInfo{
				{Name: "id", DataType: "bigint"},
				{Name: "note", DataType: "varchar(120)", Nullable: true},
			}}}
			// Stop after the schema gate so the assertion also proves ordering:
			// source metadata reached the sink before Source.Open/record reads.
			snk := &sourceSchemaSink{schemaValidatingSink: schemaValidatingSink{validateErr: errors.New("schema gate test stop")}}
			var sink core.Sink = snk
			if wrapped {
				sink = &SinkWriteHook{Hooks: &MetricsHooks{}, Sink: snk}
			}
			r := &Runner{spec: &Spec{Name: "source-schema-through-hook"}, source: src, sink: sink}
			err := r.Start(t.Context())
			if err == nil || !strings.Contains(err.Error(), "schema gate test stop") {
				t.Fatalf("Start error = %v", err)
			}
			if !reflect.DeepEqual(snk.received, src.schema) {
				t.Fatalf("received schema = %+v, want %+v", snk.received, src.schema)
			}
			if atomic.LoadInt32(&src.openCalls) != 0 {
				t.Fatal("source opened before schema gate")
			}
		})
	}
}

func TestSourceSchemaConsumerForSinkDoesNotAdvertiseUnsupportedSink(t *testing.T) {
	snk := &schemaValidatingSink{}
	for _, sink := range []core.Sink{snk, &SinkWriteHook{Hooks: &MetricsHooks{}, Sink: snk}} {
		if _, ok := sourceSchemaConsumerForSink(sink); ok {
			t.Fatalf("%T advertised a schema consumer without implementing one", sink)
		}
	}
}

package server

import (
	"context"
	"errors"
	"testing"

	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/pipeline"
)

type nullabilityPreflightValidator struct{ calls int }

func (v *nullabilityPreflightValidator) ValidateSchema(context.Context, core.SchemaInfo) error {
	return nil
}

func (v *nullabilityPreflightValidator) ValidateSourceNullability(context.Context, core.SchemaInfo) error {
	v.calls++
	return errors.New("target note String cannot preserve source NULL")
}

func TestDirectMySQLNullabilityFailureIsAFieldIssue(t *testing.T) {
	validator := &nullabilityPreflightValidator{}
	spec := &pipeline.Spec{Source: pipeline.SourceSpec{Type: "mysql_snapshot_cdc"}, Sink: pipeline.SinkSpec{Type: "clickhouse"}}
	result := &PreflightResult{Passed: true}
	validatePreflightSchema(t.Context(), spec, validator, core.SchemaInfo{Columns: []core.ColumnInfo{{Name: "note", Nullable: true}}}, result)
	if result.Passed || validator.calls != 1 || len(result.FieldIssues) != 1 || result.FieldIssues[0].Field != "sink.config.table" {
		t.Fatalf("preflight=%+v calls=%d", result, validator.calls)
	}
}

func TestNullablePreflightDoesNotGuessTransformOrSampleOutput(t *testing.T) {
	for _, spec := range []*pipeline.Spec{
		{Source: pipeline.SourceSpec{Type: "mysql_snapshot_cdc"}, Transforms: []pipeline.TransformSpec{{Type: "filter"}}},
		{Source: pipeline.SourceSpec{Type: "file"}},
	} {
		validator := &nullabilityPreflightValidator{}
		result := &PreflightResult{Passed: true}
		validatePreflightSchema(t.Context(), spec, validator, core.SchemaInfo{Columns: []core.ColumnInfo{{Name: "note", Nullable: true}}}, result)
		if !result.Passed || validator.calls != 0 {
			t.Fatalf("source=%s transforms=%d preflight=%+v", spec.Source.Type, len(spec.Transforms), result)
		}
	}
}

package postgresreceipt

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/model"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
)

func receiptStep() spec.Step {
	template := "insert_v1"
	precision, scale := 38, 2
	return spec.Step{Kind: "sink", Slug: "details", Sink: &spec.SinkSpec{
		PostgresReceipt: &template, Input: &spec.StepInput{FromStep: "read"}, OperationType: "sql", DataSourceSlug: "reports",
		OperationInline: map[string]any{"schema": "sales", "table": "details"}, IdempotencyClass: spec.SinkIdempotencyClassDeduplicatedByLedger,
		InputContract: &payload.Contract{Name: "items", Representation: model.ContractRepresentationRows, Fields: []payload.ContractField{
			{Name: "id", Type: model.ContractFieldTypeValueInteger, Required: true},
			{Name: "label", Type: model.ContractFieldTypeValueString, Required: true, Nullable: true},
			{Name: "paid", Type: model.ContractFieldTypeValueBoolean, Required: true},
			{Name: "amount", Type: model.ContractFieldTypeValueDecimal, Required: true, Precision: &precision, Scale: &scale},
		}},
	}}
}

func TestReceiptTemplateBoundaries(t *testing.T) {
	for name, change := range map[string]func(*spec.SinkSpec){
		"arbitrary SQL":   func(s *spec.SinkSpec) { s.OperationInline["sql"] = "INSERT INTO x VALUES (1)" },
		"expression":      func(s *spec.SinkSpec) { s.OperationInline["table"] = "x; select now()" },
		"unknown":         func(s *spec.SinkSpec) { *s.PostgresReceipt = "insert_v2" },
		"saved":           func(s *spec.SinkSpec) { s.OperationRef = "write" },
		"unsafe":          func(s *spec.SinkSpec) { s.IdempotencyClass = spec.SinkIdempotencyClassUnsafe },
		"other connector": func(s *spec.SinkSpec) { s.OperationType = "s3" },
		"duplicate":       func(s *spec.SinkSpec) { s.InputContract.Fields[0].Name = "label" },
		"optional":        func(s *spec.SinkSpec) { s.InputContract.Fields[0].Required = false },
		"capture":         func(s *spec.SinkSpec) { s.Config = map[string]any{"capture": true} },
	} {
		t.Run(name, func(t *testing.T) {
			step := receiptStep()
			change(step.Sink)
			_, err := Compile(&spec.Pipeline{Steps: []spec.Step{step}})
			require.ErrorIs(t, err, ErrInvalid)
		})
	}
	source := spec.Step{Kind: "query", Slug: "read", Query: &spec.QueryRef{Parameters: map[string]any{"key": "{{runtime.secrets.private}}"}}}
	_, err := Compile(&spec.Pipeline{Steps: []spec.Step{source, receiptStep()}})
	require.ErrorIs(t, err, ErrInvalid)
	require.NotContains(t, err.Error(), "private")
	legacy := receiptStep()
	legacy.Sink.PostgresReceipt = nil
	ops, err := Compile(&spec.Pipeline{Steps: []spec.Step{legacy}})
	require.NoError(t, err)
	require.Nil(t, ops)
	legacy.Slug = "legacy"
	_, err = Compile(&spec.Pipeline{Steps: []spec.Step{receiptStep(), legacy}})
	require.ErrorIs(t, err, ErrInvalid)
}

func TestReceiptIdentity(t *testing.T) {
	step := receiptStep()
	origin := Origin{Installation: "a", Root: "first", Organization: 1, Project: 2, Environment: 3, Pipeline: 4, Version: 5}
	dest := Destination{Provider: "postgres", Database: "db", Relation: "table", Generation: "1"}
	input := &payload.Payload{
		Representation: model.ContractRepresentationRows, ColumnNames: []string{"id", "label", "paid", "amount"}, RowCount: 2,
		Rows: []map[string]any{{"id": 1, "label": nil, "paid": true, "amount": json.Number("-9007199254740993.01")}, {"id": 2, "label": "", "paid": false, "amount": json.Number("0.00")}},
	}
	identify := func(o Origin, d Destination, in *payload.Payload) Pin {
		t.Helper()
		pin, err := Identify(o, d, "plan", "binding", "config", step, in)
		require.NoError(t, err)
		return pin
	}
	pin := identify(origin, dest, input)
	require.Equal(t, Pin{Key: "dbb5dcc8fa093b69b1e2bbd0e492f5e8a9d7ac35c4a21d7514502add7d75bc20", Target: "fad02b3b020782b39b5d85b2734ba528587bb5faced04e70ba9832205e2ea15e", Digest: "59d159538fa0b77d6a40446606fc5e91795d6b642593355b49a118005a81f890"}, pin)
	for _, change := range []func(*Origin){
		func(o *Origin) { o.Installation += "x" }, func(o *Origin) { o.Organization++ }, func(o *Origin) { o.Project++ },
		func(o *Origin) { o.Environment++ }, func(o *Origin) { o.Pipeline++ }, func(o *Origin) { o.Root += "x" },
	} {
		other := origin
		change(&other)
		require.NotEqual(t, pin.Key, identify(other, dest, input).Key)
	}
	changed := func(other Pin) {
		t.Helper()
		require.Equal(t, pin.Key, other.Key)
		require.NotEqual(t, pin.Digest, other.Digest)
	}
	other := origin
	other.Version++
	changed(identify(other, dest, input))
	moved := dest
	moved.Relation = "replacement"
	changed(identify(origin, moved, input))
	moved.Provider = "mysql"
	_, err := Identify(origin, moved, "plan", "binding", "config", step, input)
	require.ErrorIs(t, err, ErrInvalid)
	for _, mutate := range []func(*payload.Payload){
		func(p *payload.Payload) { p.Rows[0]["label"] = "" },
		func(p *payload.Payload) { p.Rows[0]["amount"] = json.Number("-9007199254740993.02") },
		func(p *payload.Payload) { p.Rows[0], p.Rows[1] = p.Rows[1], p.Rows[0] },
	} {
		copyInput := input.Clone()
		mutate(copyInput)
		changed(identify(origin, dest, copyInput))
	}
	for _, mutate := range []func(*payload.Payload){
		func(p *payload.Payload) { delete(p.Rows[0], "label") },
		func(p *payload.Payload) { p.Rows[0]["amount"] = 1.2 },
		func(p *payload.Payload) { p.Rows[0]["amount"] = "1.001" },
		func(p *payload.Payload) { p.Rows[0]["id"] = "private-marker" },
		func(p *payload.Payload) { p.ColumnNames[0], p.ColumnNames[1] = p.ColumnNames[1], p.ColumnNames[0] },
	} {
		copyInput := input.Clone()
		mutate(copyInput)
		_, err := Identify(origin, dest, "plan", "binding", "config", step, copyInput)
		require.ErrorIs(t, err, ErrInvalid)
		require.NotContains(t, err.Error(), "private-marker")
	}
}

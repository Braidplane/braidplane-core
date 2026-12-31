// Package postgresreceipt defines the reserved ordinary PostgreSQL write contract.
// It has no provider access and cannot authorize dispatch.
package postgresreceipt

import (
	"github.com/Braidplane/braidplane-core/pkg/connector/pgreceipt"
	"github.com/Braidplane/braidplane-core/pkg/decimal"
	"github.com/Braidplane/braidplane-core/pkg/model"
	pipelinevars "github.com/Braidplane/braidplane-core/pkg/pipeline/runtime"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

var (
	ErrDisabled = xerror.New(xerror.KindInvalidInput, "POSTGRES_RECEIPT_DISABLED", "PostgreSQL receipt execution is disabled")
	ErrInvalid  = pgreceipt.ErrInvalid
)

func Enabled(p *spec.Pipeline) bool {
	if p == nil {
		return false
	}
	for _, step := range p.Steps {
		if step.Sink != nil && step.Sink.PostgresReceipt != nil {
			return true
		}
	}
	return false
}

// Compile freezes the statement for every sink or rejects the whole plan.
// One positional jsonb argument contains the complete ordered row set.
func Compile(p *spec.Pipeline) (map[slug.Slug]string, error) {
	if !Enabled(p) {
		return nil, nil //nolint:nilnil // Omit the field from all existing plan formats.
	}
	if pipelinevars.HasEnvironmentSecretReferenceInPipeline(p) {
		return nil, ErrInvalid
	}
	statements := make(map[slug.Slug]string)
	for _, step := range p.Steps {
		if step.Input != nil || step.Query != nil && (step.Query.Incremental != nil || step.Query.ArtifactInput) {
			return nil, ErrInvalid
		}
		if step.Sink == nil {
			continue
		}
		sql, err := statement(step.Sink)
		if err != nil || statements[step.Slug] != "" {
			return nil, ErrInvalid
		}
		statements[step.Slug] = sql
	}
	return statements, nil
}

func statement(s *spec.SinkSpec) (string, error) {
	if s.PostgresReceipt == nil || s.OperationType != "sql" || s.OperationRef != "" || s.ArtifactDelivery || len(s.Config) != 0 ||
		s.IdempotencyClass != spec.SinkIdempotencyClassDeduplicatedByLedger || s.Input == nil || s.InputContractRef != nil ||
		s.InputContract == nil || s.InputContract.Representation != model.ContractRepresentationRows || len(s.InputContract.Fields) == 0 ||
		len(s.OperationInline) != 2 {
		return "", ErrInvalid
	}
	for _, f := range s.InputContract.Fields {
		if !f.Required || f.Type == model.ContractFieldTypeValueDecimal && (f.Precision == nil || f.Scale == nil || decimal.ValidateDeclaration(*f.Precision, *f.Scale) != nil) {
			return "", ErrInvalid
		}
	}
	return Template(s).Statement()
}

// Template projects only typed columns and the restricted destination names.
func Template(s *spec.SinkSpec) pgreceipt.Template {
	if s == nil || s.PostgresReceipt == nil || s.InputContract == nil {
		return pgreceipt.Template{}
	}
	schema, _ := s.OperationInline["schema"].(string)
	table, _ := s.OperationInline["table"].(string)
	t := pgreceipt.Template{Schema: schema, Table: table, Revision: *s.PostgresReceipt}
	for _, f := range s.InputContract.Fields {
		t.Fields = append(t.Fields, pgreceipt.Column{Name: f.Name, Type: f.Type})
	}
	return t
}

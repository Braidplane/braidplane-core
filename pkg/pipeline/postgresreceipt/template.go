// Package postgresreceipt defines the reserved ordinary PostgreSQL write contract.
// It has no provider access and cannot authorize dispatch.
package postgresreceipt

import (
	"regexp"
	"strings"

	"github.com/Braidplane/braidplane-core/pkg/decimal"
	"github.com/Braidplane/braidplane-core/pkg/model"
	pipelinevars "github.com/Braidplane/braidplane-core/pkg/pipeline/runtime"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

var (
	ErrDisabled = xerror.New(xerror.KindInvalidInput, "POSTGRES_RECEIPT_DISABLED", "PostgreSQL receipt execution is disabled")
	ErrInvalid  = xerror.New(xerror.KindInvalidInput, "POSTGRES_RECEIPT_INVALID", "invalid PostgreSQL receipt contract or retained input")
	identifier  = regexp.MustCompile("^[a-z_][a-z0-9_]{0,62}$")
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
	schema, _ := s.OperationInline["schema"].(string)
	table, _ := s.OperationInline["table"].(string)
	if s.PostgresReceipt == nil || s.OperationType != "sql" || s.OperationRef != "" || s.ArtifactDelivery || len(s.Config) != 0 ||
		s.IdempotencyClass != spec.SinkIdempotencyClassDeduplicatedByLedger || s.Input == nil || s.InputContractRef != nil ||
		s.InputContract == nil || s.InputContract.Representation != model.ContractRepresentationRows || len(s.InputContract.Fields) == 0 ||
		len(s.OperationInline) != 2 || !identifier.MatchString(schema) || !identifier.MatchString(table) {
		return "", ErrInvalid
	}
	var columns, types []string
	seen := map[string]bool{}
	fields := s.InputContract.Fields
	for _, f := range fields {
		if !identifier.MatchString(f.Name) || seen[f.Name] || !f.Required {
			return "", ErrInvalid
		}
		seen[f.Name] = true
		var typ string
		switch f.Type {
		case model.ContractFieldTypeValueString:
			typ = "text"
		case model.ContractFieldTypeValueBoolean:
			typ = "boolean"
		case model.ContractFieldTypeValueInteger:
			typ = "bigint"
		case model.ContractFieldTypeValueDecimal:
			if f.Precision == nil || f.Scale == nil || decimal.ValidateDeclaration(*f.Precision, *f.Scale) != nil {
				return "", ErrInvalid
			}
			typ = "numeric"
		default:
			return "", ErrInvalid
		}
		name := `"` + f.Name + `"`
		columns = append(columns, name)
		types = append(types, name+" "+typ)
	}
	names := strings.Join(columns, ", ")
	projection, group := names, ""
	switch *s.PostgresReceipt {
	case "insert_v1":
	case "grouped_sum_v1":
		n := len(columns) - 1
		if n < 1 || fields[n].Type != model.ContractFieldTypeValueDecimal {
			return "", ErrInvalid
		}
		keys := strings.Join(columns[:n], ", ")
		projection = keys + ", pg_catalog.sum(" + columns[n] + ")"
		group = " GROUP BY " + keys
	default:
		return "", ErrInvalid
	}
	return `INSERT INTO "` + schema + `"."` + table + `" (` + names + ") SELECT " + projection + " FROM pg_catalog.jsonb_to_recordset($1::jsonb) AS src(" + strings.Join(types, ", ") + ")" + group, nil
}

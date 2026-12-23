package queriessvc

import (
	"context"
	"encoding/json"
	"slices"

	pg "github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/pkg/application"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/postgres"
	repository "github.com/Braidplane/braidplane-core/postgres/authorization"
	"github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/postgres/queries"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

// ApplicationQueryApproval is the data owner's reviewed metadata, supplied
// independently of Git. The owner selects the current approval for the exact
// environment and dataset on every call, including reads and rollback.
type ApplicationQueryApproval struct {
	OrganizationID, ProjectID, AttachmentID string
	Binding                                 authorization.ApplicationBinding
	Shape                                   application.Dataset
	Select                                  pg.ReportingSelect
	QueryDigest, ConfigDigest               string
}

// Resolve checks the saved statement and parameters without dispatching
// a query or resolving credentials. Only the identity and digests are pinned.
func (p ApplicationQueryApproval) Resolve(ctx context.Context, tx postgres.DBTX, a authorization.ApplicationAccess, d application.Dataset) (authorization.ResolvedDataset, error) {
	denied := authorization.ErrApplicationUnavailable
	var empty authorization.ResolvedDataset
	source, query := p.Binding.Source, p.Binding.Query
	if tx == nil || p.OrganizationID == "" || p.OrganizationID != a.OrganizationID || p.ProjectID == "" || p.ProjectID != a.Project.ID || p.AttachmentID == "" || p.AttachmentID != a.Environment.ID || d.Query == nil || !d.SameShape(p.Shape) || source.Target.Kind != "datasources" || query.Target.Kind != "queries" ||
		source.Target.Slug.String() != d.Query.DataSourceRef || query.Target.Slug.String() != d.Query.OperationRef || query.Target.DataSourceSlug != source.Target.Slug {
		return empty, denied
	}
	for _, target := range []authorization.ApplicationTarget{source, query} {
		facts, err := repository.Resolve(ctx, tx, a.Organization, a.User, "", target.Target)
		if err != nil || !facts.Valid || facts.PrincipalID != a.PrincipalID || facts.OrganizationID != a.OrganizationID || facts.TargetID != target.ID {
			return empty, denied
		}
	}
	ds, err := datasources.New().FindBySlug(ctx, tx, a.Organization, source.Target.Slug)
	if err != nil || !ds.IsActive || !ds.ReadOnly || ds.Type != model.DataSourceTypePostgres || jsonPayloadVersion(ds.Config) != p.ConfigDigest {
		return empty, denied
	}
	saved, params, err := queries.New().FindBySlug(ctx, tx, a.Organization, source.Target.Slug, query.Target.Slug)
	if err != nil {
		return empty, denied
	}
	q, err := toQuery(saved, params)
	if err != nil || q.ExpectedInputContract != nil || q.ExpectedInputContractRef != nil || q.OutputContract != nil || q.OutputContractRef != nil || ApplicationQueryDigest(q.Data, q.Parameters) != p.QueryDigest {
		return empty, denied
	}
	stmt, err := ExtractQueryStatement(q.Data)
	if err != nil || !p.Select.Matches(stmt) || !p.matchesShape(q.Parameters) {
		return empty, denied
	}
	// Include the reporting role and projection even when the SQL is unchanged.
	selection, err := json.Marshal(p.Select)
	if err != nil {
		return empty, denied
	}
	return authorization.ResolvedDataset{SelectionDigest: jsonPayloadVersion(selection), Live: p.Binding, Shape: p.Shape, Revision: d.Query.Revision, QueryDigest: p.QueryDigest, ConfigDigest: p.ConfigDigest}, nil
}

func (p ApplicationQueryApproval) matchesShape(params []*QueryParameter) bool {
	d := p.Shape
	if len(d.Fields) != len(p.Select.Columns) || len(d.Inputs) != len(p.Select.Filters) || len(params) != len(d.Inputs) || !slices.Equal(d.Keys, []string{p.Select.Key}) {
		return false
	}
	for i, f := range d.Fields {
		if f.Slug != p.Select.Columns[i] {
			return false
		}
	}
	types := map[string]ParameterDataType{"category": ParameterDataTypeText, "string": ParameterDataTypeText, "integer": ParameterDataTypeInteger, "date": ParameterDataTypeDate, "boolean": ParameterDataTypeBoolean}
	for _, input := range d.Inputs {
		typ, ok := types[input.Type]
		if !ok || !slices.Contains(p.Select.Filters, input.Slug) || !slices.ContainsFunc(params, func(q *QueryParameter) bool { return q != nil && q.Name == input.Slug && q.DataType == typ }) {
			return false
		}
	}
	return true
}

type reviewedQuery struct {
	Approval ApplicationQueryApproval
	Meaning  string
}

// Approve persists a data-owner decision on a specific application target.
// The publication path cannot manufacture an approval from the Git definition.
func (p ApplicationQueryApproval) Approve(ctx context.Context, r authorization.ReportingAuthority, a authorization.ApplicationAccess, def application.Definition) error {
	denied := authorization.ErrApplicationUnavailable
	if r.Transactions == nil || p.Shape.Query == nil || def.Metadata.Slug != a.Application.Target.Slug.String() || !slices.ContainsFunc(def.Datasets, p.Shape.SameShape) {
		return denied
	}
	if _, issues := application.Validate(def); len(issues) != 0 {
		return denied
	}
	return r.Transactions.RunInTx(ctx, func(child context.Context, tx postgres.DBTX) error {
		scope, err := r.QueryApprovalScope(child, tx, a, p.Binding, model.ActionApprove)
		if err != nil {
			return denied
		}
		if _, err := p.Resolve(child, tx, a, p.Shape); err != nil {
			return denied
		}
		raw, err := json.Marshal(reviewedQuery{Approval: p, Meaning: authorization.ReportingDefinition(p.Shape, def, p.QueryDigest)})
		if err != nil || scope.ApproveQuery(child, tx, p.Shape.Slug, p.Shape.Query.Revision, a.PrincipalID, raw) != nil {
			return denied
		}
		return nil
	})
}

func WithdrawApplicationQuery(ctx context.Context, r authorization.ReportingAuthority, a authorization.ApplicationAccess, dataset, revision string) error {
	if r.Transactions == nil {
		return authorization.ErrApplicationUnavailable
	}
	return r.Transactions.RunInTx(ctx, func(child context.Context, tx postgres.DBTX) error {
		scope, err := r.QueryApprovalScope(child, tx, a, authorization.ApplicationBinding{}, model.ActionWithdraw)
		if err != nil || scope.WithdrawQuery(child, tx, dataset, revision, a.PrincipalID) != nil {
			return authorization.ErrApplicationUnavailable
		}
		return nil
	})
}

// ResolveApplicationDataset reads the current approval on every publication,
// rollback and viewer revalidation. It never falls back to another policy.
func ResolveApplicationDataset(ctx context.Context, tx postgres.DBTX, a authorization.ApplicationAccess, d application.Dataset) (authorization.ResolvedDataset, error) {
	if d.Capture != nil {
		return authorization.ResolveCapture(ctx, tx, a, d)
	}
	raw, err := authorization.StoredQueryApproval(ctx, tx, a, d)
	var reviewed reviewedQuery
	if err != nil || json.Unmarshal(raw, &reviewed) != nil || reviewed.Meaning == "" {
		return authorization.ResolvedDataset{}, authorization.ErrApplicationUnavailable
	}
	binding, err := reviewed.Approval.Resolve(ctx, tx, a, d)
	if err != nil {
		return authorization.ResolvedDataset{}, authorization.ErrApplicationUnavailable
	}
	binding.Meaning = reviewed.Meaning
	return binding, nil
}

package authorization

import (
	"context"
	"encoding/json"
	"strconv"

	"github.com/Braidplane/braidplane-core/pkg/application"
	"github.com/Braidplane/braidplane-core/pkg/connector/resultcapture"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	repository "github.com/Braidplane/braidplane-core/postgres/authorization"
)

// QueryApprovalScope applies the reporting owner's environment and lineage
// decisions. A live read has no producer. Removing approval needs no source.
func (r ReportingAuthority) QueryApprovalScope(ctx context.Context, tx postgres.DBTX, a ApplicationAccess, b ApplicationBinding, action model.Action) (repository.PublicationScope, error) {
	scope, ok := publicationScope(a)
	if !ok || r.Permissions == nil || action != model.ActionApprove && action != model.ActionWithdraw ||
		!currentIdentity(ctx, tx, a, a.Application, "") || a.Application.Target.ProjectSlug != a.Project.Target.Slug || a.Application.Target.EnvironmentSlug != a.Environment.Target.EnvironmentSlug ||
		!r.owner(ctx, a, action, ReportingPolicy{Bindings: []ApplicationBinding{b}}) {
		return repository.PublicationScope{}, ErrApplicationUnavailable
	}
	return scope, nil
}

// CaptureContent binds the approved result to the deployed producer and the
// complete capture contract. No run or business rows are needed.
func CaptureContent(specHash string, policy resultcapture.Policy) string {
	return fingerprint([]any{specHash, policy.Set, policy.MaxRows, policy.MaxBytes, policy.Outputs})
}

// ResolveCapture uses the attached environment's configured capture outputs.
// A named policy supplies the owner's revision, scale and reviewed projection.
func ResolveCapture(ctx context.Context, tx postgres.DBTX, a ApplicationAccess, d application.Dataset) (ResolvedDataset, error) {
	var empty ResolvedDataset
	s, ok := reportingScope(a)
	c := d.Capture
	if !ok || c == nil {
		return empty, ErrApplicationUnavailable
	}
	row, err := s.Capture(ctx, tx, c.PipelineRef, c.PolicyRef)
	var policy resultcapture.Policy
	if err != nil || json.Unmarshal(row.CapturePolicy, &policy) != nil || policy.Validate() != nil || policy.Set != c.SetRef {
		return empty, ErrApplicationUnavailable
	}
	output, ok := policy.Outputs[c.OutputRef]
	if !ok || output.Grain != d.Grain || len(d.Keys) != 1 || output.Key != d.Keys[0] || len(output.Columns) != len(d.Fields) {
		return empty, ErrApplicationUnavailable
	}
	for i, col := range output.Columns {
		f := d.Fields[i]
		typ := map[string]string{"text": "string", "bigint": "integer", "boolean": "boolean"}[col.Type]
		if col.Name != f.Slug || typ != f.Type || f.Nullable == nil || *f.Nullable != col.Nullable {
			return empty, ErrApplicationUnavailable
		}
	}
	producer, err := slug.New(c.PipelineRef)
	if err != nil {
		return empty, ErrApplicationUnavailable
	}
	b := ResolvedDataset{Producer: ApplicationTarget{ID: "pipelines:" + strconv.Itoa(row.ProducerID), Target: model.AuthorizationTarget{Kind: "pipelines", Slug: producer, ProjectSlug: a.Project.Target.Slug}}, Content: CaptureContent(row.SpecHash, policy)}
	if c.PolicyRef == "" {
		// Ordinary capture has no independent owner contract. Use the exact
		// configured units and content revision, never an arbitrary Git version.
		if c.Revision != "r"+b.Content {
			return empty, ErrApplicationUnavailable
		}
		for i, f := range d.Fields {
			if f.Type == "integer" && (f.Unit != output.Columns[i].Unit || f.Scale != 0) {
				return empty, ErrApplicationUnavailable
			}
		}
		b.Contract = application.ResultSet{Slug: policy.Set, Revision: c.Revision, MaxRows: policy.MaxRows, MaxBytes: policy.MaxBytes, Outputs: []application.Output{{Slug: c.OutputRef, Grain: output.Grain, Keys: d.Keys, Fields: d.Fields}}}
	} else {
		var owner ReportingPolicy
		if row.OutputID <= 0 || json.Unmarshal(row.OutputPolicy, &owner) != nil || owner.Name.String() != c.PolicyRef || !owner.valid(a) || owner.Producer != b.Producer || owner.Set.MaxRows != policy.MaxRows || owner.Set.MaxBytes != policy.MaxBytes {
			return empty, ErrApplicationUnavailable
		}
		b.Output = ApplicationTarget{ID: "reporting_outputs:" + strconv.FormatInt(row.OutputID, 10), Target: model.AuthorizationTarget{Kind: "reporting_outputs", Slug: owner.Name, ProjectSlug: a.Project.Target.Slug, EnvironmentSlug: a.Environment.Target.EnvironmentSlug}}
		b.Contract = owner.Set
	}
	if !b.Contract.Compatible(d) {
		return empty, ErrApplicationUnavailable
	}
	return b, nil
}

// StoredQueryApproval returns only the target-scoped opaque metadata to
// the query service, which checks the saved statement and reporting role.
func StoredQueryApproval(ctx context.Context, tx postgres.DBTX, a ApplicationAccess, d application.Dataset) ([]byte, error) {
	scope, ok := publicationScope(a)
	if !ok || d.Query == nil {
		return nil, ErrApplicationUnavailable
	}
	return scope.QueryApproval(ctx, tx, d.Slug, d.Query.Revision)
}

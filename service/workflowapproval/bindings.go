package workflowapproval

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"slices"

	"github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/datasourcerefs"
	"github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/postgres/queries"
	use "github.com/Braidplane/braidplane-core/service/workflowusesvc"
)

// Resolve pins live object versions independently of role grants. A grant
// may remain resolvable for an archived object.
func (a *Authority) Resolve(ctx context.Context, org, workflow slug.Slug) (use.Scope, error) {
	if org != a.org {
		return use.Scope{}, forbidden()
	}
	scope, err := a.resolver.Resolve(ctx, org, workflow)
	if err != nil {
		return use.Scope{}, err
	}
	if scope.Organization != org || scope.Workflow != workflow || scope.Project == "" || scope.Pipeline == "" || scope.Definition == [32]byte{} {
		return use.Scope{}, forbidden()
	}
	scope.Sources = slices.Clone(scope.Sources)
	return postgres.InRead(ctx, a.txm, func(ctx context.Context, tx postgres.DBTX) (use.Scope, error) {
		stored, err := pipelines.New().FindSpec(ctx, tx, org, scope.Project, scope.Pipeline)
		if err != nil {
			return use.Scope{}, err
		}
		scope.Definition, err = digest(scope.Definition, stored.CreatedAt, stored.CurrentVersionID, stored.SpecJSONB)
		if err != nil {
			return use.Scope{}, err
		}
		pipeline, err := spec.DecodeJSON(stored.SpecJSONB)
		if err != nil || scope.Environment == "" || pipeline.Metadata.Slug != scope.Pipeline {
			return use.Scope{}, forbidden()
		}
		var refs []slug.Slug
		for _, step := range pipeline.Steps {
			if step.Query == nil {
				continue
			}
			q := step.Query
			if len(refs) >= len(scope.Sources) || q.OperationRef != scope.Sources[len(refs)].Operation || q.OperationInline != nil || q.ArtifactInput {
				return use.Scope{}, forbidden()
			}
			refs = append(refs, q.DataSourceSlug)
		}
		if len(refs) != len(scope.Sources) {
			return use.Scope{}, forbidden()
		}
		for i, src := range scope.Sources {
			if src.Operation == "" || src.Binding == [32]byte{} {
				return use.Scope{}, forbidden()
			}
			binding, err := datasourcerefs.NewRepository().FindEnvironmentBinding(ctx, tx, org, scope.Project, scope.Pipeline, scope.Environment, refs[i])
			if err != nil {
				return use.Scope{}, err
			}
			if binding.DataSourceSlug != src.Connection || binding.DataSourceType != src.Provider || !binding.DataSourceActive {
				return use.Scope{}, forbidden()
			}
			ds, err := datasources.New().FindBySlug(ctx, tx, org, src.Connection)
			if err != nil {
				return use.Scope{}, err
			}
			if !ds.IsActive || ds.Type != src.Provider || ds.Credential == nil || ds.Credential.Status != "active" || ds.Credential.RevokedAt != nil {
				return use.Scope{}, forbidden()
			}
			operation, err := queries.New().FindSnapshot(ctx, tx, org, src.Connection, src.Operation)
			if err != nil {
				return use.Scope{}, err
			}
			if operation.DataSourceType != src.Provider {
				return use.Scope{}, forbidden()
			}
			scope.Sources[i].Binding, err = digest(src.Binding, binding.CreatedAt, binding.UpdatedAt, ds.ID, ds.Type, ds.Config, ds.Credential.Slug, ds.Credential.Provider, ds.Credential.Account.ID, ds.Credential.Scopes, operation)
			if err != nil {
				return use.Scope{}, err
			}
		}
		return scope, nil
	})
}

func digest(fields ...any) ([32]byte, error) {
	raw, err := json.Marshal(fields)
	if err != nil {
		return [32]byte{}, xerror.Unexpected().With(err)
	}
	return sha256.Sum256(raw), nil
}

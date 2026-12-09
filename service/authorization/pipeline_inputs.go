package authorization

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

type pipelineInputAuthorizationKey struct{}

type pipelineInputAuthorization struct {
	policy      Service
	operation   string
	sessionUser slug.Slug
}

// WithPipelineInputAuthorization carries the HTTP operation to the point where a saved input is resolved.
func WithPipelineInputAuthorization(ctx context.Context, policy Service, operation string) context.Context {
	return context.WithValue(ctx, pipelineInputAuthorizationKey{}, pipelineInputAuthorization{policy: policy, operation: operation})
}

// WithSessionPipelineInputAuthorization carries an explicitly authorized browser account to saved-input reads.
func WithSessionPipelineInputAuthorization(ctx context.Context, policy Service, operation string, user slug.Slug) context.Context {
	return context.WithValue(ctx, pipelineInputAuthorizationKey{}, pipelineInputAuthorization{policy: policy, operation: operation, sessionUser: user})
}

// CheckPipelineInputRead verifies a secondary read in the caller's database snapshot.
func CheckPipelineInputRead(ctx context.Context, org slug.Slug, input Input) error {
	allowed, err := CanReadPipelineInput(ctx, org, input)
	if err != nil {
		return err
	}
	if !allowed {
		return errPipelineInputForbidden
	}
	return nil
}

var errPipelineInputForbidden = xerror.New(xerror.KindForbidden, "PIPELINE_INPUT_FORBIDDEN", "Permission to read a pipeline input is required")

// CanInspectMissingDeploymentBinding requires the same environment access as listing bindings.
func CanInspectMissingDeploymentBinding(ctx context.Context, org, project, environment slug.Slug, bindingError error) (bool, error) {
	access, _ := ctx.Value(pipelineInputAuthorizationKey{}).(pipelineInputAuthorization)
	if access.operation != "previewPipelineDeployment" || DelegatedSource(ctx) == "" || !xerror.Is(bindingError, errPipelineInputForbidden) {
		return false, nil
	}
	return canAccessPipelineInput(ctx, org, access.policy, Input{
		Operation: "listDataSourceBindings", Action: model.Read, Resource: model.ResourceDataSources, ProjectDataSourceBindings: true,
		Target: model.AuthorizationTarget{Kind: "project_environments", ProjectSlug: project, EnvironmentSlug: environment},
	})
}

// CanReadPipelineInput supports optional inspections that can omit an unauthorized input.
func CanReadPipelineInput(ctx context.Context, org slug.Slug, input Input) (bool, error) {
	access, _ := ctx.Value(pipelineInputAuthorizationKey{}).(pipelineInputAuthorization)
	input.Operation, input.Action = access.operation, model.Read
	if access.sessionUser != "" {
		if access.policy == nil {
			return false, errPipelineInputForbidden
		}
		input.Source, input.OrgSlug, input.UserSlug = SourceSession, &org, access.sessionUser
		return access.policy.Can(ctx, input)
	}
	return canAccessPipelineInput(ctx, org, access.policy, input)
}

// CanRecordPipelineImpact requires the independent validation write grant on the authored pipeline.
func CanRecordPipelineImpact(ctx context.Context, org, project, pipeline slug.Slug) (bool, error) {
	if DelegatedSource(ctx) == "" {
		return true, nil
	}
	access, _ := ctx.Value(pipelineInputAuthorizationKey{}).(pipelineInputAuthorization)
	if access.operation != "validatePipeline" && access.operation != "revalidatePipeline" {
		return false, errPipelineInputForbidden
	}
	return canAccessPipelineInput(ctx, org, access.policy, Input{
		Operation: OperationRecordPipelineValidation, Action: model.Update, Resource: model.ResourcePipelines,
		Target: model.AuthorizationTarget{Kind: "pipelines", Slug: pipeline, ProjectSlug: project}, CheckPurpose: "contract_impact",
	})
}

// CanExpandDeploymentReference checks the exact reference write during deployment confirmation.
func CanExpandDeploymentReference(ctx context.Context, org, project, pipeline, ref slug.Slug) (bool, error) {
	access, _ := ctx.Value(pipelineInputAuthorizationKey{}).(pipelineInputAuthorization)
	if access.operation != "deployPipeline" {
		return false, errPipelineInputForbidden
	}
	return canAccessPipelineInput(ctx, org, access.policy, Input{
		Operation: access.operation, Action: model.Update, Resource: model.ResourceDataSources,
		ProjectDataSourceBindings: true, CheckPurpose: "ref_expansion",
		Target: model.AuthorizationTarget{Kind: "data_source_refs", ProjectSlug: project, ParentSlug: pipeline, Slug: ref},
	})
}

func canAccessPipelineInput(ctx context.Context, org slug.Slug, policy Service, input Input) (bool, error) {
	identity, _ := ctx.Value(delegatedPrincipalKey{}).(delegatedIdentity)
	principal := identity.principal
	source := principal.Source()
	if source == "" {
		return true, nil
	}
	if policy == nil {
		return false, errPipelineInputForbidden
	}
	input.Source = source
	input.OrgSlug, input.UserSlug, input.APIKeySlug = &org, principal.User, principal.APIKey
	allowed, err := policy.Can(ctx, input)
	if err != nil {
		return false, xerror.Unexpected().With(err)
	}
	return allowed, nil
}

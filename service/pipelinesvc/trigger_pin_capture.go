package pipelinesvc

import (
	"bytes"
	"context"

	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/odcs"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	"github.com/Braidplane/braidplane-core/postgres/deploymentresolutions"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

var ErrTriggerPinReviewRequired = xerror.New(xerror.KindForbidden, "TRIGGER_PIN_REVIEW_REQUIRED", "Confirm the compiled trigger target with an exact deployment preview and revision.")

// ReviewedTriggerPinRetainer validates and stores a pin inside the trigger update transaction.
type ReviewedTriggerPinRetainer interface {
	RetainReviewedTriggerPin(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug, string, model.PipelineTriggerReviewedPin) (authorization.StandingScheduleDeployment, error)
}

func (s ServiceWithLogging) RetainReviewedTriggerPin(ctx context.Context, org, project, environment, pipeline slug.Slug, versionHash string, review model.PipelineTriggerReviewedPin) (authorization.StandingScheduleDeployment, error) {
	retainer, ok := s._base.(ReviewedTriggerPinRetainer)
	if !ok {
		return authorization.StandingScheduleDeployment{}, ErrTriggerPinReviewRequired
	}
	return retainer.RetainReviewedTriggerPin(ctx, org, project, environment, pipeline, versionHash, review)
}

// RetainReviewedTriggerPin stores a reviewed plan in the caller's trigger
// transaction. The current deployment anchors authority for the target environment.
func (s *service) RetainReviewedTriggerPin(ctx context.Context, org, project, environment, pipeline slug.Slug, versionHash string, review model.PipelineTriggerReviewedPin) (authorization.StandingScheduleDeployment, error) {
	if !postgres.HasTransaction(ctx) || !authorization.DelegatedForOrganization(ctx, org) ||
		!authorization.DelegatedOperationInScope(ctx, authorization.OperationConfirmPipelineTriggerPin) ||
		review.PreviewDigest == "" || review.CompiledPlanDigest == "" || review.DeploymentRevision < 1 {
		return authorization.StandingScheduleDeployment{}, ErrTriggerPinReviewRequired
	}
	scope := ExecutionScope{Org: org, Project: project, Environment: environment, Pipeline: pipeline}
	inputs := make(map[string]odcs.ResolutionValue, len(review.ResolutionInputs))
	for key, input := range review.ResolutionInputs {
		inputs[key] = odcs.ResolutionValue{Value: input.Value, Revision: input.Revision}
	}
	request := DeployPipelineRequest{
		SpecHash: versionHash, CompiledPlanDigest: &review.CompiledPlanDigest, ExpectedRevision: &review.DeploymentRevision,
		PreviewDigest: &review.PreviewDigest, ResolutionInputs: inputs,
		PreviewAccess: func(ctx context.Context, source, operation slug.Slug, retained bool) error {
			input := authorization.Input{
				Resource: model.ResourceDataSources, Target: model.AuthorizationTarget{Kind: "datasources", Slug: source},
			}
			if operation != "" {
				input.Resource = model.ResourceQueries
				if !retained {
					input.Target = model.AuthorizationTarget{Kind: "queries", DataSourceSlug: source, Slug: operation}
				}
			}
			allowed, err := authorization.CanReadPipelineInput(ctx, org, input)
			if err != nil || !allowed {
				return ErrDeploymentPreviewDenied.With(err)
			}
			return nil
		},
	}
	ctx = postgres.WithConsistentSnapshot(ctx)
	return postgres.InTx(ctx, s.txm, func(ctx context.Context, db postgres.DBTX) (authorization.StandingScheduleDeployment, error) {
		var capture authorization.StandingScheduleDeployment
		anchor, err := dbgen.New(db).LockCheckpointBootstrapDeployment(ctx, dbgen.LockCheckpointBootstrapDeploymentParams{
			OrgSlug: scope.Org, ProjectSlug: scope.Project, EnvironmentSlug: scope.Environment, PipelineSlug: scope.Pipeline.String(),
		})
		if err != nil {
			return capture, reviewedDeploymentError(err)
		}
		if anchor.Protected {
			return capture, ErrDeploymentPreviewDenied.WithPublicDetail("Delegated trigger pins require an unprotected environment.")
		}
		if anchor.Revision != *request.ExpectedRevision {
			return capture, ErrDeploymentPreviewStale
		}
		current, err := s.pipelineStore.FindDeployment(ctx, scope.Org, scope.Project, scope.Environment, scope.Pipeline)
		if err != nil {
			return capture, deploymentPreviewConfirmationError(err)
		}
		version, err := s.deploymentVersion(ctx, scope.Org, scope.Project, scope.Pipeline, request.SpecHash)
		if err != nil {
			return capture, deploymentPreviewConfirmationError(err)
		}
		candidate, err := s.deploymentPreviewCandidate(ctx, db, scope.Org, scope.Project, scope.Environment, version, request, true)
		if err != nil {
			return capture, deploymentPreviewConfirmationError(err)
		}
		if candidate.plan == nil || candidate.refSyncRequired || candidate.plan.Pipeline.UsesArtifactHandoff() {
			return capture, ErrDeploymentPreviewDenied
		}
		baseline, err := s.deploymentPreviewBaseline(ctx, db, scope.Org, scope.Project, scope.Environment, scope.Pipeline, current, request)
		if err != nil {
			return capture, deploymentPreviewConfirmationError(err)
		}
		digest, err := candidate.digest(scope.Org, scope.Project, scope.Environment, version, request, baseline)
		if err != nil {
			return capture, err
		}
		if digest != *request.PreviewDigest {
			return capture, ErrDeploymentPreviewStale
		}
		materialization, resolution, err := deploymentplan.Encode(*candidate.plan)
		if err != nil {
			return capture, err
		}
		stored, err := s.resolutions.CreateTriggerResolution(ctx, db, scope.Org, scope.Project, scope.Environment, scope.Pipeline,
			candidate.plan.TemplateDigest, resolution, materialization)
		if xerror.Is(err, deploymentresolutions.ErrNotFound) {
			stored, err = s.resolutions.Find(ctx, db, scope.Org, scope.Project, scope.Environment, scope.Pipeline, resolution)
		}
		if err != nil {
			return capture, err
		}
		if !bytes.Equal(stored, materialization) {
			return capture, deploymentplan.ErrInvalid
		}
		return authorization.StandingScheduleDeployment{
			ID: int64(anchor.ID), Revision: anchor.Revision, ResolutionDigest: resolution, VersionHash: version.SpecHash,
		}, nil
	})
}

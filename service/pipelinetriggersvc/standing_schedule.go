package pipelinetriggersvc

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	"github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

type reviewedTriggerPinRetainer interface {
	RetainReviewedTriggerPin(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug, string, model.PipelineTriggerReviewedPin) (authorization.StandingScheduleDeployment, error)
}

func (s *service) bindDelegatedTrigger(ctx context.Context, tx postgres.DBTX, org, project, environment slug.Slug, trigger *model.PipelineTrigger, operation string, review *model.PipelineTriggerReviewedPin) error {
	if authorization.DelegatedSource(ctx) == "" || !trigger.Enabled {
		return nil
	}
	switch trigger.Type {
	case model.PipelineTriggerTypeSchedule:
		if trigger.ScheduleConfig == nil {
			return ErrDelegatedTriggerActivation
		}
		if trigger.ScheduleConfig.PreflightLeadTime != 0 && !authorization.DelegatedOperationInScope(ctx, "refreshDataSourceSchema") {
			return ErrDelegatedTriggerActivation.WithPublicDetail("Schedule preflight requires delegated data source schema refresh consent.")
		}
	case model.PipelineTriggerTypeWebhook:
		if operation != "updatePipelineTrigger" || trigger.WebhookConfig == nil || len(trigger.WebhookConfig.EnabledKeyVersions) == 0 {
			return ErrDelegatedTriggerActivation.WithPublicDetail("Configure an enabled webhook signing key in Core before enabling this webhook.")
		}
	case model.PipelineTriggerTypeCompletion:
		if !standingCompletionConfig(trigger.CompletionConfig) {
			return ErrDelegatedTriggerActivation
		}
	default:
		return ErrDelegatedTriggerActivation
	}
	repo := pipelines.New()
	protection, err := repo.FindProjectEnvironmentProtection(ctx, tx, org, project, environment)
	if err != nil {
		return err
	}
	if protection.Protected {
		return ErrDelegatedTriggerActivation.WithPublicDetail("Delegated trigger activation requires an unprotected environment.")
	}
	target := authorization.StandingTriggerTarget{
		Org: org, Project: project, Environment: environment, Trigger: trigger.Slug, Revision: trigger.Revision, Pipeline: trigger.PipelineSlug,
	}
	if trigger.Type == model.PipelineTriggerTypeCompletion && trigger.CompletionConfig.ArtifactHandoff != nil {
		// The application already verified both artifact endpoints on the retained pinned consumer plan.
		target.ArtifactHandoff = true
		return authorization.SaveStandingTriggerDelegation(ctx, tx, target, operation)
	}
	if trigger.Type != model.PipelineTriggerTypeCompletion && trigger.VersionPolicy.Mode == model.PipelineTriggerVersionPolicyModePinned {
		if review != nil {
			retainer, ok := s.completionValidator.(reviewedTriggerPinRetainer)
			if !ok {
				return ErrDelegatedTriggerActivation
			}
			capture, err := retainer.RetainReviewedTriggerPin(ctx, org, project, environment, trigger.PipelineSlug, ptr.Value(trigger.VersionPolicy.PinnedVersionHash), *review)
			if err != nil {
				return err
			}
			return authorization.SaveReviewedStandingTriggerDelegation(ctx, tx, target, capture)
		}
		return authorization.SaveStandingTriggerDelegation(ctx, tx, target, operation)
	}
	deployment, err := repo.FindDeployment(ctx, tx, org, project, environment, trigger.PipelineSlug)
	if err != nil {
		return err
	}
	if trigger.Type == model.PipelineTriggerTypeCompletion && trigger.VersionPolicy.Mode == model.PipelineTriggerVersionPolicyModePinned {
		if err := validateRetainedCompletionPin(ctx, tx, target, ptr.Value(trigger.VersionPolicy.PinnedVersionHash)); err != nil {
			return err
		}
		return authorization.SaveStandingTriggerDelegation(ctx, tx, target, operation)
	}
	if deployment.CurrentResolutionDigest == nil {
		return ErrDelegatedTriggerActivation.WithPublicDetail("Deploy a captured pipeline resolution before enabling a delegated trigger.")
	}
	if trigger.Type == model.PipelineTriggerTypeCompletion {
		version, err := repo.FindVersionByID(ctx, tx, org, project, trigger.PipelineSlug, deployment.CurrentVersionID)
		if err != nil {
			return err
		}
		spec, err := pipelinespec.DecodeJSON(version.SpecJSONB)
		if err != nil {
			return ErrDelegatedTriggerActivation.With(err)
		}
		if spec.UsesArtifactHandoff() {
			return ErrDelegatedTriggerActivation.WithPublicDetail("Delegated completion triggers require a pipeline without artifact handoff.")
		}
	}
	return authorization.SaveStandingTriggerDelegation(ctx, tx, target, operation)
}

func validateRetainedCompletionPin(ctx context.Context, tx postgres.DBTX, target authorization.StandingTriggerTarget, versionHash string) error {
	refused := ErrDelegatedTriggerActivation.WithPublicDetail("Deploy the pinned pipeline version with a captured resolution before enabling this completion trigger.")
	row, err := dbgen.New(tx).FindRetainedCompletionResolution(ctx, dbgen.FindRetainedCompletionResolutionParams{
		OrgSlug: target.Org, ProjectSlug: target.Project, EnvironmentSlug: target.Environment,
		PipelineSlug: target.Pipeline.String(), VersionHash: versionHash,
	})
	if xerror.Is(err, pgx.ErrNoRows) {
		return refused
	}
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	plan, err := deploymentplan.Read(row.Materialization, row.Digest)
	if err != nil || !plan.Matches(target.Org, target.Project, target.Environment, target.Pipeline) || plan.TemplateDigest != row.CompiledDigest {
		return refused.With(err)
	}
	if plan.Pipeline.UsesArtifactHandoff() {
		return ErrDelegatedTriggerActivation.WithPublicDetail("Delegated completion triggers require a pipeline without artifact handoff.")
	}
	return nil
}

func standingCompletionConfig(completion *model.PipelineTriggerCompletionConfig) bool {
	return completion != nil && completion.ExecutionGrantEnabled
}

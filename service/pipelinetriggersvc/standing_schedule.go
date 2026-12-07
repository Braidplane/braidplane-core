package pipelinetriggersvc

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

func bindDelegatedSchedule(ctx context.Context, tx postgres.DBTX, org, project, environment slug.Slug, trigger *model.PipelineTrigger, operation string) error {
	if authorization.DelegatedSource(ctx) == "" || !trigger.Enabled {
		return nil
	}
	if trigger.Type != model.PipelineTriggerTypeSchedule || trigger.ScheduleConfig == nil {
		return ErrDelegatedTriggerActivation.WithPublicDetail("Use a schedule when activating a trigger with delegated authorization.")
	}
	if trigger.ScheduleConfig.PreflightLeadTime != 0 && !authorization.DelegatedOperationInScope(ctx, "refreshDataSourceSchema") {
		return ErrDelegatedTriggerActivation.WithPublicDetail("Schedule preflight requires delegated data source schema refresh consent.")
	}
	repo := pipelines.New()
	protection, err := repo.FindProjectEnvironmentProtection(ctx, tx, org, project, environment)
	if err != nil {
		return err
	}
	if protection.Protected {
		return ErrDelegatedTriggerActivation.WithPublicDetail("Delegated schedules cannot confirm execution for a protected environment.")
	}
	deployment, err := repo.FindDeployment(ctx, tx, org, project, environment, trigger.PipelineSlug)
	if err != nil {
		return err
	}
	if deployment.CurrentResolutionDigest == nil {
		return ErrDelegatedTriggerActivation.WithPublicDetail("Deploy a captured pipeline resolution before enabling a delegated schedule.")
	}
	if trigger.VersionPolicy.Mode == model.PipelineTriggerVersionPolicyModePinned &&
		ptr.Value(trigger.VersionPolicy.PinnedVersionHash) != deployment.CurrentVersionSpecHash {
		return ErrDelegatedTriggerActivation.WithPublicDetail("Deploy the pinned pipeline version with a captured resolution before enabling this schedule.")
	}
	return authorization.SaveStandingTriggerDelegation(ctx, tx, authorization.StandingTriggerTarget{
		Org: org, Project: project, Environment: environment, Trigger: trigger.Slug, Revision: trigger.Revision, Pipeline: trigger.PipelineSlug,
	}, operation)
}

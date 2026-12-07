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

func bindDelegatedTrigger(ctx context.Context, tx postgres.DBTX, org, project, environment slug.Slug, trigger *model.PipelineTrigger, operation string) error {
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
	deployment, err := repo.FindDeployment(ctx, tx, org, project, environment, trigger.PipelineSlug)
	if err != nil {
		return err
	}
	if deployment.CurrentResolutionDigest == nil {
		return ErrDelegatedTriggerActivation.WithPublicDetail("Deploy a captured pipeline resolution before enabling a delegated trigger.")
	}
	if trigger.VersionPolicy.Mode == model.PipelineTriggerVersionPolicyModePinned &&
		ptr.Value(trigger.VersionPolicy.PinnedVersionHash) != deployment.CurrentVersionSpecHash {
		return ErrDelegatedTriggerActivation.WithPublicDetail("Deploy the pinned pipeline version with a captured resolution before enabling this trigger.")
	}
	return authorization.SaveStandingTriggerDelegation(ctx, tx, authorization.StandingTriggerTarget{
		Org: org, Project: project, Environment: environment, Trigger: trigger.Slug, Revision: trigger.Revision, Pipeline: trigger.PipelineSlug,
	}, operation)
}

package pipelinetriggersvc

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

func bindDelegatedSchedule(ctx context.Context, tx postgres.DBTX, org, project, environment slug.Slug, trigger *model.PipelineTrigger, operation string) error {
	if authorization.DelegatedSource(ctx) == "" || !trigger.Enabled {
		return nil
	}
	// shortcut: accept pinned versions, preflight and automatic retries once their workers bind the exact originating authority
	if trigger.Type != model.PipelineTriggerTypeSchedule || trigger.ScheduleConfig == nil || trigger.ScheduleConfig.PreflightLeadTime != 0 ||
		trigger.RetryPolicy.Enabled || trigger.VersionPolicy.Mode != model.PipelineTriggerVersionPolicyModeLatestDeployed {
		return ErrDelegatedTriggerActivation.WithPublicDetail("Delegated schedules require latest_deployed with preflight and automatic retries turned off.")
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
	return authorization.SaveStandingTriggerDelegation(ctx, tx, authorization.StandingTriggerTarget{
		Org: org, Project: project, Environment: environment, Trigger: trigger.Slug, Revision: trigger.Revision, Pipeline: trigger.PipelineSlug,
	}, operation)
}

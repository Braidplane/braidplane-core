package pipelinetriggersvc

import (
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres/pipelinetriggers"
)

var (
	// ErrPipelineTriggerNotFound indicates that the trigger does not exist in the requested environment.
	ErrPipelineTriggerNotFound = pipelinetriggers.ErrPipelineTriggerNotFound

	// ErrWebhookTriggerRetainedRun indicates that a retained run still depends on a delivery.
	ErrWebhookTriggerRetainedRun = pipelinetriggers.ErrWebhookTriggerRetainedRun

	// ErrPipelineTriggerSlugTaken indicates that a trigger slug already exists in the requested environment.
	ErrPipelineTriggerSlugTaken = pipelinetriggers.ErrPipelineTriggerSlugTaken

	// ErrInvalidPipelineTriggerInput indicates that the trigger definition is not launchable.
	ErrInvalidPipelineTriggerInput = xerror.ValidationFailed()

	ErrDelegatedTriggerActivation = xerror.New(xerror.KindForbidden, "DELEGATED_TRIGGER_ACTIVATION_UNAVAILABLE", "Delegated trigger definitions must disable the trigger and any completion execution grant")
	ErrDelegatedWebhookIssuance   = xerror.New(xerror.KindForbidden, "DELEGATED_WEBHOOK_ISSUANCE_UNAVAILABLE", "Webhook creation requires first-party secret delivery")

	// ErrProjectEnvironmentNotFound indicates that the target environment is not enabled for the project.
	ErrProjectEnvironmentNotFound = xerror.NotFound(xerror.ProjectEnvironment)

	// ErrPipelineNotFound indicates that the target pipeline does not exist in the project.
	ErrPipelineNotFound = xerror.NotFound(xerror.Pipeline)

	// ErrPipelineVersionNotFound indicates that the pinned target version does not exist.
	ErrPipelineVersionNotFound = xerror.NotFound(xerror.PipelineVersion)

	// ErrPipelineDeploymentNotFound indicates that no deployed version exists for enabled latest_deployed triggers.
	ErrPipelineDeploymentNotFound = xerror.NotFound(xerror.PipelineDeployment)
)

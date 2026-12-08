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

	ErrDelegatedTriggerActivation = xerror.New(xerror.KindForbidden, "DELEGATED_TRIGGER_ACTIVATION_UNAVAILABLE", "Delegated activation is unavailable for this trigger configuration")
	ErrDelegatedWebhookIssuance   = xerror.New(xerror.KindForbidden, "DELEGATED_WEBHOOK_ISSUANCE_UNAVAILABLE", "Create the webhook disabled, issue a signing key in Core, then enable it with an update")

	ErrWebhookSecretRotationChanged = xerror.New(xerror.KindAlreadyExists, "WEBHOOK_SECRET_ROTATION_CHANGED", "The webhook trigger or verification key changed since review")

	// ErrProjectEnvironmentNotFound indicates that the target environment is not enabled for the project.
	ErrProjectEnvironmentNotFound = xerror.NotFound(xerror.ProjectEnvironment)

	// ErrPipelineNotFound indicates that the target pipeline does not exist in the project.
	ErrPipelineNotFound = xerror.NotFound(xerror.Pipeline)

	// ErrPipelineVersionNotFound indicates that the pinned target version does not exist.
	ErrPipelineVersionNotFound = xerror.NotFound(xerror.PipelineVersion)

	// ErrPipelineDeploymentNotFound indicates that no deployed version exists for enabled latest_deployed triggers.
	ErrPipelineDeploymentNotFound = xerror.NotFound(xerror.PipelineDeployment)
)

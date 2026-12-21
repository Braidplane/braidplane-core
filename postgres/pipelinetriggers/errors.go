package pipelinetriggers

import (
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

var (
	// ErrPipelineTriggerNotFound indicates that the trigger does not exist in the requested environment.
	ErrPipelineTriggerNotFound = xerror.NotFound(xerror.PipelineTrigger)

	// ErrWebhookTriggerRetainedRun indicates that a retained run still depends on a delivery.
	ErrWebhookTriggerRetainedRun = xerror.New(xerror.KindAlreadyExists, "WEBHOOK_TRIGGER_RETAINED_RUN", "The webhook trigger cannot be deleted while a retained run references one of its deliveries")

	// ErrPipelineTriggerSlugTaken indicates that a trigger slug already exists in the requested environment.
	ErrPipelineTriggerSlugTaken = xerror.AlreadyExists(xerror.PipelineTrigger).Detail("pipeline trigger slug already exists")

	// ErrFireSlugTaken covers a previously claimed occurrence, including after retention.
	ErrFireSlugTaken = xerror.New(xerror.KindAlreadyExists, "SCHEDULE_FIRE_SLUG_TAKEN", "Schedule fire slug already reserved")

	// ErrPipelineTriggerDependencyMissing indicates that trigger creation references a missing environment, pipeline, or version.
	ErrPipelineTriggerDependencyMissing = xerror.InvalidInput(xerror.PipelineTrigger).Detail("pipeline trigger dependency is missing")

	// ErrPipelineVersionNotFound indicates that a pinned pipeline version does not exist.
	ErrPipelineVersionNotFound = xerror.NotFound(xerror.PipelineVersion)

	// ErrPipelineVersionAmbiguous indicates that a pinned version hash prefix matched more than one version.
	ErrPipelineVersionAmbiguous = xerror.InvalidInput(xerror.PipelineVersion)
)

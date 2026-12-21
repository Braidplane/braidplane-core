package pipelineruns

import "github.com/Braidplane/braidplane-core/pkg/xerror"

var (
	ErrOrganizationNotFound = xerror.NotFound(xerror.Organization)
	ErrRunNotFound          = xerror.NotFound(xerror.PipelineRun)
	ErrRunAlreadyExists     = xerror.AlreadyExists(xerror.PipelineRun)
	// A live duplicate can be inspected in the enqueue transaction. A retired
	// slug has no row to resume and must abort the intake instead.
	ErrRunSlugReserved = xerror.New(xerror.KindAlreadyExists, "PIPELINE_RUN_SLUG_RESERVED", "This run slug belongs to a removed run")
)

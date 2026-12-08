package datasourcessvc

import (
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
)

// Re-exported from repository layer — single source of truth.
var (
	ErrDataSourceNotFound             = repods.ErrDataSourceNotFound
	ErrDataSourceUsedAsProjectBackend = repods.ErrDataSourceUsedAsProjectBackend
	ErrConnectionTestConflict         = repods.ErrConnectionTestConflict
	ErrSlugTaken                      = repods.ErrSlugTaken
)

// Service-only errors.
var (
	ErrInvalidInput                   = xerror.ValidationFailed()
	ErrInvalidDataSourceType          = xerror.InvalidInput(xerror.DataSource)
	ErrConnectionFailed               = xerror.ConnectionFailed(xerror.DataSource)
	ErrSchemaIntrospectionUnsupported = xerror.DataSourceSchemaIntrospectionUnsupported()
	ErrStandingSchemaImportInProgress = xerror.New(xerror.KindAlreadyExists, "STANDING_SCHEMA_IMPORT_IN_PROGRESS", "Another schema import already owns the data source")
	ErrDelegatedSchemaUnavailable     = xerror.New(xerror.KindForbidden, "DELEGATED_SCHEMA_UNAVAILABLE", "Delegated schema refresh is unavailable for this data source")
	ErrGitLabBranchRepositoryBinding  = xerror.New(xerror.KindInvalidInput, "GITLAB_BRANCH_REPOSITORY_BINDING_REQUIRED", "Select the verified GitLab repository with select_data_source_provider_repository before listing branches")
	ErrInvalidSchemaURL               = xerror.InvalidSchemaURL()
	ErrSchemaFetchFailed              = xerror.SchemaFetchFailed()
	ErrInvalidOpenAPI                 = xerror.InvalidOpenAPI()
	ErrDataSourceReadOnly             = xerror.DataSourceReadOnly()
)

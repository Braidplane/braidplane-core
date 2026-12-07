package jobs

import (
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

const (
	DataSourceSchemaImportQueue          = "data_source_schema_import"
	DelegatedDataSourceSchemaImportQueue = "data_source_schema_import_delegated_v2"
	StandingDataSourceSchemaImportQueue  = "data_source_schema_import_standing_v1"

	LegacyDelegatedSchemaImportQueue = "data_source_schema_import_delegated"
)

// DataSourceSchemaImportArgs is the durable River payload for one schema import.
// Its unique args make enqueueing the same attempt idempotent; cross-request
// coalescing for a data source is handled before enqueue by StartImportByDataSourceSlug.
type DataSourceSchemaImportArgs struct {
	Delegated         bool                  `json:"delegated,omitempty"`
	StandingPreflight bool                  `json:"standing_preflight,omitempty"`
	OrganizationSlug  slug.Slug             `json:"organization_slug" river:"unique"`
	DataSourceSlug    slug.Slug             `json:"data_source_slug" river:"unique"`
	AttemptID         string                `json:"attempt_id" river:"unique"`
	RequestedAt       time.Time             `json:"requested_at"`
	Actor             model.EventActor      `json:"actor"`
	Provider          *SchemaImportProvider `json:"provider,omitempty"`
}

// SchemaImportProvider pins the configuration and credential seen at admission.
type SchemaImportProvider struct {
	ConnectionRevision int64                        `json:"connection_revision"`
	ConfigDigest       string                       `json:"config_digest"`
	CredentialVersion  string                       `json:"credential_version"`
	MySQL              bool                         `json:"mysql,omitempty"`
	HubSpot            bool                         `json:"hubspot,omitempty"`
	Stripe             bool                         `json:"stripe,omitempty"`
	S3                 bool                         `json:"s3,omitempty"`
	FTP                bool                         `json:"ftp,omitempty"`
	Git                bool                         `json:"git,omitempty"`
	GitSSH             bool                         `json:"git_ssh,omitempty"`
	GitHub             *model.GitHubFileReadBinding `json:"github,omitempty"`
	GitLabAccountID    string                       `json:"gitlab_account_id,omitempty"`
	WorkspaceAccountID string                       `json:"workspace_account_id,omitempty"`
	BigQuery           bool                         `json:"bigquery,omitempty"`
	BigQueryAccountID  string                       `json:"bigquery_account_id,omitempty"`
	MongoDB            bool                         `json:"mongodb,omitempty"`
	Snowflake          bool                         `json:"snowflake,omitempty"`
}

func (a DataSourceSchemaImportArgs) IsDelegatedStripe() bool {
	return a.Delegated && a.Provider != nil && a.Provider.Stripe
}

func (a DataSourceSchemaImportArgs) IsDelegatedGitLab() bool {
	return a.Delegated && a.Provider != nil && a.Provider.GitLabAccountID != ""
}

func (a DataSourceSchemaImportArgs) IsDelegatedWorkspace() bool {
	return a.Delegated && a.Provider != nil && a.Provider.WorkspaceAccountID != ""
}

func (a DataSourceSchemaImportArgs) IsDelegatedBigQuery() bool {
	return a.Delegated && a.Provider != nil && a.Provider.BigQuery
}

// Kind returns the stable River job kind for data-source schema imports.
func (DataSourceSchemaImportArgs) Kind() string {
	return "data_source_schema_import"
}

// InsertOpts schedules data-source schema imports on their dedicated queue.
// UniqueOpts.ByArgs prevents reinserting the exact same attempt, not separate refresh requests.
func (DataSourceSchemaImportArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{
		Queue: DataSourceSchemaImportQueue,
		UniqueOpts: river.UniqueOpts{
			ByArgs:  true,
			ByState: rivertype.UniqueOptsByStateDefault(),
		},
	}
}

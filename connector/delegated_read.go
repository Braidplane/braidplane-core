package connector

import (
	"github.com/Braidplane/braidplane-core/connector/bigquery"
	"github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/connector/mongo"
	"github.com/Braidplane/braidplane-core/connector/sql/snowflake"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
)

// SupportsDelegatedSavedQuery lists connectors with an explicit delegated read path.
func SupportsDelegatedSavedQuery(dsType model.DataSourceType) bool {
	switch dsType {
	case model.DataSourceTypeHTTP, model.DataSourceTypeMySQL, model.DataSourceTypePostgres, model.DataSourceTypeHubSpot, model.DataSourceTypeStripe, model.DataSourceTypeS3, model.DataSourceTypeFTP,
		model.DataSourceTypeGit, model.DataSourceTypeGithub, model.DataSourceTypeGitlab, model.DataSourceTypeGoogleWorkspace, model.DataSourceTypeBigQuery,
		model.DataSourceTypeMongoDB, model.DataSourceTypeSnowflake:
		return true
	default:
		return false
	}
}

// SupportsDelegatedSavedRead checks the operation at admission and again before
// dispatch. Callers still verify the current grant and saved revisions.
func SupportsDelegatedSavedRead(id model.DataSourceType, config, statement []byte) bool {
	if !SupportsDelegatedSavedQuery(id) || !DirectOperationIsReadOnly(id, statement) {
		return false
	}
	switch id {
	case model.DataSourceTypeBigQuery:
		return bigquery.SupportsDelegatedSavedRead(config, statement)
	case model.DataSourceTypeSnowflake:
		return snowflake.SupportsDelegatedSavedRead(config, statement)
	case model.DataSourceTypeGit:
		return git.SupportsGuardedHTTPSRead(config) || git.SupportsGuardedSSHRead(config)
	case model.DataSourceTypeMongoDB:
		_, ok := mongo.DelegatedSavedReadCollection(statement)
		return ok && mongo.SupportsGuardedRead(config)
	default:
		return true
	}
}

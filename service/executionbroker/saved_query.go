package executionbroker

import (
	"context"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/connector/bigquery"
	"github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/connector/mongo"
	"github.com/Braidplane/braidplane-core/connector/sql/snowflake"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres"
	requestrepo "github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

const (
	kindDelegatedSavedQuery          = "delegated_saved_query"
	kindDelegatedMySQLSavedQuery     = "delegated_mysql_saved_query"
	kindDelegatedPostgresSavedQuery  = "delegated_postgres_saved_query"
	kindDelegatedHubSpotSavedQuery   = "delegated_hubspot_saved_query"
	kindDelegatedStripeSavedQuery    = "delegated_stripe_saved_query"
	kindDelegatedS3SavedQuery        = "delegated_s3_saved_query"
	kindDelegatedFTPSavedQuery       = "delegated_ftp_saved_query"
	kindDelegatedGitSavedQuery       = "delegated_git_saved_query"
	kindDelegatedGitSSHSavedQuery    = "delegated_git_ssh_saved_query"
	kindDelegatedGitHubSavedQuery    = "delegated_github_saved_query"
	kindDelegatedGitLabSavedQuery    = "delegated_gitlab_saved_query"
	kindDelegatedWorkspaceSavedQuery = "delegated_workspace_saved_query"
	kindDelegatedBigQuerySavedQuery  = "delegated_bigquery_saved_query"
	kindDelegatedMongoDBSavedQuery   = "delegated_mongodb_saved_query"
	kindDelegatedSnowflakeSavedQuery = "delegated_snowflake_saved_query"
	delegatedProviderAuthorityLost   = "delegated_provider_authority_lost"
)

func isQueryRequest(kind string) bool {
	return kind == kindQuery || isDelegatedSavedQueryRequest(kind) || isPipelineQueryRequest(kind)
}

func isDelegatedSavedQueryRequest(kind string) bool {
	switch kind {
	case kindDelegatedSavedQuery, kindDelegatedMySQLSavedQuery, kindDelegatedPostgresSavedQuery, kindDelegatedHubSpotSavedQuery,
		kindDelegatedStripeSavedQuery, kindDelegatedS3SavedQuery, kindDelegatedFTPSavedQuery, kindDelegatedGitSavedQuery,
		kindDelegatedGitHubSavedQuery, kindDelegatedGitLabSavedQuery, kindDelegatedWorkspaceSavedQuery, kindDelegatedBigQuerySavedQuery, kindDelegatedMongoDBSavedQuery,
		kindDelegatedSnowflakeSavedQuery, kindDelegatedGitSSHSavedQuery:
		return true
	default:
		return false
	}
}

func delegatedSavedQueryKind(source model.DataSourceType, config []byte) string {
	switch source {
	case model.DataSourceTypeMySQL:
		return kindDelegatedMySQLSavedQuery
	case model.DataSourceTypePostgres:
		return kindDelegatedPostgresSavedQuery
	case model.DataSourceTypeHubSpot:
		return kindDelegatedHubSpotSavedQuery
	case model.DataSourceTypeStripe:
		return kindDelegatedStripeSavedQuery
	case model.DataSourceTypeS3:
		return kindDelegatedS3SavedQuery
	case model.DataSourceTypeFTP:
		return kindDelegatedFTPSavedQuery
	case model.DataSourceTypeGit:
		if git.SupportsGuardedSSHRead(config) {
			return kindDelegatedGitSSHSavedQuery
		}
		return kindDelegatedGitSavedQuery
	case model.DataSourceTypeGithub:
		return kindDelegatedGitHubSavedQuery
	case model.DataSourceTypeGitlab:
		return kindDelegatedGitLabSavedQuery
	case model.DataSourceTypeGoogleWorkspace:
		return kindDelegatedWorkspaceSavedQuery
	case model.DataSourceTypeBigQuery:
		return kindDelegatedBigQuerySavedQuery
	case model.DataSourceTypeMongoDB:
		return kindDelegatedMongoDBSavedQuery
	case model.DataSourceTypeSnowflake:
		return kindDelegatedSnowflakeSavedQuery
	default:
		return kindDelegatedSavedQuery
	}
}

func validDelegatedSavedQuery(payload queriessvc.ConnectorExecutionRequest) bool {
	if payload.DelegatedQuery == nil || (payload.DataSourceType == model.DataSourceTypeGithub) != (payload.DelegatedQuery.GitHub != nil) ||
		(payload.DataSourceType == model.DataSourceTypeGitlab) != (payload.DelegatedQuery.GitLab != nil) ||
		(payload.DataSourceType == model.DataSourceTypeGoogleWorkspace) != (strings.TrimSpace(payload.DelegatedQuery.WorkspaceAccountID) != "") {
		return false
	}
	if payload.DelegatedQuery.GitLab != nil && payload.DelegatedQuery.GitLab.AccountID == "" {
		return false
	}
	if payload.DataSourceType == model.DataSourceTypeBigQuery && !bigquery.SupportsDelegatedSavedRead(payload.ConfigJSON, payload.StatementJSON) {
		return false
	}
	if payload.DataSourceType == model.DataSourceTypeSnowflake && !snowflake.SupportsDelegatedSavedRead(payload.ConfigJSON, payload.StatementJSON) {
		return false
	}
	if payload.DataSourceType == model.DataSourceTypeGit && !git.SupportsGuardedHTTPSRead(payload.ConfigJSON) && !git.SupportsGuardedSSHRead(payload.ConfigJSON) {
		return false
	}
	if payload.DataSourceType == model.DataSourceTypeMongoDB {
		if _, ok := mongo.DelegatedSavedReadCollection(payload.StatementJSON); !ok || !mongo.SupportsGuardedRead(payload.ConfigJSON) {
			return false
		}
	}
	return payload.DelegatedQuery.Slug != "" &&
		!payload.DelegatedQuery.UpdatedAt.IsZero() && queriessvc.SupportsDelegatedSavedQuery(payload.DataSourceType) &&
		payload.Limits.ReadOnly && payload.Limits.MaxFileBytes == 0 &&
		!payload.ReconcileOnly && !payload.SinkExecution && payload.HTTPRecordUpdate == nil &&
		payload.ResourceScope == nil && queriessvc.DirectOperationIsReadOnly(payload.DataSourceType, payload.StatementJSON)
}

func (b *Broker) bindDelegatedSavedQuery(ctx context.Context, tx postgres.DBTX, id uuid.UUID, payload queriessvc.ConnectorExecutionRequest) error {
	credential, revision, ok := strings.Cut(payload.CredentialReference, "/")
	at, err := time.Parse(time.RFC3339Nano, revision)
	if !ok || credential == "" || err != nil {
		return authorization.ErrQueuedAuthorityLost
	}
	query := payload.DelegatedQuery
	actor := authorization.DelegatedActor(ctx)
	binding, err := authorization.DelegatedProviderBinding(ctx, tx, queriessvc.SavedQueryAuthorization(payload.OrganizationSlug, payload.DataSourceSlug, query.Slug, actor))
	if err != nil {
		return err
	}
	target := requestrepo.SavedQueryTarget{
		RequestID: id, Query: query.Slug, QueryUpdatedAt: query.UpdatedAt, Statement: string(payload.StatementJSON),
		Config: payload.ConfigJSON, ConnectionRevision: query.ConnectionRevision,
		Credential: credential, CredentialUpdatedAt: at, Authority: binding,
		WorkspaceAccountID: query.WorkspaceAccountID, BigQueryAccountID: query.BigQueryAccountID,
	}
	if query.GitHub != nil {
		target.GitHubBinding = query.GitHub.Binding
		target.GitHubTokenExpiresAt = query.GitHub.Token.ExpiresAt
	}
	if query.GitLab != nil {
		target.GitLabAccountID = query.GitLab.AccountID
	}
	bound, err := b.repo.BindDelegatedSavedQuery(ctx, tx, target)
	if err != nil {
		return err
	}
	if !bound {
		return authorization.ErrQueuedAuthorityLost
	}
	return nil
}

func (b *Broker) checkDelegatedSavedQuery(ctx context.Context, id, claim uuid.UUID) error {
	facts, err := postgres.InRead(postgres.WithoutTransaction(ctx), b.txm, func(ctx context.Context, db postgres.DBTX) (model.AuthorizationFacts, error) {
		return b.repo.ClaimedSavedQueryAuthorization(ctx, db, id, claim,
			authorization.DelegationScopeKey(authorization.SourceDelegatedUser, "executeQuery"),
			authorization.DelegationScopeKey(authorization.SourceDelegatedMachine, "executeQuery"))
	})
	if err != nil {
		return err
	}
	allowed, err := authorization.CanWithResolvedFacts(ctx, model.Execute, model.ResourceQueries, facts)
	if err != nil {
		return err
	}
	if !allowed {
		return authorization.ErrQueuedAuthorityLost
	}
	return nil
}

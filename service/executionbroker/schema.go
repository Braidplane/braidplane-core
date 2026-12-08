package executionbroker

import (
	"context"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres"
	requestrepo "github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

const (
	kindDelegatedSchema          = "delegated_schema_introspection"
	kindDelegatedMySQLSchema     = "delegated_mysql_schema_introspection"
	kindDelegatedHubSpotSchema   = "delegated_hubspot_schema_introspection"
	kindDelegatedS3Schema        = "delegated_s3_schema_introspection"
	kindDelegatedFTPSchema       = "delegated_ftp_schema_introspection"
	kindDelegatedGitSchema       = "delegated_git_schema_introspection"
	kindDelegatedGitSSHSchema    = "delegated_git_ssh_schema_introspection"
	kindDelegatedGitHubSchema    = "delegated_github_schema_introspection"
	kindDelegatedGitLabSchema    = "delegated_gitlab_schema_introspection"
	kindDelegatedWorkspaceSchema = "delegated_workspace_schema_introspection"
	kindDelegatedBigQuerySchema  = "delegated_bigquery_schema_introspection"
	kindDelegatedMongoDBSchema   = "delegated_mongodb_schema_introspection"
	kindDelegatedSnowflakeSchema = "delegated_snowflake_schema_introspection"
)

func isSchemaRequest(kind string) bool {
	return kind == kindSchema || isDelegatedSchemaRequest(kind)
}

func isDelegatedSchemaRequest(kind string) bool {
	switch kind {
	case kindDelegatedSchema, kindDelegatedMySQLSchema, kindDelegatedHubSpotSchema, kindDelegatedS3Schema, kindDelegatedFTPSchema,
		kindDelegatedGitSchema, kindDelegatedGitHubSchema, kindDelegatedGitLabSchema, kindDelegatedWorkspaceSchema, kindDelegatedBigQuerySchema, kindDelegatedMongoDBSchema,
		kindDelegatedSnowflakeSchema, kindDelegatedGitSSHSchema:
		return true
	default:
		return false
	}
}

func delegatedSchemaKind(source model.DataSourceType, config []byte) string {
	switch source {
	case model.DataSourceTypeMySQL:
		return kindDelegatedMySQLSchema
	case model.DataSourceTypeHubSpot:
		return kindDelegatedHubSpotSchema
	case model.DataSourceTypeS3:
		return kindDelegatedS3Schema
	case model.DataSourceTypeFTP:
		return kindDelegatedFTPSchema
	case model.DataSourceTypeGit:
		if git.SupportsGuardedSSHRead(config) {
			return kindDelegatedGitSSHSchema
		}
		return kindDelegatedGitSchema
	case model.DataSourceTypeGithub:
		return kindDelegatedGitHubSchema
	case model.DataSourceTypeGitlab:
		return kindDelegatedGitLabSchema
	case model.DataSourceTypeGoogleWorkspace:
		return kindDelegatedWorkspaceSchema
	case model.DataSourceTypeBigQuery:
		return kindDelegatedBigQuerySchema
	case model.DataSourceTypeMongoDB:
		return kindDelegatedMongoDBSchema
	case model.DataSourceTypeSnowflake:
		return kindDelegatedSnowflakeSchema
	default:
		return kindDelegatedSchema
	}
}

func (b *Broker) bindDelegatedSchema(ctx context.Context, tx postgres.DBTX, id uuid.UUID, payload datasourcessvc.SchemaIntrospectionRequest) error {
	credential, revision, ok := strings.Cut(payload.CredentialReference, "/")
	at, err := time.Parse(time.RFC3339Nano, revision)
	if !ok || credential == "" || err != nil || payload.DelegatedJobID <= 0 {
		return authorization.ErrQueuedAuthorityLost
	}
	var expires time.Time
	if payload.GitHubToken != nil {
		expires = payload.GitHubToken.ExpiresAt
	}
	if (payload.DataSourceType == model.DataSourceTypeGithub) != (!expires.IsZero()) {
		return authorization.ErrQueuedAuthorityLost
	}
	bound, err := b.repo.BindDelegatedSchema(ctx, tx, requestrepo.SchemaTarget{
		RequestID: id, JobID: payload.DelegatedJobID, StandingPreflight: payload.StandingPreflight, SourceType: payload.DataSourceType.String(),
		Config: payload.ConfigJSON, Credential: credential, CredentialUpdatedAt: at,
		GitHubTokenExpiresAt: expires,
	})
	if err != nil {
		return err
	}
	if !bound {
		return authorization.ErrQueuedAuthorityLost
	}
	return nil
}

func (b *Broker) checkDelegatedSchema(ctx context.Context, id, claim uuid.UUID) error {
	facts, err := postgres.InRead(postgres.WithoutTransaction(ctx), b.txm, func(ctx context.Context, db postgres.DBTX) (model.AuthorizationFacts, error) {
		return b.repo.ClaimedSchemaAuthorization(ctx, db, id, claim,
			authorization.DelegationScopeKey(authorization.SourceDelegatedUser, "refreshDataSourceSchema"),
			authorization.DelegationScopeKey(authorization.SourceDelegatedMachine, "refreshDataSourceSchema"))
	})
	if err != nil {
		return err
	}
	allowed, err := authorization.CanWithResolvedFacts(ctx, model.Update, model.ResourceDataSources, facts)
	if err != nil {
		return err
	}
	if !allowed {
		return authorization.ErrQueuedAuthorityLost
	}
	return nil
}

type standingSchemaAuthorizationRepository interface {
	ClaimedStandingSchemaAuthorization(context.Context, postgres.DBTX, uuid.UUID, uuid.UUID, requestrepo.StandingSchemaScopes) (requestrepo.StandingSchemaAuthorization, error)
}

func (b *Broker) checkStandingSchema(ctx context.Context, id, claim uuid.UUID) error {
	repo, ok := b.repo.(standingSchemaAuthorizationRepository)
	if !ok {
		return authorization.ErrQueuedAuthorityLost
	}
	const refresh, create, update = "refreshDataSourceSchema", "createPipelineTrigger", "updatePipelineTrigger"
	scopes := requestrepo.StandingSchemaScopes{
		UserRefresh:        authorization.DelegationScopeKey(authorization.SourceDelegatedUser, refresh),
		MachineRefresh:     authorization.DelegationScopeKey(authorization.SourceDelegatedMachine, refresh),
		UserCreate:         authorization.DelegationScopeKey(authorization.SourceDelegatedUser, create),
		UserUpdate:         authorization.DelegationScopeKey(authorization.SourceDelegatedUser, update),
		MachineCreate:      authorization.DelegationScopeKey(authorization.SourceDelegatedMachine, create),
		MachineUpdate:      authorization.DelegationScopeKey(authorization.SourceDelegatedMachine, update),
		UserReviewedPin:    authorization.DelegationScopeKey(authorization.SourceDelegatedUser, authorization.OperationConfirmPipelineTriggerPin),
		MachineReviewedPin: authorization.DelegationScopeKey(authorization.SourceDelegatedMachine, authorization.OperationConfirmPipelineTriggerPin),
	}
	facts, err := postgres.InRead(postgres.WithoutTransaction(ctx), b.txm, func(ctx context.Context, db postgres.DBTX) (requestrepo.StandingSchemaAuthorization, error) {
		return repo.ClaimedStandingSchemaAuthorization(ctx, db, id, claim, scopes)
	})
	if err != nil {
		return err
	}
	trigger, action := facts.TriggerUpdate, model.Update
	switch facts.Operation {
	case create:
		trigger, action = facts.TriggerCreate, model.Create
	case update:
	default:
		return authorization.ErrQueuedAuthorityLost
	}
	for _, check := range []struct {
		facts    model.AuthorizationFacts
		action   model.Action
		resource model.Resource
	}{
		{facts.DataSource, model.Update, model.ResourceDataSources},
		{facts.Pipeline, model.Execute, model.ResourcePipelines},
		{trigger, action, model.ResourcePipelineTriggers},
	} {
		allowed, err := authorization.CanWithResolvedFacts(ctx, check.action, check.resource, check.facts)
		if err != nil {
			return err
		}
		if !allowed {
			return authorization.ErrQueuedAuthorityLost
		}
	}
	return nil
}

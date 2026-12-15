package queriessvc

import (
	"bytes"
	"context"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/connector/bigquery"
	bigqueryclient "github.com/Braidplane/braidplane-core/connector/bigquery/client"
	"github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/connector/mongo"
	"github.com/Braidplane/braidplane-core/connector/sql/snowflake"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	hubspotoauth "github.com/Braidplane/braidplane-core/pkg/hubspot/oauth"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/stripeoauth"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

type DelegatedSavedQuery struct {
	Slug               slug.Slug                            `json:"slug"`
	UpdatedAt          time.Time                            `json:"updated_at"`
	ConnectionRevision int64                                `json:"connection_revision"`
	GitHub             *datasourcessvc.GitHubFileReadAccess `json:"github,omitempty"`
	GitLab             *datasourcessvc.GitLabFileRead       `json:"gitlab,omitempty"`
	WorkspaceAccountID string                               `json:"workspace_account_id,omitempty"`
	BigQueryAccountID  string                               `json:"bigquery_account_id,omitempty"`
}

func SavedQueryAuthorization(org, source, query slug.Slug, actor model.EventActor) authorization.Input {
	return authorization.QueuedActorInput(authorization.Input{
		Operation: "executeQuery", OrgSlug: &org, Action: model.Execute, Resource: model.ResourceQueries,
		Target: model.AuthorizationTarget{Kind: "queries", Slug: query, DataSourceSlug: source},
	}, actor)
}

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

func supportsQueuedBigQuery(config, statement []byte, sink bool) bool {
	if sink {
		return bigquery.SupportsDelegatedAppend(config, statement)
	}
	return bigquery.SupportsDelegatedPipelineRead(config, statement)
}

// ValidQueuedBigQuery verifies that the request has exactly the queued BigQuery operation scope.
func (request ConnectorExecutionRequest) ValidQueuedBigQuery() bool {
	return request.QueuedSource != nil && request.DelegatedQuery == nil && request.ResourceScope == nil &&
		request.HTTPRecordUpdate == nil && !request.ReconcileOnly && request.QueuedSource.GitHub == nil && request.QueuedSource.GitLab == nil &&
		(!request.SinkExecution || !request.Limits.ReadOnly) &&
		bigqueryclient.ValidDelegatedReadConfig(request.ConfigJSON) && supportsQueuedBigQuery(request.ConfigJSON, request.StatementJSON, request.SinkExecution)
}

// BindDelegatedBigQuery validates the admitted credential and installs the read scope at execution.
func (request *ConnectorExecutionRequest) BindDelegatedBigQuery(ctx context.Context) (context.Context, error) {
	if request.DataSourceType != model.DataSourceTypeBigQuery || request.DelegatedQuery == nil && request.QueuedSource == nil {
		return ctx, nil
	}
	if !providercall.HasCheck(ctx) {
		return ctx, authorization.ErrQueuedAuthorityLost
	}
	if request.QueuedSource != nil {
		if !request.ValidQueuedBigQuery() {
			return ctx, authorization.ErrQueuedAuthorityLost
		}
		if err := bigqueryclient.ValidateDelegatedCredential(request.CredentialsJSON, request.QueuedSource.BigQueryAccountID != "", request.Limits.ReadOnly); err != nil {
			return ctx, err
		}
		if request.SinkExecution {
			return ctx, nil
		}
		request.Limits.ReadOnly = true
		return bigquery.WithDelegatedPipelineRead(ctx), nil
	}
	if !request.Limits.ReadOnly || request.SinkExecution || request.ResourceScope != nil || request.ReconcileOnly ||
		!bigquery.SupportsDelegatedSavedRead(request.ConfigJSON, request.StatementJSON) {
		return ctx, authorization.ErrQueuedAuthorityLost
	}
	if err := bigqueryclient.ValidateDelegatedCredential(request.CredentialsJSON, request.DelegatedQuery.BigQueryAccountID != "", true); err != nil {
		return ctx, err
	}
	return bigquery.WithDelegatedSavedRead(ctx), nil
}

// BindDelegatedSnowflakeRead installs the admitted session scope without changing the saved source's authority record.
func (request *ConnectorExecutionRequest) BindDelegatedSnowflakeRead(ctx context.Context) (context.Context, error) {
	if request.DataSourceType != model.DataSourceTypeSnowflake || request.DelegatedQuery == nil && request.QueuedSource == nil {
		return ctx, nil
	}
	if !providercall.HasCheck(ctx) || request.SinkExecution || request.ResourceScope != nil || request.ReconcileOnly ||
		request.DelegatedQuery != nil && (request.QueuedSource != nil || !request.Limits.ReadOnly) {
		return ctx, authorization.ErrQueuedAuthorityLost
	}
	bind := snowflake.WithDelegatedSavedRead
	if request.QueuedSource != nil {
		bind = snowflake.WithDelegatedPipelineRead
	}
	bound, err := bind(ctx, request.ConfigJSON, request.StatementJSON)
	if err != nil {
		return ctx, authorization.ErrQueuedAuthorityLost
	}
	request.Limits.ReadOnly = true
	return bound, nil
}

// BindDelegatedMongoRead binds the provider session to the admitted collection.
func (request *ConnectorExecutionRequest) BindDelegatedMongoRead(ctx context.Context) (context.Context, error) {
	if request.DataSourceType != model.DataSourceTypeMongoDB || request.DelegatedQuery == nil && (request.QueuedSource == nil || request.SinkExecution) {
		return ctx, nil
	}
	collection, ok := mongo.DelegatedSavedReadCollection(request.StatementJSON)
	if !ok || !providercall.HasCheck(ctx) || request.ResourceScope != nil || request.ReconcileOnly || request.SinkExecution ||
		request.DelegatedQuery != nil && (request.QueuedSource != nil || !request.Limits.ReadOnly) || !mongo.SupportsGuardedRead(request.ConfigJSON) {
		return ctx, authorization.ErrQueuedAuthorityLost
	}
	request.Limits.ReadOnly = true
	return mongo.WithDelegatedSavedRead(ctx, collection), nil
}

func hasDelegatedQueryCredential(ds *datasourcessvc.DataSource) bool {
	credential := ds.Credential
	if credential == nil || credential.Status != credentialssvc.CredentialStatusActive ||
		(ds.Type == model.DataSourceTypeStripe && !ds.ReadOnly) {
		return false
	}
	if ds.Type == model.DataSourceTypeGitlab {
		return datasourcessvc.SupportsManagedGitLabFileRead(ds.Config, credential)
	}
	if ds.Type == model.DataSourceTypeGoogleWorkspace {
		return datasourcessvc.SupportsDelegatedWorkspaceProvider(ds.Config, credential)
	}
	if ds.Type == model.DataSourceTypeBigQuery {
		return datasourcessvc.SupportsDelegatedBigQueryProvider(ds.Config, credential, ds.ReadOnly)
	}
	if credential.Kind == credentialssvc.CredentialKindStaticSecret {
		switch ds.Type {
		case model.DataSourceTypeGit:
			return git.SupportsGuardedHTTPSRead(ds.Config) || git.SupportsGuardedSSHRead(ds.Config)
		case model.DataSourceTypeGithub:
			return datasourcessvc.SupportsManagedGitHubFileRead(ds.Config)
		case model.DataSourceTypeMongoDB:
			return mongo.SupportsGuardedRead(ds.Config)
		default:
			return true
		}
	}
	if credential.Kind != credentialssvc.CredentialKindOAuth2Grant {
		return false
	}
	if ds.Type == model.DataSourceTypeStripe {
		provider, err := datasourcessvc.StripeOAuthProvider(ds.Config)
		return err == nil && provider == credential.OAuth.Provider && stripeoauth.ValidAccountID(credential.OAuth.Account.ID)
	}
	if credential.OAuth.Provider != ds.Type.String() {
		return false
	}
	return ds.Type == model.DataSourceTypeHTTP || (ds.Type == model.DataSourceTypeHubSpot && hubspotoauth.ValidAccountID(credential.OAuth.Account.ID))
}

func (s *service) resolveDelegatedQueryCredential(ctx context.Context, org, source slug.Slug,
	ds *datasourcessvc.DataSource, prepared *preparedExecution, actor model.EventActor,
) (context.Context, credentialssvc.RuntimeCredential, error) {
	query := prepared.savedQuery
	if query == nil || !SupportsDelegatedSavedQuery(ds.Type) || !DirectOperationIsReadOnly(ds.Type, prepared.statementJSON) ||
		!hasDelegatedQueryCredential(ds) || ds.Type == model.DataSourceTypeBigQuery && !bigquery.SupportsDelegatedSavedRead(ds.Config, prepared.statementJSON) ||
		ds.Type == model.DataSourceTypeSnowflake && !snowflake.SupportsDelegatedSavedRead(ds.Config, prepared.statementJSON) {
		return ctx, credentialssvc.RuntimeCredential{}, ErrDelegatedQueryUnavailable
	}
	if ds.Type == model.DataSourceTypeMongoDB {
		if _, ok := mongo.DelegatedSavedReadCollection(prepared.statementJSON); !ok {
			return ctx, credentialssvc.RuntimeCredential{}, ErrDelegatedQueryUnavailable
		}
	}
	version := credentialssvc.RuntimeCredentialVersion(ds.Credential.Slug, ds.Credential.UpdatedAt)
	connectionRevision := ds.ConnectionRevision
	requireLiveToken := false
	check := func(ctx context.Context) error {
		return s.txm.RunRead(ctx, func(ctx context.Context, db postgres.DBTX) error {
			if _, err := authorization.DelegatedProviderBinding(ctx, db, SavedQueryAuthorization(org, source, query.Slug, actor)); err != nil {
				return err
			}
			current, _, err := s.repo.FindBySlug(ctx, db, org, source, query.Slug)
			if err != nil {
				return err
			}
			if !current.UpdatedAt.Equal(query.UpdatedAt) || !bytes.Equal(current.Data, prepared.savedQueryData) {
				return authorization.ErrQueuedAuthorityLost
			}
			currentSource, err := s.datasourcesSvc.FindBySlug(ctx, org, source)
			if err != nil {
				return err
			}
			if !hasDelegatedQueryCredential(currentSource) || currentSource.Type != ds.Type || !currentSource.IsActive ||
				currentSource.ConnectionRevision != connectionRevision || !bytes.Equal(currentSource.Config, ds.Config) ||
				currentSource.Credential.Kind != ds.Credential.Kind ||
				currentSource.Credential.OAuth.Account.ID != ds.Credential.OAuth.Account.ID ||
				credentialssvc.RuntimeCredentialVersion(currentSource.Credential.Slug, currentSource.Credential.UpdatedAt) != version {
				return authorization.ErrQueuedAuthorityLost
			}
			if requireLiveToken && !currentSource.Credential.OAuth.AccessTokenExpiresAt.After(time.Now()) {
				return authorization.ErrQueuedAuthorityLost
			}
			return nil
		})
	}
	acceptVersion := func(ctx context.Context, reference string) error {
		if reference != version {
			if ds.Credential.Kind != credentialssvc.CredentialKindOAuth2Grant ||
				connectionRevision != ds.ConnectionRevision || !strings.HasPrefix(reference, ds.Credential.Slug.String()+"/") {
				return authorization.ErrQueuedAuthorityLost
			}
			// Persisting an OAuth renewal advances both revisions in one transaction.
			connectionRevision++
		}
		version = reference
		return check(ctx)
	}
	ctx = providercall.WithCheck(ctx, check)
	isGitHub, isGitLab := ds.Type == model.DataSourceTypeGithub, ds.Type == model.DataSourceTypeGitlab
	switch {
	case isGitHub:
		ctx = datasourcessvc.WithGitHubFileRead(ctx, ds.Config, version, check)
	case isGitLab:
		ctx = datasourcessvc.WithGitLabFileRead(ctx, ds.Config, version, ds.Credential.OAuth.Account.ID, func(ctx context.Context, reference string) error {
			requireLiveToken = true
			return acceptVersion(ctx, reference)
		})
	}
	if isGitHub || isGitLab {
		auth, err := s.datasourcesSvc.ResolveGitExecutionAuth(ctx, org, source)
		if err != nil {
			return ctx, credentialssvc.RuntimeCredential{}, err
		}
		if auth == nil || (auth.GitHubFileRead != nil) != isGitHub || (auth.GitLabFileRead != nil) != isGitLab ||
			(isGitLab && auth.GitLabFileRead.AccountID != ds.Credential.OAuth.Account.ID) || auth.CredentialReference != version ||
			auth.DataSourceType != ds.Type || auth.GitConfigurationHash != model.GitConfigurationHash(ds.Config) {
			if auth != nil {
				clear(auth.CredentialsJSON)
			}
			return ctx, credentialssvc.RuntimeCredential{}, authorization.ErrQueuedAuthorityLost
		}
		if err := providercall.Check(ctx); err != nil {
			clear(auth.CredentialsJSON)
			return ctx, credentialssvc.RuntimeCredential{}, err
		}
		query.ConnectionRevision, query.GitHub, query.GitLab = connectionRevision, auth.GitHubFileRead, auth.GitLabFileRead
		return ctx, credentialssvc.RuntimeCredential{Kind: ds.Credential.Kind, Version: version, PlaintextJSON: auth.CredentialsJSON}, nil
	}
	runtime, err := s.credentials.ResolveRuntimeCredential(ctx, credentialssvc.ResolveRuntimeCredentialParams{
		Owner: credentialssvc.CredentialOwner{OrgSlug: org, DataSourceSlug: source}, Actor: actor, ExpectedVersion: version,
	})
	if err != nil {
		if ds.Type == model.DataSourceTypeGoogleWorkspace || ds.Type == model.DataSourceTypeBigQuery {
			var denied providercall.DispatchDeniedError
			if xerror.As(err, &denied) {
				err = denied.Unwrap()
			}
			if xerror.Is(err, credentialssvc.ErrCredentialNotFound) || xerror.Is(err, credentialssvc.ErrProviderGrantRevoked) {
				err = authorization.ErrQueuedAuthorityLost
			}
		}
		if xerror.Is(err, credentialssvc.ErrRuntimeCredentialChanged) {
			err = authorization.ErrQueuedAuthorityLost
		}
		return ctx, credentialssvc.RuntimeCredential{}, err
	}
	if runtime.Version != version && runtime.Kind != ds.Credential.Kind {
		clear(runtime.PlaintextJSON)
		return ctx, credentialssvc.RuntimeCredential{}, authorization.ErrQueuedAuthorityLost
	}
	if ds.Type == model.DataSourceTypeGoogleWorkspace {
		requireLiveToken = true
		query.WorkspaceAccountID = ds.Credential.OAuth.Account.ID
	}
	if ds.Type == model.DataSourceTypeBigQuery && ds.Credential.Kind == credentialssvc.CredentialKindOAuth2Grant {
		requireLiveToken = true
		query.BigQueryAccountID = ds.Credential.OAuth.Account.ID
	}
	if err := acceptVersion(ctx, runtime.Version); err != nil {
		clear(runtime.PlaintextJSON)
		return ctx, credentialssvc.RuntimeCredential{}, err
	}
	query.ConnectionRevision = connectionRevision
	return ctx, runtime, nil
}

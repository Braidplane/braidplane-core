package datasourcessvc

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	bigquery "github.com/Braidplane/braidplane-core/connector/bigquery/client"
	"github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/connector/mongo"
	snowflake "github.com/Braidplane/braidplane-core/connector/sql/snowflake/client"
	"github.com/Braidplane/braidplane-core/connector/stripe"
	bq "github.com/Braidplane/braidplane-core/pkg/connector/bigquery"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/schemaquota"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	hubspotoauth "github.com/Braidplane/braidplane-core/pkg/hubspot/oauth"
	"github.com/Braidplane/braidplane-core/pkg/stripeoauth"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

// SupportsDelegatedBigQueryProvider checks the saved project and current credential metadata.
func SupportsDelegatedBigQueryProvider(config []byte, credential *credentialssvc.CredentialMetadata, readOnly bool) bool {
	if credential == nil || credential.Status != credentialssvc.CredentialStatusActive || !bigquery.ValidDelegatedReadConfig(config) {
		return false
	}
	if credential.Kind == credentialssvc.CredentialKindStaticSecret {
		return true
	}
	return credential.Kind == credentialssvc.CredentialKindOAuth2Grant && credential.OAuth.Provider == model.DataSourceTypeBigQuery.String() &&
		strings.TrimSpace(credential.OAuth.Account.ID) != "" && !credential.OAuth.AccessTokenExpiresAt.IsZero() && bq.AllowsMode(credential.OAuth.Scopes, readOnly)
}

func schemaProviderVersion(ds *repods.DataSource) string {
	if ds.Type == model.DataSourceTypeGithub {
		return gitHubFileReadCredentialVersion(ds)
	}
	if ds.Type == model.DataSourceTypeGitlab {
		return gitLabFileReadCredentialVersion(ds)
	}
	if ds.Credential == nil || ds.Credential.Slug == "" || ds.Credential.Status != "active" ||
		((ds.Type == model.DataSourceTypeMySQL || ds.Type == model.DataSourceTypeS3 || ds.Type == model.DataSourceTypeFTP) &&
			ds.Credential.Kind != credentialssvc.CredentialKindStaticSecret.String()) {
		return ""
	}
	if ds.Type == model.DataSourceTypeHubSpot && ds.Credential.Kind != credentialssvc.CredentialKindStaticSecret.String() &&
		(ds.Credential.Kind != credentialssvc.CredentialKindOAuth2Grant.String() || ds.Credential.Provider != "hubspot" ||
			!hubspotoauth.ValidAccountID(ds.Credential.Account.ID)) {
		return ""
	}
	if ds.Type == model.DataSourceTypeStripe {
		provider, err := StripeOAuthProvider(ds.Config)
		if err != nil || !ds.IsActive || !ds.ReadOnly || ds.Credential.RevokedAt != nil {
			return ""
		}
		if ds.Credential.Kind != credentialssvc.CredentialKindStaticSecret.String() &&
			(ds.Credential.Kind != credentialssvc.CredentialKindOAuth2Grant.String() || ds.Credential.Provider != provider ||
				!stripeoauth.ValidAccountID(ds.Credential.Account.ID)) {
			return ""
		}
	}
	if ds.Type == model.DataSourceTypeGit && (ds.Credential.Kind != credentialssvc.CredentialKindStaticSecret.String() ||
		(!git.SupportsGuardedHTTPSRead(ds.Config) && !git.SupportsGuardedSSHRead(ds.Config))) {
		return ""
	}
	if ds.Type == model.DataSourceTypeMongoDB && (!ds.IsActive || ds.Credential.Kind != credentialssvc.CredentialKindStaticSecret.String() ||
		!mongo.SupportsGuardedRead(ds.Config)) {
		return ""
	}
	if ds.Type == model.DataSourceTypeSnowflake {
		var config snowflake.Config
		if !ds.IsActive || ds.Credential.Kind != credentialssvc.CredentialKindStaticSecret.String() ||
			json.Unmarshal(ds.Config, &config) != nil || !snowflake.ValidSchemaAccount(config.Account) {
			return ""
		}
	}
	if ds.Type == model.DataSourceTypeGoogleWorkspace {
		credential, err := toCredentialMetadataFromRepo(ds.Credential)
		if err != nil || !ds.IsActive || !SupportsDelegatedWorkspaceProvider(ds.Config, credential) {
			return ""
		}
	}
	if ds.Type == model.DataSourceTypeBigQuery {
		credential, err := toCredentialMetadataFromRepo(ds.Credential)
		if err != nil || !ds.IsActive || !SupportsDelegatedBigQueryProvider(ds.Config, credential, ds.ReadOnly) {
			return ""
		}
	}
	return credentialssvc.RuntimeCredentialVersion(ds.Credential.Slug, ds.Credential.UpdatedAt)
}

func schemaProviderConfig(ds *repods.DataSource) string {
	digest := sha256.Sum256(ds.Config)
	return hex.EncodeToString(digest[:])
}

func supportsDelegatedSchema(dsType model.DataSourceType) bool {
	switch dsType {
	case model.DataSourceTypeHTTP, model.DataSourceTypePostgres, model.DataSourceTypeMySQL, model.DataSourceTypeHubSpot, model.DataSourceTypeStripe, model.DataSourceTypeS3, model.DataSourceTypeFTP,
		model.DataSourceTypeGit, model.DataSourceTypeGithub, model.DataSourceTypeGitlab, model.DataSourceTypeGoogleWorkspace, model.DataSourceTypeBigQuery,
		model.DataSourceTypeMongoDB, model.DataSourceTypeSnowflake:
		return true
	default:
		return false
	}
}

// Native sources can use a configured endpoint. Keep delegated endpoint
// restrictions separate from the common credential and revision checks.
func importProviderVersion(ds *repods.DataSource, delegated bool) string {
	if delegated || ds.Type != model.DataSourceTypeBigQuery {
		return schemaProviderVersion(ds)
	}
	c := ds.Credential
	if !ds.IsActive || c == nil || c.Slug == "" || c.Status != "active" || c.RevokedAt != nil {
		return ""
	}
	if c.Kind != credentialssvc.CredentialKindStaticSecret.String() && (c.Kind != credentialssvc.CredentialKindOAuth2Grant.String() ||
		c.Provider != ds.Type.String() || strings.TrimSpace(c.Account.ID) == "" || c.AccessTokenExpiresAt == nil || !bq.AllowsMode(c.Scopes, ds.ReadOnly)) {
		return ""
	}
	return credentialssvc.RuntimeCredentialVersion(c.Slug, c.UpdatedAt)
}

func schemaProviderMatches(ds *repods.DataSource, pin *jobs.SchemaImportProvider, version string, delegated bool) bool {
	if ds == nil || pin == nil || version == "" || !supportsDelegatedSchema(ds.Type) ||
		pin.MySQL != (ds.Type == model.DataSourceTypeMySQL) || pin.HubSpot != (ds.Type == model.DataSourceTypeHubSpot) ||
		pin.Stripe != (ds.Type == model.DataSourceTypeStripe) ||
		pin.S3 != (ds.Type == model.DataSourceTypeS3) || pin.FTP != (ds.Type == model.DataSourceTypeFTP) ||
		pin.Git != (ds.Type == model.DataSourceTypeGit && git.SupportsGuardedHTTPSRead(ds.Config)) ||
		pin.GitSSH != (ds.Type == model.DataSourceTypeGit && git.SupportsGuardedSSHRead(ds.Config)) ||
		(pin.GitHub != nil) != (ds.Type == model.DataSourceTypeGithub) ||
		(pin.GitLabAccountID != "") != (ds.Type == model.DataSourceTypeGitlab) ||
		(pin.WorkspaceAccountID != "") != (ds.Type == model.DataSourceTypeGoogleWorkspace) ||
		pin.BigQuery != (ds.Type == model.DataSourceTypeBigQuery) || pin.MongoDB != (ds.Type == model.DataSourceTypeMongoDB) ||
		pin.Snowflake != (ds.Type == model.DataSourceTypeSnowflake) ||
		importProviderVersion(ds, delegated) != version || schemaProviderConfig(ds) != pin.ConfigDigest {
		return false
	}
	if pin.GitLabAccountID != "" && ds.Credential.Account.ID != pin.GitLabAccountID {
		return false
	}
	if pin.WorkspaceAccountID != "" && ds.Credential.Account.ID != pin.WorkspaceAccountID {
		return false
	}
	if pin.BigQuery && ds.Credential.Account.ID != pin.BigQueryAccountID {
		return false
	}
	revision := pin.ConnectionRevision
	if version != pin.CredentialVersion {
		if ds.Credential.Kind != credentialssvc.CredentialKindOAuth2Grant.String() ||
			!strings.HasPrefix(pin.CredentialVersion, ds.Credential.Slug.String()+"/") {
			return false
		}
		revision++
	}
	return ds.ConnectionTestRevision == revision
}

func (s *service) verifySchemaProvider(ctx context.Context, args jobs.DataSourceSchemaImportArgs, version string, requireLiveToken bool) error {
	return s.txm.RunRead(ctx, func(ctx context.Context, db postgres.DBTX) error {
		if _, err := s.schemaRepo.FindCurrentImportAttemptByDataSourceSlug(ctx, db, args.OrganizationSlug, args.DataSourceSlug, args.AttemptID); err != nil {
			return err
		}
		ds, err := s.repo.FindBySlug(ctx, db, args.OrganizationSlug, args.DataSourceSlug)
		if err != nil {
			return err
		}
		if !schemaProviderMatches(ds, args.Provider, version, args.Delegated) {
			return authorization.ErrQueuedAuthorityLost
		}
		if requireLiveToken && !ds.Credential.AccessTokenExpiresAt.After(time.Now()) {
			return authorization.ErrQueuedAuthorityLost
		}
		if args.Provider.GitHub != nil {
			current, err := s.gitHubFileReadBinding(ctx, args.OrganizationSlug, ds.Config)
			if err != nil {
				return err
			}
			if current != *args.Provider.GitHub {
				return authorization.ErrQueuedAuthorityLost
			}
		}
		return nil
	})
}

func (s *service) runAuthorizedSchemaImport(ctx context.Context, args jobs.DataSourceSchemaImportArgs, run func(context.Context) error) error {
	jobID := authorization.QueuedJobID(ctx)
	if args.StandingPreflight {
		if !args.Delegated || args.Provider == nil || jobID <= 0 {
			return authorization.ErrQueuedDelegationDenied
		}
		request, err := json.Marshal(args)
		if err != nil {
			return xerror.Unexpected().With(err)
		}
		return s.txm.RunInTx(postgres.WithConsistentSnapshot(ctx), func(ctx context.Context, tx postgres.DBTX) error {
			if _, err := authorization.CheckStandingPreflightSchemaJob(ctx, tx, jobID, request); err != nil {
				return err
			}
			return run(ctx)
		})
	}
	return authorization.RunQueuedOperation(ctx, s.txm, jobID, args.Delegated, schemaImportAuthorization(args), args, func(ctx context.Context) error {
		if !args.Delegated && jobID > 0 {
			if err := s.txm.RunRead(ctx, func(ctx context.Context, tx postgres.DBTX) error {
				return authorization.RefuseStandingSchemaJobAsNative(ctx, tx, jobID)
			}); err != nil {
				return err
			}
		}
		return run(ctx)
	})
}

func (s *service) introspectPinnedSchema(
	ctx context.Context,
	jobID int64,
	args jobs.DataSourceSchemaImportArgs,
	ds *repods.DataSource,
) (SchemaResult, string, error) {
	version := args.Provider.CredentialVersion
	var githubToken *GitHubFileReadToken
	var gitlabRead *GitLabFileRead
	requireLiveToken := false
	check := func(ctx context.Context) error {
		if githubToken != nil && !githubToken.ExpiresAt.After(time.Now()) {
			return authorization.ErrQueuedAuthorityLost
		}
		ctx = postgres.WithoutTransaction(ctx)
		return s.runAuthorizedSchemaImport(ctx, args, func(ctx context.Context) error {
			return s.verifySchemaProvider(ctx, args, version, requireLiveToken)
		})
	}
	if args.Delegated {
		ctx = providercall.WithCheck(ctx, check)
	}
	if args.IsDelegatedStripe() {
		if err := check(ctx); err != nil {
			return nil, version, err
		}
		schema, err := s.projectStripeSchema(ctx)
		return schema, version, err
	}
	var payload []byte
	var err error
	switch {
	case args.Provider.GitHub != nil:
		payload, githubToken, err = s.resolveGitHubFileRead(ctx, args.OrganizationSlug, ds.Config, *args.Provider.GitHub)
	case args.IsDelegatedGitLab():
		payload, gitlabRead, err = s.resolveGitLabFileRead(ctx, args.OrganizationSlug, ds, version, args.Provider.GitLabAccountID, false,
			func(ctx context.Context, renewed string) error {
				version = renewed
				requireLiveToken = true
				return check(ctx)
			})
	default:
		var runtime credentialssvc.RuntimeCredential
		runtime, err = s.credentials.ResolveRuntimeCredential(ctx, credentialssvc.ResolveRuntimeCredentialParams{
			Owner: credentialssvc.CredentialOwner{OrgSlug: args.OrganizationSlug, DataSourceSlug: args.DataSourceSlug},
			Actor: args.Actor, ExpectedVersion: version,
		})
		payload = runtime.PlaintextJSON
		if err == nil {
			// A refresh initiated by these credentials can advance their revision.
			version = runtime.Version
			requireLiveToken = args.IsDelegatedWorkspace() || args.Provider.BigQueryAccountID != ""
		}
	}
	defer clear(payload)
	if err != nil {
		if xerror.Is(err, credentialssvc.ErrRuntimeCredentialChanged) {
			err = authorization.ErrQueuedAuthorityLost
		}
		return nil, version, err
	}
	if err := check(ctx); err != nil {
		return nil, version, err
	}
	schema, err := s.readIsolatedSchema(ctx, SchemaIntrospectionRequest{
		OrganizationSlug: args.OrganizationSlug, DataSourceSlug: args.DataSourceSlug, DataSourceType: ds.Type,
		StandingPreflight: args.StandingPreflight, DelegatedJobID: jobID, ConfigJSON: ds.Config, CredentialsJSON: payload, CredentialReference: version, GitHubToken: githubToken, GitLabRead: gitlabRead,
		BigQueryOAuth:  args.Provider.BigQueryAccountID != "",
		MaxResultBytes: s.schemaMaxBytes, MaxResultItems: s.schemaMaxItems,
	})
	return schema, version, err
}

func (s *service) projectStripeSchema(ctx context.Context) (SchemaResult, error) {
	ctx = schemaquota.WithQuota(ctx, s.schemaMaxItems, s.schemaMaxBytes)
	catalog, err := stripe.ProjectSchema(ctx)
	if err != nil {
		return nil, err
	}
	schema, err := schemaFromStripe(model.DataSourceTypeStripe, catalog)
	if err != nil {
		return nil, err
	}
	if _, err := encodeSchemaResult(schema, s.schemaMaxBytes, s.schemaMaxItems); err != nil {
		return nil, err
	}
	return schema, nil
}

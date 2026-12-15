package queriessvc

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

type QueuedConnectorSource struct {
	JobID              int64                                  `json:"job_id"`
	WebhookReplay      bool                                   `json:"webhook_replay,omitempty"`
	StandingSchedule   bool                                   `json:"standing_schedule,omitempty"`
	CompletionClaim    *authorization.StandingCompletionClaim `json:"completion_claim,omitempty"`
	SavedConfigDigest  string                                 `json:"saved_config_digest"`
	ConnectionRevision int64                                  `json:"connection_revision"`
	GitHub             *datasourcessvc.GitHubFileReadAccess   `json:"github,omitempty"`
	GitLab             *datasourcessvc.GitLabFileRead         `json:"gitlab,omitempty"`
	BigQueryAccountID  string                                 `json:"bigquery_account_id,omitempty"`
}

func queuedConnectorSource(ctx context.Context, source *datasourcessvc.DataSource) *QueuedConnectorSource {
	id, replay, standing := authorization.QueuedConnectorJob(ctx)
	if id <= 0 {
		return nil
	}
	queued := &QueuedConnectorSource{
		JobID: id, WebhookReplay: replay, StandingSchedule: standing,
		SavedConfigDigest: jsonPayloadVersion(source.Config), ConnectionRevision: source.ConnectionRevision,
	}
	if claim, ok := authorization.StandingCompletionClaimFromContext(ctx); ok {
		queued.CompletionClaim = &claim
	}
	return queued
}

func (s *service) resolveQueuedExecutionPayload(ctx context.Context, org, source slug.Slug, saved *datasourcessvc.DataSource, pin *QueuedConnectorSource,
) (context.Context, []byte, []byte, string, string, string, error) {
	if pin == nil || saved.Credential == nil || saved.Credential.Status != credentialssvc.CredentialStatusActive {
		return ctx, nil, nil, "", "", "", authorization.ErrQueuedAuthorityLost
	}
	credentialSlug := saved.Credential.Slug
	version := credentialssvc.RuntimeCredentialVersion(credentialSlug, saved.Credential.UpdatedAt)
	isGitHub, isGitLab := saved.Type == model.DataSourceTypeGithub, saved.Type == model.DataSourceTypeGitlab
	isWorkspace := saved.Type == model.DataSourceTypeGoogleWorkspace
	isBigQuery := saved.Type == model.DataSourceTypeBigQuery
	if isBigQuery && saved.Credential.Kind == credentialssvc.CredentialKindOAuth2Grant {
		pin.BigQueryAccountID = saved.Credential.OAuth.Account.ID
	}
	requireLiveToken := false
	check := func(ctx context.Context) error {
		return authorization.RunQueuedPublication(postgres.WithoutTransaction(ctx), s.txm, func(ctx context.Context, _ postgres.DBTX) error {
			current, err := s.datasourcesSvc.FindBySlug(ctx, org, source)
			if xerror.Is(err, datasourcessvc.ErrDataSourceNotFound) {
				return authorization.ErrQueuedAuthorityLost
			}
			if err != nil {
				return err
			}
			if current.Credential == nil || !current.IsActive || current.Type != saved.Type || current.ReadOnly != saved.ReadOnly ||
				current.ConnectionRevision != pin.ConnectionRevision || !bytes.Equal(current.Config, saved.Config) ||
				current.Credential.Status != credentialssvc.CredentialStatusActive ||
				current.Credential.Kind != saved.Credential.Kind ||
				current.Credential.OAuth.Provider != saved.Credential.OAuth.Provider ||
				current.Credential.OAuth.Account.ID != saved.Credential.OAuth.Account.ID ||
				credentialssvc.RuntimeCredentialVersion(current.Credential.Slug, current.Credential.UpdatedAt) != version {
				return authorization.ErrQueuedAuthorityLost
			}
			if isGitLab && !datasourcessvc.SupportsManagedGitLabFileRead(current.Config, current.Credential) ||
				isWorkspace && !datasourcessvc.SupportsDelegatedWorkspaceProvider(current.Config, current.Credential) ||
				isBigQuery && !datasourcessvc.SupportsDelegatedBigQueryProvider(current.Config, current.Credential, current.ReadOnly) ||
				requireLiveToken && !current.Credential.OAuth.AccessTokenExpiresAt.After(time.Now()) {
				return authorization.ErrQueuedAuthorityLost
			}
			return nil
		})
	}
	ctx = providercall.WithCheck(ctx, check)
	if err := providercall.Check(ctx); err != nil {
		return ctx, nil, nil, "", "", "", err
	}
	accept := func(ctx context.Context, reference string) error {
		if issuedSlug, _, ok := strings.Cut(reference, "/"); !ok || issuedSlug != credentialSlug.String() {
			return authorization.ErrQueuedAuthorityLost
		}
		if reference != version {
			if saved.Credential.Kind != credentialssvc.CredentialKindOAuth2Grant || pin.ConnectionRevision != saved.ConnectionRevision {
				return authorization.ErrQueuedAuthorityLost
			}
			// Persisting an OAuth renewal advances the credential and connection together.
			pin.ConnectionRevision++
		}
		version = reference
		return providercall.Check(ctx)
	}
	switch {
	case isGitHub:
		ctx = datasourcessvc.WithGitHubFileRead(ctx, saved.Config, version, check)
	case isGitLab:
		ctx = datasourcessvc.WithGitLabFileRead(ctx, saved.Config, version, saved.Credential.OAuth.Account.ID, func(ctx context.Context, reference string) error {
			requireLiveToken = true
			return accept(ctx, reference)
		})
	}
	if isGitHub || isGitLab {
		auth, err := s.datasourcesSvc.ResolveGitExecutionAuth(ctx, org, source)
		if err != nil {
			return ctx, nil, nil, "", "", "", err
		}
		if auth == nil || (auth.GitHubFileRead != nil) != isGitHub || (auth.GitLabFileRead != nil) != isGitLab ||
			(isGitLab && auth.GitLabFileRead.AccountID != saved.Credential.OAuth.Account.ID) || auth.DataSourceType != saved.Type ||
			auth.GitConfigurationHash != model.GitConfigurationHash(saved.Config) || auth.CredentialReference != version {
			if auth != nil {
				clear(auth.CredentialsJSON)
			}
			return ctx, nil, nil, "", "", "", authorization.ErrQueuedAuthorityLost
		}
		if err := providercall.Check(ctx); err != nil {
			clear(auth.CredentialsJSON)
			return ctx, nil, nil, "", "", "", err
		}
		pin.GitHub, pin.GitLab = auth.GitHubFileRead, auth.GitLabFileRead
		return ctx, saved.Config, auth.CredentialsJSON, pin.SavedConfigDigest, jsonPayloadVersion(auth.CredentialsJSON), version, nil
	}
	config, credentials, configVersion, credentialVersion, reference, err := s.resolveExecutionPayload(ctx, org, source, saved, version)
	if xerror.Is(err, credentialssvc.ErrRuntimeCredentialChanged) {
		err = authorization.ErrQueuedAuthorityLost
	}
	if isWorkspace || isBigQuery {
		var denied providercall.DispatchDeniedError
		if xerror.As(err, &denied) {
			err = denied.Unwrap()
		}
		if xerror.Is(err, credentialssvc.ErrCredentialNotFound) || xerror.Is(err, credentialssvc.ErrProviderGrantRevoked) {
			err = authorization.ErrQueuedAuthorityLost
		}
		requireLiveToken = saved.Credential.Kind == credentialssvc.CredentialKindOAuth2Grant
	}
	if err != nil {
		clear(credentials)
		return ctx, nil, nil, "", "", "", err
	}
	if err := accept(ctx, reference); err != nil {
		clear(credentials)
		return ctx, nil, nil, "", "", "", err
	}
	return ctx, config, credentials, configVersion, credentialVersion, reference, nil
}

func (request ConnectorExecutionRequest) ValidQueuedManagedGitRead() bool {
	if request.QueuedSource == nil || request.DelegatedQuery != nil || request.SinkExecution || request.ReconcileOnly ||
		request.ResourceScope != nil || request.HTTPRecordUpdate != nil || !DirectOperationIsReadOnly(request.DataSourceType, request.StatementJSON) {
		return false
	}
	if request.DataSourceType == model.DataSourceTypeGitlab && git.IsGitLabReport(request.StatementJSON) {
		if !request.Limits.ReadOnly || len(request.Parameters) != 0 || request.GitBranchCursor != nil || request.QueuedSource.GitLab == nil || request.QueuedSource.GitLab.AccountID == "" || request.QueuedSource.JobID <= 0 {
			return false
		}
	}
	return (request.DataSourceType == model.DataSourceTypeGithub && request.QueuedSource.GitHub != nil && request.QueuedSource.GitLab == nil) ||
		(request.DataSourceType == model.DataSourceTypeGitlab && request.QueuedSource.GitHub == nil && request.QueuedSource.GitLab != nil)
}

func (request ConnectorExecutionRequest) QueuedManagedGitConfig() ([]byte, error) {
	if !request.ValidQueuedManagedGitRead() {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	if request.QueuedSource.GitHub != nil {
		return datasourcessvc.GitHubFileReadConfig(request.ConfigJSON, &request.QueuedSource.GitHub.Token)
	}
	return datasourcessvc.GitLabFileReadConfig(request.ConfigJSON, request.QueuedSource.GitLab)
}

// BindQueuedManagedGit derives the remote and project from the same authorized
// saved selection. Only a full-project OAuth source can read project reports.
func (request ConnectorExecutionRequest) BindQueuedManagedGit(ctx context.Context) (context.Context, []byte, error) {
	config, err := request.QueuedManagedGitConfig()
	if err != nil {
		return nil, nil, err
	}
	if request.DataSourceType == model.DataSourceTypeGitlab && git.IsGitLabReport(request.StatementJSON) {
		var saved git.ProviderConfig
		if !providercall.HasCheck(ctx) || json.Unmarshal(request.ConfigJSON, &saved) != nil || saved.BasePath != "" || request.QueuedSource.SavedConfigDigest != jsonPayloadVersion(request.ConfigJSON) {
			return nil, nil, authorization.ErrQueuedAuthorityLost
		}
		ctx = git.WithGitLabReport(ctx, saved.Repository)
	}
	return ctx, config, nil
}

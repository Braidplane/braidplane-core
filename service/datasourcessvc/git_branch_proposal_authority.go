package datasourcessvc

import (
	"context"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
)

type gitBranchProposalCredentialKey struct{}

type gitBranchProposalCredential struct {
	authority model.PipelineProposalAuthorityPayload
	version   string
	expires   time.Time
	check     func(context.Context, string) error
}

func WithGitBranchProposalCredential(ctx context.Context, authority model.PipelineProposalAuthorityPayload, check func(context.Context, string) error) (context.Context, func() string) {
	guard := &gitBranchProposalCredential{authority: authority, version: authority.GitCredentialSlug + "/" + authority.GitCredentialRevision, check: check}
	ctx = providercall.WithCheck(context.WithValue(ctx, gitBranchProposalCredentialKey{}, guard), func(ctx context.Context) error {
		if guard.check == nil || (!guard.expires.IsZero() && !guard.expires.After(time.Now())) {
			return authorization.ErrQueuedAuthorityLost
		}
		return guard.check(postgres.WithoutTransaction(ctx), guard.version)
	})
	return ctx, func() string { return guard.version }
}

func HasGitBranchProposalCredentialCheck(ctx context.Context, authority model.PipelineProposalAuthorityPayload) bool {
	guard, ok := ctx.Value(gitBranchProposalCredentialKey{}).(*gitBranchProposalCredential)
	return ok && guard.authority == authority && providercall.HasCheck(ctx)
}

func (s *service) resolveGitBranchProposalAuth(ctx context.Context, org slug.Slug, ds *repods.DataSource, authority model.PipelineProposalAuthorityPayload) (*GitExecutionAuth, error) {
	if authority.PublicationMode != model.PipelineProposalModeRepositoryCredential || authority.AuthoritySource != "git_data_source_credential" ||
		ds.Type != model.DataSourceTypeGit || !ds.IsActive || ds.ReadOnly || ds.Slug.String() != authority.GitDataSourceSlug ||
		ds.Credential == nil || ds.Credential.Kind != credentialssvc.CredentialKindStaticSecret.String() || ds.Credential.Status != "active" || ds.Credential.RevokedAt != nil ||
		ds.Credential.Slug.String() != authority.GitCredentialSlug || ds.Credential.UpdatedAt.UTC().Format(time.RFC3339Nano) != authority.GitCredentialRevision ||
		model.GitConfigurationHash(ds.Config) != authority.GitConfigurationHash {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	if err := s.connectorRegistry.Require(ds.Type, storedConnectorMethod(ds.Type, ds.Credential)); err != nil {
		return nil, err
	}
	version := credentialssvc.RuntimeCredentialVersion(ds.Credential.Slug, ds.Credential.UpdatedAt)
	payload, reference, err := s.resolveVersionedCredentialPayload(ctx, org, ds, version)
	if xerror.Is(err, credentialssvc.ErrRuntimeCredentialChanged) {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	if err != nil {
		return nil, err
	}
	if err := providercall.Check(ctx); err != nil {
		clear(payload)
		return nil, err
	}
	return &GitExecutionAuth{
		GitConfigurationHash: authority.GitConfigurationHash, GitWritable: true, GitDataSourceSlug: authority.GitDataSourceSlug,
		GitCredentialSlug: authority.GitCredentialSlug, GitCredentialRevision: authority.GitCredentialRevision,
		CredentialReference: reference, DataSourceType: ds.Type, ConfigJSON: ds.Config, CredentialsJSON: payload,
	}, nil
}

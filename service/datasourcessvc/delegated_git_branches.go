package datasourcessvc

import (
	"context"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/connector"
	gitconnector "github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/executiondelivery"
	"github.com/Braidplane/braidplane-core/pkg/hostguard"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/postgres/mcpauth"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
)

const (
	ListDataSourceBranchesOperation   = "listDataSourceBranches"
	SelectProviderRepositoryOperation = "selectDataSourceProviderRepository"
	AttachGitLabConnectionOperation   = "attachDataSourceOrganizationGitLabConnection"
)

type DelegatedGitBranchBinding struct {
	Operation     string `json:"operation,omitempty"`
	Authorization mcpauth.QueuedAuthorization
	Source        slug.Slug
	Config        json.RawMessage
	Revision      int64
}

func (b DelegatedGitBranchBinding) GitOperation() string {
	if b.Operation == "" {
		return ListDataSourceBranchesOperation
	}
	return b.Operation
}

func (b DelegatedGitBranchBinding) IsConnectionProbe() bool {
	switch b.GitOperation() {
	case SelectProviderRepositoryOperation, AttachGitLabConnectionOperation:
		return true
	default:
		return false
	}
}

// DelegatedGitBranchListing reports whether the composition can use a guarded worker for branch reads.
type DelegatedGitBranchListing interface {
	SupportsDelegatedGitBranchListing() bool
}

func (s *service) SupportsDelegatedGitBranchListing() bool {
	executor, ok := s.gitBranchLister.(DelegatedGitBranchListing)
	return ok && executor.SupportsDelegatedGitBranchListing()
}

func (d ServiceWithLogging) SupportsDelegatedGitBranchListing() bool {
	service, ok := d._base.(DelegatedGitBranchListing)
	return ok && service.SupportsDelegatedGitBranchListing()
}

func (s *service) listDelegatedGitBranches(ctx context.Context, org, source slug.Slug) ([]DataSourceBranch, error) {
	admitted, err := s.findRepoDataSource(ctx, org, source)
	if err != nil {
		return nil, err
	}
	input := authorization.QueuedActorInput(authorization.Input{
		Operation: ListDataSourceBranchesOperation, Action: model.Read, Resource: model.ResourceDataSources,
		OrgSlug: &org, Target: model.AuthorizationTarget{Kind: "datasources", Slug: source},
	}, authorization.DelegatedActor(ctx))
	branches, err := s.runDelegatedGitRead(ctx, org, admitted, input, mcpauth.QueuedAuthorization{})
	return branches, err
}

func (s *service) runDelegatedGitRead(ctx context.Context, org slug.Slug, admitted *repods.DataSource, input authorization.Input, expectedAuthorization mcpauth.QueuedAuthorization) ([]DataSourceBranch, error) {
	probe := (DelegatedGitBranchBinding{Operation: input.Operation}).IsConnectionProbe()
	source := admitted.Slug
	if !s.SupportsDelegatedGitBranchListing() {
		return nil, connector.ErrConnectorUnavailable
	}
	if (!probe && !admitted.IsActive) || admitted.Credential == nil {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	if err := s.connectorRegistry.Require(admitted.Type, storedConnectorMethod(admitted.Type, admitted.Credential)); err != nil {
		return nil, err
	}
	configDigest := model.GitConfigurationHash(admitted.Config)
	expectedVersion := credentialssvc.RuntimeCredentialVersion(admitted.Credential.Slug, admitted.Credential.UpdatedAt)
	binding := &DelegatedGitBranchBinding{
		Operation: input.Operation, Authorization: expectedAuthorization, Source: source,
		Config: admitted.Config, Revision: admitted.ConnectionTestRevision,
	}
	tested := admitted
	check := func(ctx context.Context, version string, acceptRenewal bool) error {
		return s.txm.RunRead(postgres.WithoutTransaction(ctx), func(ctx context.Context, tx postgres.DBTX) error {
			authorize := authorization.DelegatedProviderBinding
			if input.Operation == SelectProviderRepositoryOperation {
				authorize = repositorySelectionBinding
			}
			currentBinding, err := authorize(ctx, tx, input)
			if err != nil {
				return err
			}
			current, err := s.repo.FindBySlug(ctx, tx, org, source)
			if err != nil {
				return err
			}
			expectedRevision := binding.Revision
			if acceptRenewal {
				expectedRevision++
			}
			if !sameGitBranchSource(admitted, current, version, configDigest) ||
				(binding.Authorization.TargetID != "" && binding.Authorization != currentBinding) ||
				current.ConnectionTestRevision != expectedRevision {
				return authorization.ErrQueuedAuthorityLost
			}
			binding.Authorization = currentBinding
			binding.Revision = current.ConnectionTestRevision
			tested = current
			expectedVersion = version
			return nil
		})
	}
	if err := check(ctx, expectedVersion, false); err != nil {
		return nil, err
	}
	callerCtx := ctx
	verify := func(ctx context.Context) error {
		if err := providercall.Check(callerCtx); err != nil {
			return err
		}
		return check(ctx, expectedVersion, false)
	}
	ctx = providercall.WithCheck(ctx, verify)
	var auth *GitExecutionAuth
	var err error
	switch {
	case gitBranchUsesSavedRemote(admitted.Type, admitted.Config):
		if !probe && admitted.Type == model.DataSourceTypeGitlab &&
			admitted.Credential.Kind == credentialssvc.CredentialKindOAuth2Grant.String() {
			return nil, ErrGitLabBranchRepositoryBinding
		}
		if probe || admitted.Credential.Kind != credentialssvc.CredentialKindStaticSecret.String() {
			return nil, connector.ErrConnectorUnavailable
		}
		payload, err := s.resolveBoundStaticGitBranchCredential(ctx, org, admitted, expectedVersion)
		if err != nil {
			return nil, err
		}
		auth = &GitExecutionAuth{DataSourceType: admitted.Type, CredentialsJSON: payload, CredentialReference: expectedVersion}
	case admitted.Type == model.DataSourceTypeGithub:
		ctx = withGitHubFileRead(ctx, admitted.Config, expectedVersion, verify, probe, false)
		auth, err = s.ResolveGitExecutionAuth(ctx, org, source)
	case admitted.Type == model.DataSourceTypeGitlab:
		ctx = withGitLabFileRead(ctx, admitted.Config, expectedVersion, admitted.Credential.Account.ID,
			func(ctx context.Context, renewed string) error {
				return check(ctx, renewed, renewed != expectedVersion)
			}, probe)
		auth, err = s.ResolveGitExecutionAuth(ctx, org, source)
	default:
		return nil, connector.ErrConnectorUnavailable
	}
	if err != nil {
		return nil, err
	}
	defer clear(auth.CredentialsJSON)
	branches, err := s.gitBranchLister.ListGitBranches(ctx, GitBranchRequest{
		OrganizationSlug: org, Auth: *auth, MaxResultBytes: s.gitBranchMaxBytes, MaxResultItems: s.gitBranchMaxItems, Delegated: binding,
	})
	if authorityErr := providercall.Check(ctx); authorityErr != nil {
		return nil, authorityErr
	}
	if probe && !executiondelivery.IsNotExecuted(err) &&
		!xerror.Is(err, authorization.ErrQueuedAuthorityLost) && !xerror.Is(err, authorization.ErrQueuedDelegationDenied) &&
		!xerror.Is(err, connector.ErrConnectorUnavailable) {
		_, err = s.finalizeConnectionTest(ctx, org, tested, err, func(ctx context.Context, tx postgres.DBTX) error {
			return verifyRepositoryProbeBinding(ctx, tx, input, binding.Authorization)
		})
	}
	return branches, err
}

func repositorySelectionBinding(ctx context.Context, tx postgres.DBTX, input authorization.Input) (mcpauth.QueuedAuthorization, error) {
	read := input
	read.Action = model.Read
	if _, err := authorization.DelegatedProviderBinding(ctx, tx, read); err != nil {
		return mcpauth.QueuedAuthorization{}, err
	}
	return authorization.DelegatedProviderBinding(ctx, tx, input)
}

func (s *service) guardRepositorySource(ctx context.Context, org slug.Slug, source *repods.DataSource, input authorization.Input, authority mcpauth.QueuedAuthorization) context.Context {
	callerCtx := ctx
	digest := model.GitConfigurationHash(source.Config)
	return providercall.WithCheck(callerCtx, func(ctx context.Context) error {
		if err := providercall.Check(callerCtx); err != nil {
			return err
		}
		return s.txm.RunRead(postgres.WithoutTransaction(ctx), func(ctx context.Context, tx postgres.DBTX) error {
			if err := verifyRepositoryProbeBinding(ctx, tx, input, authority); err != nil {
				return err
			}
			current, err := s.repo.FindBySlug(ctx, tx, org, source.Slug)
			if err != nil {
				return err
			}
			if current.Type != source.Type || current.ConnectionTestRevision != source.ConnectionTestRevision ||
				current.ReadOnly != source.ReadOnly || model.GitConfigurationHash(current.Config) != digest {
				return authorization.ErrQueuedAuthorityLost
			}
			return nil
		})
	})
}

func verifyRepositoryProbeBinding(ctx context.Context, tx postgres.DBTX, input authorization.Input, admitted mcpauth.QueuedAuthorization) error {
	authorize := authorization.DelegatedProviderBinding
	if input.Operation == SelectProviderRepositoryOperation {
		authorize = repositorySelectionBinding
	}
	current, err := authorize(ctx, tx, input)
	if err != nil {
		return err
	}
	if current != admitted {
		return authorization.ErrQueuedAuthorityLost
	}
	return nil
}

func sameGitBranchSource(admitted, current *repods.DataSource, version, configDigest string) bool {
	return current != nil && current.Slug == admitted.Slug && current.Type == admitted.Type && current.IsActive == admitted.IsActive &&
		model.GitConfigurationHash(current.Config) == configDigest && current.Credential != nil &&
		current.Credential.Kind == admitted.Credential.Kind && current.Credential.Status == "active" &&
		current.Credential.RevokedAt == nil && current.Credential.Slug == admitted.Credential.Slug &&
		current.Credential.Account == admitted.Credential.Account &&
		credentialssvc.RuntimeCredentialVersion(current.Credential.Slug, current.Credential.UpdatedAt) == version
}

func (s *service) resolveBoundStaticGitBranchCredential(ctx context.Context, org slug.Slug, source *repods.DataSource, version string) ([]byte, error) {
	payload, resolvedVersion, err := s.resolveVersionedCredentialPayload(ctx, org, source, version)
	if err != nil {
		return nil, err
	}
	if resolvedVersion != version {
		clear(payload)
		return nil, authorization.ErrQueuedAuthorityLost
	}
	return payload, nil
}

func gitBranchUsesSavedRemote(kind model.DataSourceType, config []byte) bool {
	if kind == model.DataSourceTypeGit {
		return true
	}
	if kind != model.DataSourceTypeGithub && kind != model.DataSourceTypeGitlab {
		return false
	}
	_, managed := managedProviderGitConfig(&repods.DataSource{Type: kind, Config: config})
	return !managed
}

func bindGitBranchRead(ctx context.Context, request GitBranchRequest) (context.Context, GitExecutionAuth, error) {
	auth := request.Auth
	config := []byte(request.Delegated.Config)
	var err error
	switch {
	case gitBranchUsesSavedRemote(auth.DataSourceType, config):
		if auth.GitHubFileRead != nil || auth.GitLabFileRead != nil {
			return ctx, auth, authorization.ErrQueuedAuthorityLost
		}
	case auth.DataSourceType == model.DataSourceTypeGithub:
		if auth.GitHubFileRead == nil || auth.GitLabFileRead != nil {
			return ctx, auth, authorization.ErrQueuedAuthorityLost
		}
		config, err = GitHubFileReadConfig(config, &auth.GitHubFileRead.Token)
	case auth.DataSourceType == model.DataSourceTypeGitlab:
		if auth.GitLabFileRead == nil || auth.GitHubFileRead != nil {
			return ctx, auth, authorization.ErrQueuedAuthorityLost
		}
		config, err = GitLabFileReadConfig(config, auth.GitLabFileRead)
	default:
		return ctx, auth, authorization.ErrQueuedAuthorityLost
	}
	if err != nil {
		return ctx, auth, authorization.ErrQueuedAuthorityLost
	}
	ctx, err = BindGuardedGitRemote(ctx, config, auth.CredentialsJSON)
	if err != nil {
		return ctx, auth, err
	}
	auth.ConfigJSON = config
	return ctx, auth, nil
}

// BindGuardedGitRemote requires a live provider check on the saved SSH or HTTPS destination.
func BindGuardedGitRemote(ctx context.Context, configJSON, credentialsJSON []byte) (context.Context, error) {
	var destination gitconnector.Config
	var credentials gitconnector.Credentials
	if !providercall.HasCheck(ctx) || json.Unmarshal(configJSON, &destination) != nil || json.Unmarshal(credentialsJSON, &credentials) != nil ||
		gitconnector.ValidateRemoteAuth(&destination, credentials) != nil {
		return ctx, authorization.ErrQueuedAuthorityLost
	}
	policy := hostguard.NewDestinationPolicy(destination.AllowPrivateHosts)
	switch credentials.AuthType {
	case gitconnector.AuthTypeHTTPS:
		return repostore.WithGuardedHTTPSRead(ctx, policy), nil
	case gitconnector.AuthTypeSSH:
		return repostore.WithGuardedSSHRead(ctx, policy), nil
	default:
		return ctx, authorization.ErrQueuedAuthorityLost
	}
}

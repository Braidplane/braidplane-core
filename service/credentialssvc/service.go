package credentialssvc

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/service/credentialssvc/provider"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/Braidplane/braidplane-core/pkg/clock"
	bq "github.com/Braidplane/braidplane-core/pkg/connector/bigquery"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	gitlaboauth "github.com/Braidplane/braidplane-core/pkg/gitlab/oauth"
	"github.com/Braidplane/braidplane-core/pkg/googleoauth"
	"github.com/Braidplane/braidplane-core/pkg/httpoauth"
	hubspotoauth "github.com/Braidplane/braidplane-core/pkg/hubspot/oauth"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/proofevidence"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/stripeoauth"
	"github.com/Braidplane/braidplane-core/pkg/validate"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	repocredentials "github.com/Braidplane/braidplane-core/postgres/credentials"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
	repoevents "github.com/Braidplane/braidplane-core/postgres/events"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/eventrecorder"
	"github.com/Braidplane/braidplane-core/service/eventssvc"
	"github.com/Braidplane/braidplane-core/service/internal/schemacache"
)

type Service interface {
	ConnectNotificationConnection(context.Context, CredentialOwner, model.EventActor) (ProviderConnectorInstall, error)
	CreateNotificationConnection(context.Context, CreateNotificationConnectionParams) (NotificationConnection, error)
	ListNotificationConnections(context.Context, slug.Slug) ([]NotificationConnection, error)
	ConnectHTTPOAuth(context.Context, StartOAuthInstallParams) (*ProviderConnectorInstall, error)
	AcquireHTTPOAuthTestCredential(context.Context, HTTPOAuthApp) (RuntimeCredential, error)
	ConfigureHTTPOAuthApp(context.Context, ConfigureHTTPOAuthAppParams) error
	ConnectHTTPOAuthClientCredentials(context.Context, ResolveRuntimeCredentialParams) (CredentialMetadata, error)
	CreateStaticSecret(context.Context, CreateStaticSecretParams) (CredentialMetadata, error)
	CreatePendingOAuthCredential(context.Context, CreatePendingOAuthCredentialParams) (CredentialMetadata, error)
	CreateOrganizationGitLabConnection(context.Context, CreateOrganizationGitLabConnectionParams) (OrganizationGitLabConnection, error)
	AttachOrganizationGitLabConnection(context.Context, AttachOrganizationGitLabConnectionParams) error
	GetOrganizationGitLabConnection(context.Context, slug.Slug) (OrganizationGitLabConnection, error)
	ListOrganizationGitLabRepositories(context.Context, slug.Slug) ([]ProviderRepository, error)
	StartOAuthInstall(context.Context, StartOAuthInstallParams) (ProviderConnectorInstall, error)
	FindOAuthInstall(context.Context, FindOAuthInstallParams) (CredentialInstall, error)
	ConsumeOAuthInstall(context.Context, ConsumeOAuthInstallParams) (CredentialInstall, error)
	CompleteOAuthCallback(context.Context, CompleteOAuthCallbackParams) (CompleteOAuthCallbackResult, error)
	ResolveRuntimeCredential(context.Context, ResolveRuntimeCredentialParams) (RuntimeCredential, error)
	Refresh(context.Context, RefreshGrantParams) (CredentialMetadata, error)
	Revoke(context.Context, RevokeParams) (CredentialMetadata, error)
	Rotate(context.Context, RotateParams) (ProviderConnectorInstall, error)
}

func (s *service) ListProviderRepositories(
	ctx context.Context,
	params ListProviderRepositoriesParams,
) ([]ProviderRepository, error) {
	if params.Provider == "gitlab" && authorization.DelegatedSource(ctx) != "" {
		return s.listGitLabRepositories(ctx, params.Owner)
	}
	provider, accessToken, err := s.repositoryProvider(ctx, params.Owner, params.Provider)
	if err != nil {
		return nil, err
	}
	return provider.ListRepositories(ctx, accessToken)
}

func (s *service) ResolveProviderRepository(
	ctx context.Context,
	params ResolveProviderRepositoryParams,
) (ProviderRepository, error) {
	if strings.TrimSpace(params.RepositoryID) == "" {
		return ProviderRepository{}, ErrInvalidInput.Detail("provider repository ID is required")
	}
	if authorization.DelegatedSource(ctx) != "" {
		return s.resolveDelegatedGitLabRepository(ctx, params)
	}
	provider, accessToken, err := s.repositoryProvider(ctx, params.Owner, params.Provider)
	if err != nil {
		return ProviderRepository{}, err
	}
	return provider.ResolveRepository(ctx, accessToken, params.RepositoryID)
}

func (s *service) ResolveProviderRepositoryWithToken(
	ctx context.Context,
	params ResolveProviderRepositoryWithTokenParams,
) (ProviderRepository, error) {
	if err := validate.Default().Struct(params); err != nil {
		return ProviderRepository{}, ErrInvalidInput.With(err)
	}
	provider, err := s.provider(params.Provider)
	if err != nil {
		return ProviderRepository{}, err
	}
	repositoryProvider, ok := provider.(RepositoryProvider)
	if !ok {
		return ProviderRepository{}, ErrInvalidInput.Detail("provider does not support repository selection")
	}
	return repositoryProvider.ResolveRepository(ctx, params.AccessToken, params.RepositoryID)
}

func (s *service) repositoryProvider(
	ctx context.Context,
	owner CredentialOwner,
	providerKey string,
) (RepositoryProvider, string, error) {
	if err := validateOAuthOwner(owner); err != nil {
		return nil, "", err
	}
	provider, err := s.provider(providerKey)
	if err != nil {
		return nil, "", err
	}
	repositoryProvider, ok := provider.(RepositoryProvider)
	if !ok {
		return nil, "", ErrInvalidInput.Detail("provider does not support repository selection")
	}
	runtimeCredential, err := s.ResolveRuntimeCredential(ctx, ResolveRuntimeCredentialParams{Owner: owner})
	if err != nil {
		return nil, "", err
	}
	accessToken, err := repositoryAccessToken(runtimeCredential)
	return repositoryProvider, accessToken, err
}

func repositoryAccessToken(runtime RuntimeCredential) (string, error) {
	defer clear(runtime.PlaintextJSON)
	if runtime.Kind != CredentialKindOAuth2Grant {
		return "", ErrInvalidInput.Detail("provider repository selection requires an OAuth grant")
	}
	var payload struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.Unmarshal(runtime.PlaintextJSON, &payload); err != nil || strings.TrimSpace(payload.AccessToken) == "" {
		return "", xerror.Unexpected().Detail("provider runtime credential is invalid")
	}
	return payload.AccessToken, nil
}

type PipelineWebhookSecretLifecycleService interface {
	IssuePipelineWebhookSecret(context.Context, PipelineWebhookSecretParams) (IssuedPipelineWebhookSecret, error)
	RevokePipelineWebhookSecrets(context.Context, PipelineWebhookSecretParams) error
}

type FullService interface {
	WorkspaceReviewer
	Service
	ProofResolver
	CheckProofCredential(context.Context, proofevidence.Grant) error
	PipelineWebhookSecretLifecycleService
	ResolvePipelineWebhookSecret(context.Context, ResolvePipelineWebhookSecretParams) ([]byte, error)
}

// CreatePendingOAuthCredential persists a payload-free OAuth credential owner for a new data source.
func (s *service) CreatePendingOAuthCredential(
	ctx context.Context,
	params CreatePendingOAuthCredentialParams,
) (CredentialMetadata, error) {
	if err := validate.Default().Struct(params); err != nil {
		return CredentialMetadata{}, ErrInvalidInput.With(err)
	}
	if err := validateOAuthOwner(params.Owner); err != nil {
		return CredentialMetadata{}, err
	}
	if params.Owner.Kind != CredentialOwnerKindDataSource {
		return CredentialMetadata{}, ErrInvalidInput.Detail("pending source credentials require a data source owner")
	}
	if _, err := s.provider(params.Provider); params.Provider != "http" && err != nil {
		return CredentialMetadata{}, err
	}

	var metadata CredentialMetadata
	err := s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		credentialSlug, err := s.nextSlug("oauth-credential", params.Owner.DataSourceSlug)
		if err != nil {
			return ErrInvalidInput.With(err)
		}
		record, err := s.repo.CreatePendingOAuthCredential(ctx, tx, repocredentials.CredentialRecord{
			Slug:                       credentialSlug,
			OrgSlug:                    params.Owner.OrgSlug,
			OwnerKind:                  repocredentials.OwnerKindDataSource,
			DataSourceSlug:             params.Owner.DataSourceSlug,
			NotificationConnectionSlug: params.Owner.NotificationConnectionSlug,
			Kind:                       CredentialKindOAuth2Grant.String(),
			Status:                     CredentialStatusPending.String(),
		})
		if err != nil {
			return xerror.Wrapf("create pending oauth credential: %w", err)
		}
		metadata = metadataFromRecord(fromRepoCredentialRecord(record))
		metadata.OAuth.Provider = params.Provider
		action := model.EventActionCreate
		if params.Replace {
			action = model.EventActionRotate
		}
		return s.recordCredentialLifecycle(ctx, params.Owner, params.Actor, action, metadata, "pending")
	})
	if err != nil {
		return CredentialMetadata{}, err
	}
	return metadata, nil
}

func (s *service) CreateOrganizationGitLabConnection(ctx context.Context, params CreateOrganizationGitLabConnectionParams) (OrganizationGitLabConnection, error) {
	if err := validate.Default().Struct(params); err != nil {
		return OrganizationGitLabConnection{}, ErrInvalidInput.With(err)
	}
	if _, err := s.provider(params.Provider); err != nil {
		return OrganizationGitLabConnection{}, err
	}
	if params.Provider != "gitlab" {
		return OrganizationGitLabConnection{}, ErrInvalidInput
	}
	owner := CredentialOwner{Kind: CredentialOwnerKindOrganizationGitLab, OrgSlug: params.OrganizationSlug}
	var result OrganizationGitLabConnection
	err := s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		existing, err := s.GetOrganizationGitLabConnection(ctx, owner.OrgSlug)
		if err == nil {
			result = existing
			return nil
		}
		if !xerror.Is(err, ErrCredentialNotFound) {
			return err
		}
		credentialSlug, err := s.nextSlug("oauth-credential", owner.OrgSlug)
		if err != nil {
			return ErrInvalidInput.With(err)
		}
		record, err := s.repo.CreateOrganizationGitLabConnection(ctx, tx, repocredentials.CredentialRecord{Slug: credentialSlug, OrgSlug: owner.OrgSlug, OwnerKind: owner.Kind.String(), Kind: CredentialKindOAuth2Grant.String(), Status: CredentialStatusPending.String()})
		if err != nil {
			return xerror.Wrapf("create organization gitlab connection: %w", err)
		}
		metadata := metadataFromRecord(fromRepoCredentialRecord(record))
		metadata.OAuth.Provider = params.Provider
		result = OrganizationGitLabConnection{OrganizationSlug: owner.OrgSlug, Credential: metadata}
		return s.recordCredentialLifecycle(ctx, owner, params.Actor, model.EventActionCreate, metadata, "pending")
	})
	return result, err
}

func (s *service) AttachOrganizationGitLabConnection(ctx context.Context, params AttachOrganizationGitLabConnectionParams) error {
	if err := validate.Default().Struct(params); err != nil {
		return ErrInvalidInput.With(err)
	}
	return s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		// Serialize attachment with organization rotation before locking the source.
		owner := repocredentials.ResolveRuntimeCredentialParams{OwnerKind: repocredentials.OwnerKindOrganizationGitLab, OrgSlug: params.OrganizationSlug}
		current, err := s.repo.LockOAuthGrantIntent(ctx, tx, owner)
		if err != nil {
			return err
		}
		if current.CredentialSlug != params.ExpectedCredentialSlug || current.Status != CredentialStatusActive.String() {
			return ErrOAuthIntentConflict
		}
		if params.ExpectedCredentialVersion != "" {
			grant, err := s.repo.FindOAuthGrant(ctx, tx, owner)
			if err != nil {
				return err
			}
			if RuntimeCredentialVersion(grant.Slug, grant.UpdatedAt) != params.ExpectedCredentialVersion {
				return ErrRuntimeCredentialChanged
			}
		}
		return s.repo.AttachOrganizationGitLabConnection(ctx, tx, params.OrganizationSlug, params.DataSourceSlug, params.ExpectedCredentialSlug, params.ExpectedRepositoryID)
	})
}

func (s *service) GetOrganizationGitLabConnection(ctx context.Context, orgSlug slug.Slug) (OrganizationGitLabConnection, error) {
	if orgSlug == "" {
		return OrganizationGitLabConnection{}, ErrInvalidInput.Detail("organization slug is required")
	}
	record, err := postgres.InRead(ctx, s.txm, func(ctx context.Context, db postgres.DBTX) (repocredentials.CredentialRecord, error) {
		return s.repo.FindOrganizationGitLabConnection(ctx, db, orgSlug)
	})
	if err != nil {
		return OrganizationGitLabConnection{}, err
	}
	metadata := metadataFromRecord(fromRepoCredentialRecord(record))
	metadata.OAuth.Provider = "gitlab"
	if metadata.Status != CredentialStatusPending {
		grant, err := postgres.InRead(ctx, s.txm, func(ctx context.Context, db postgres.DBTX) (repocredentials.CredentialGrant, error) {
			return s.repo.FindOAuthGrant(ctx, db, repocredentials.ResolveRuntimeCredentialParams{OwnerKind: repocredentials.OwnerKindOrganizationGitLab, OrgSlug: orgSlug})
		})
		if err != nil {
			return OrganizationGitLabConnection{}, err
		}
		metadata = metadataFromGrant(fromRepoCredentialGrant(grant))
	}
	return OrganizationGitLabConnection{OrganizationSlug: orgSlug, Credential: metadata}, nil
}

type service struct {
	notice                      WorkspaceNotice
	txm                         postgres.TransactionManager
	repo                        repocredentials.Repository
	audit                       eventrecorder.Recorder
	enc                         crypto.CredentialCipher
	providers                   ProviderRegistry
	clock                       clock.Clock
	allowPrivateDataSourceHosts bool
}

// New creates the shared credential lifecycle service.
func New(
	txm postgres.TransactionManager,
	repo repocredentials.Repository,
	enc crypto.CredentialCipher,
	providers ProviderRegistry,
	clock clock.Clock,
	allowPrivateDataSourceHosts bool,
	options ...ServiceOption,
) (FullService, error) {
	if txm == nil {
		return nil, xerror.Unexpected().Detail("transaction manager is required")
	}
	if repo == nil {
		return nil, xerror.Unexpected().Detail("credential repository is required")
	}
	if enc == nil {
		return nil, xerror.Unexpected().Detail("credential encryptor is required")
	}
	if clock == nil {
		return nil, xerror.Unexpected().Detail("clock is required")
	}
	svc := &service{
		notice:                      WorkspaceNotice{Version: "core-1"},
		txm:                         txm,
		repo:                        repo,
		audit:                       eventrecorder.New(eventssvc.New(txm, repoevents.New(), clock)),
		enc:                         enc,
		providers:                   providers,
		clock:                       clock,
		allowPrivateDataSourceHosts: allowPrivateDataSourceHosts,
	}
	for _, option := range options {
		option(svc)
	}
	return svc, nil
}

// CreateStaticSecret encrypts a non-OAuth credential payload and returns only safe metadata.
func (s *service) CreateStaticSecret(
	ctx context.Context,
	params CreateStaticSecretParams,
) (CredentialMetadata, error) {
	var metadata CredentialMetadata
	err := s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		var err error
		metadata, err = s.createStaticSecret(ctx, tx, params)
		return err
	})
	if err != nil {
		return CredentialMetadata{}, err
	}
	return metadata, nil
}

func (s *service) IssuePipelineWebhookSecret(
	ctx context.Context,
	params PipelineWebhookSecretParams,
) (IssuedPipelineWebhookSecret, error) {
	if err := validate.Default().Struct(params); err != nil {
		return IssuedPipelineWebhookSecret{}, ErrInvalidInput.With(err)
	}
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return IssuedPipelineWebhookSecret{}, xerror.Wrapf("generate pipeline webhook secret: %w", err)
	}
	value := base64.RawURLEncoding.EncodeToString(raw)
	credentialSlug, err := s.nextSlug("webhook", params.TriggerSlug)
	if err != nil {
		return IssuedPipelineWebhookSecret{}, ErrInvalidInput.With(err)
	}
	encrypted, err := s.enc.Seal(credentialScope(params.OrgSlug, credentialSlug, "pipeline-webhook-secret"), []byte(value))
	if err != nil {
		return IssuedPipelineWebhookSecret{}, xerror.Wrapf("encrypt pipeline webhook secret: %w", err)
	}
	var version int
	err = s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		_, version, err = s.repo.CreatePipelineWebhookCredential(ctx, tx, repocredentials.PipelineWebhookOwner{
			OrgSlug: params.OrgSlug, ProjectSlug: params.ProjectSlug, EnvironmentSlug: params.EnvironmentSlug, TriggerSlug: params.TriggerSlug,
		}, repocredentials.CredentialRecord{
			Slug: credentialSlug, OrgSlug: params.OrgSlug, Kind: CredentialKindStaticSecret.String(),
			CredentialType: "pipeline_webhook", Status: CredentialStatusActive.String(), EncryptedPayload: encrypted,
		}, s.now())
		return err
	})
	if err != nil {
		return IssuedPipelineWebhookSecret{}, err
	}
	return IssuedPipelineWebhookSecret{KeyVersion: version, Value: value}, nil
}

func (s *service) RevokePipelineWebhookSecrets(ctx context.Context, params PipelineWebhookSecretParams) error {
	if err := validate.Default().Struct(params); err != nil {
		return ErrInvalidInput.With(err)
	}
	return s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		owner := repocredentials.PipelineWebhookOwner{
			OrgSlug: params.OrgSlug, ProjectSlug: params.ProjectSlug, EnvironmentSlug: params.EnvironmentSlug, TriggerSlug: params.TriggerSlug,
		}
		if err := s.repo.LockPipelineWebhookCredentialOwner(ctx, tx, owner); err != nil {
			return err
		}
		return s.repo.RevokePipelineWebhookCredentials(ctx, tx, owner, s.now())
	})
}

// ResolvePipelineWebhookSecret returns one enabled revision for in-memory signature verification.
func (s *service) ResolvePipelineWebhookSecret(
	ctx context.Context,
	params ResolvePipelineWebhookSecretParams,
) ([]byte, error) {
	if err := validate.Default().Struct(params); err != nil {
		return nil, ErrInvalidInput.With(err)
	}
	record, err := postgres.InRead(ctx, s.txm, func(ctx context.Context, db postgres.DBTX) (repocredentials.CredentialRecord, error) {
		return s.repo.ResolvePipelineWebhookCredential(ctx, db, repocredentials.PipelineWebhookOwner{
			OrgSlug: params.OrgSlug, ProjectSlug: params.ProjectSlug, EnvironmentSlug: params.EnvironmentSlug,
			TriggerSlug: params.TriggerSlug,
		}, params.ReceiverID, params.TriggerRevision, params.KeyVersion)
	})
	if err != nil {
		return nil, err
	}
	secret, err := s.enc.Open(credentialScope(params.OrgSlug, record.Slug, "pipeline-webhook-secret"), record.EncryptedPayload)
	if err != nil {
		return nil, xerror.Wrapf("decrypt pipeline webhook secret: %w", err)
	}
	return secret, nil
}

// StartOAuthInstall stores hashed state and returns the raw state only for the provider redirect.
func (s *service) StartOAuthInstall(
	ctx context.Context,
	params StartOAuthInstallParams,
) (ProviderConnectorInstall, error) {
	if err := validate.Default().Struct(params); err != nil {
		return ProviderConnectorInstall{}, ErrInvalidInput.With(err)
	}
	if err := validateOAuthOwner(params.Owner); err != nil {
		return ProviderConnectorInstall{}, err
	}
	var install ProviderConnectorInstall
	err := s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		var err error
		install, err = s.startOAuthInstall(ctx, tx, params)
		return err
	})
	if err != nil {
		return ProviderConnectorInstall{}, err
	}
	return install, nil
}

// A separate statement after the organization lock sees any departure that
// committed while the callback was waiting. Never hold the lock over provider I/O.
func (s *service) findInstall(ctx context.Context, tx postgres.DBTX, provider, stateHash string) (repocredentials.CredentialInstall, error) {
	if memberBoundConsent(provider) {
		if err := s.repo.LockMemberInstallOrganization(ctx, tx, provider, stateHash); err != nil {
			return repocredentials.CredentialInstall{}, err
		}
	}
	return s.repo.FindOAuthInstallByState(ctx, tx, provider, stateHash, s.now())
}

// FindOAuthInstall resolves install metadata for callback authorization without consuming state.
func (s *service) FindOAuthInstall(
	ctx context.Context,
	params FindOAuthInstallParams,
) (CredentialInstall, error) {
	if err := validate.Default().Struct(params); err != nil {
		return CredentialInstall{}, ErrInvalidInput.With(err)
	}

	var install CredentialInstall
	err := s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		repoInstall, err := s.findInstall(ctx, tx, params.Provider, s.callbackHash(params.Provider, params.State))
		install = fromRepoCredentialInstall(repoInstall)
		if err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return install, err
	}
	return install, nil
}

// ConsumeOAuthInstall terminally consumes a callback state without exchanging or storing provider credentials.
func (s *service) ConsumeOAuthInstall(
	ctx context.Context,
	params ConsumeOAuthInstallParams,
) (CredentialInstall, error) {
	if err := validate.Default().Struct(params); err != nil {
		return CredentialInstall{}, ErrInvalidInput.With(err)
	}

	stateHash := s.callbackHash(params.Provider, params.State)
	var install CredentialInstall
	err := s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		pending, err := s.findInstall(ctx, tx, params.Provider, stateHash)
		if err != nil {
			return err
		}
		if !fromRepoCredentialInstall(pending).AllowsCallbackActor(params.Actor) {
			return ErrOAuthStateInvalid
		}
		repoInstall, err := s.repo.ConsumeOAuthInstall(
			ctx,
			tx,
			params.Provider,
			stateHash,
			s.now(),
		)
		install = fromRepoCredentialInstall(repoInstall)
		return err
	})
	if err != nil {
		return install, err
	}
	return install, nil
}

// CompleteOAuthCallback exchanges the provider code outside the transaction and
// rechecks the saved connection before committing any credential changes.
func (s *service) CompleteOAuthCallback(
	ctx context.Context,
	params CompleteOAuthCallbackParams,
) (CompleteOAuthCallbackResult, error) {
	if err := validate.Default().Struct(params); err != nil {
		return CompleteOAuthCallbackResult{}, ErrInvalidInput.With(err)
	}
	var provider ProviderAdapter
	var err error

	now := s.now()
	var prepared CredentialInstall
	var bigQuerySubject string
	err = s.txm.RunInTx(postgres.WithoutTransaction(ctx), func(ctx context.Context, tx postgres.DBTX) error {
		repoInstall, err := s.findInstall(ctx, tx, params.Provider, s.callbackHash(params.Provider, params.State))
		if err != nil {
			return err
		}
		prepared = fromRepoCredentialInstall(repoInstall)
		if !prepared.AllowsCallbackActor(params.Actor) {
			return ErrOAuthStateInvalid
		}
		intentState, err := s.repo.LockOAuthGrantIntent(ctx, tx, toRepoResolveParams(ResolveRuntimeCredentialParams{Owner: prepared.Owner}))
		if err != nil {
			return err
		}
		if err := validateOAuthGrantIntentState(prepared, intentState); err != nil {
			return err
		}
		if prepared.Intent == OAuthInstallIntentEnableBigQueryWrites {
			bigQuerySubject, err = s.claimBigQueryWriteConsent(ctx, tx, params, prepared, now)
			return err
		}
		return nil
	})
	if err != nil {
		return CompleteOAuthCallbackResult{}, err
	}

	verifier := ""
	if params.Provider == "http" {
		provider, verifier, err = s.httpOAuthInstallProvider(prepared)
	} else {
		provider, err = s.provider(params.Provider)
	}
	if err != nil {
		return CompleteOAuthCallbackResult{}, err
	}
	providerCtx := postgres.WithoutTransaction(ctx)
	if memberBoundConsent(params.Provider) {
		// Code exchange and identity lookup are separate provider requests.
		parent := providerCtx
		providerCtx = providercall.WithCheck(parent, func(callCtx context.Context) error {
			if err := providercall.Check(parent); err != nil {
				return err
			}
			current, err := s.FindOAuthInstall(callCtx, FindOAuthInstallParams{Provider: params.Provider, State: params.State})
			// Only this callback claimed the upgrade before exchange. Departure still removes the member-bound install.
			if prepared.Intent == OAuthInstallIntentEnableBigQueryWrites && xerror.Is(err, ErrOAuthStateConsumed) && s.now().Before(prepared.ExpiresAt) {
				err = nil
			}
			if err != nil {
				return err
			}
			if current.Slug != prepared.Slug || !current.AllowsCallbackActor(params.Actor) {
				return ErrOAuthStateInvalid
			}
			return nil
		})
	}
	tokenSet, err := provider.ExchangeCode(
		providerCtx,
		ExchangeCodeParams{Code: params.Code, PKCEVerifier: verifier, Issuer: params.Issuer, RequestedScopes: append([]string(nil), prepared.RequestedScopes...)},
	)
	if err != nil {
		// Preserve typed provider remediation errors so the HTTP callback exposes their safe status instead of a false 503.
		var providerErr *xerror.Error
		if xerror.As(err, &providerErr) {
			return CompleteOAuthCallbackResult{}, err
		}
		return CompleteOAuthCallbackResult{}, ErrProviderUnavailable.With(err)
	}
	if prepared.Intent == OAuthInstallIntentEnableBigQueryWrites {
		if err := providercall.Check(providerCtx); err != nil {
			return CompleteOAuthCallbackResult{}, err
		}
		if err := verifyBigQueryWriteConsent(providerCtx, params, prepared, bigQuerySubject, tokenSet, s.now()); err != nil {
			return CompleteOAuthCallbackResult{}, err
		}
		if err := ctx.Err(); err != nil {
			return CompleteOAuthCallbackResult{}, err
		}
	}
	grant, err := s.grantFromTokenSet(prepared.Owner, params.Provider, tokenSet, now, initialGrantSlug(prepared))
	if err != nil {
		return CompleteOAuthCallbackResult{}, err
	}

	if params.Provider == "google_workspace" {
		if params.ValidateWorkspace == nil {
			return CompleteOAuthCallbackResult{}, ErrInvalidInput.Detail("Workspace callback requires source verification")
		}
		if err := providercall.Check(providerCtx); err != nil {
			return CompleteOAuthCallbackResult{}, err
		}
		if err := params.ValidateWorkspace(providerCtx, prepared, tokenSet); err != nil {
			return CompleteOAuthCallbackResult{}, err
		}
	}

	var result CompleteOAuthCallbackResult
	finalizeCtx, cancel := credentialFinalizeContext(ctx)
	defer cancel()
	finalizeNow := s.now()
	err = s.txm.RunInTx(finalizeCtx, func(ctx context.Context, tx postgres.DBTX) error {
		var err error
		result, err = s.finalizeOAuthCallback(ctx, tx, params, prepared, grant, tokenSet, finalizeNow)
		return err
	})
	if err != nil {
		return CompleteOAuthCallbackResult{}, err
	}
	return result, nil
}

// ResolveRuntimeCredential returns a decrypted in-memory credential payload for connector construction.
func (s *service) ResolveRuntimeCredential(
	ctx context.Context,
	params ResolveRuntimeCredentialParams,
) (RuntimeCredential, error) {
	if err := validate.Default().Struct(params); err != nil {
		return RuntimeCredential{}, ErrInvalidInput.With(err)
	}
	if err := validateCredentialOwner(params.Owner); err != nil {
		return RuntimeCredential{}, err
	}
	runtime, err := s.resolveRuntimeCredential(ctx, params)
	outcome := "released"
	if err != nil {
		outcome = "denied"
	}
	actor := params.Actor
	if actor.Type == model.EventActorTypeUnknown {
		actor = reqctx.AuditActor(ctx)
	}
	auditErr := s.recordCredentialRelease(ctx, params.Owner, actor, "runtime", runtimeAuditOperation(ctx), runtime.Version, outcome)
	if err != nil {
		clear(runtime.PlaintextJSON)
		return RuntimeCredential{}, err
	}
	if auditErr != nil {
		clear(runtime.PlaintextJSON)
		return RuntimeCredential{}, auditErr
	}
	return runtime, nil
}

func (s *service) resolveRuntimeCredential(ctx context.Context, params ResolveRuntimeCredentialParams) (RuntimeCredential, error) {
	if err := providercall.Check(ctx); err != nil {
		return RuntimeCredential{}, err
	}
	if params.RequiredStaticType == nil && (params.Owner.Kind == CredentialOwnerKindDataSource || params.Owner.Kind == CredentialOwnerKindOrganizationGitLab || params.Owner.Kind == CredentialOwnerKindNotificationConnection) {
		for attempt := range 2 {
			grant, err := postgres.InRead(
				postgres.WithoutTransaction(ctx),
				s.txm,
				func(ctx context.Context, db postgres.DBTX) (CredentialGrant, error) {
					repoGrant, err := s.repo.FindOAuthGrant(ctx, db, toRepoResolveParams(params))
					if err != nil {
						return CredentialGrant{}, err
					}
					return fromRepoCredentialGrant(repoGrant), nil
				},
			)
			if err == nil {
				if params.ExpectedVersion != "" && RuntimeCredentialVersion(grant.Slug, grant.UpdatedAt) != params.ExpectedVersion {
					return RuntimeCredential{}, ErrRuntimeCredentialChanged
				}
				runtime, err := s.resolveGrant(postgres.WithoutTransaction(ctx), grant, params)
				if xerror.Is(err, ErrOAuthGrantConflict) {
					if attempt == 1 {
						return runtime, err
					}
					continue
				}
				return runtime, err
			}
			if !xerror.Is(err, ErrCredentialNotFound) {
				return RuntimeCredential{}, err
			}
			break
		}
	}

	if params.ExpectedGitLabInstance != "" {
		return RuntimeCredential{}, ErrGitLabRepositoryGrantUnverified
	}
	if params.Owner.Kind == CredentialOwnerKindNotificationConnection {
		return RuntimeCredential{}, ErrCredentialNotFound
	}
	stored, err := postgres.InRead(
		postgres.WithoutTransaction(ctx),
		s.txm,
		func(ctx context.Context, db postgres.DBTX) (repocredentials.CredentialRecord, error) {
			return s.findStaticSecret(ctx, db, params.Owner)
		},
	)
	if err != nil {
		return RuntimeCredential{}, err
	}
	record := fromRepoCredentialRecord(stored)
	if params.RequiredStaticType != nil && record.CredentialType != *params.RequiredStaticType {
		return RuntimeCredential{}, ErrCredentialNotFound
	}
	version := RuntimeCredentialVersion(record.Slug, record.UpdatedAt)
	if params.ExpectedVersion != "" && version != params.ExpectedVersion {
		return RuntimeCredential{}, ErrRuntimeCredentialChanged
	}
	plaintext, err := s.decryptPayload(credentialScope(record.Owner.OrgSlug, record.Slug, "static-secret"), record.EncryptedPayload)
	return RuntimeCredential{
		Kind:          CredentialKindStaticSecret,
		Version:       version,
		PlaintextJSON: plaintext,
	}, err
}

// Refresh forces an OAuth grant refresh and returns safe updated credential metadata.
func (s *service) Refresh(ctx context.Context, params RefreshGrantParams) (CredentialMetadata, error) {
	if err := validate.Default().Struct(params); err != nil {
		return CredentialMetadata{}, ErrInvalidInput.With(err)
	}
	if err := validateOAuthOwner(params.Owner); err != nil {
		return CredentialMetadata{}, err
	}
	grant, err := postgres.InRead(
		postgres.WithoutTransaction(ctx),
		s.txm,
		func(ctx context.Context, db postgres.DBTX) (CredentialGrant, error) {
			repoGrant, err := s.repo.FindOAuthGrant(
				ctx,
				db,
				toRepoResolveParams(ResolveRuntimeCredentialParams{Owner: params.Owner}),
			)
			if err != nil {
				return CredentialGrant{}, err
			}
			return fromRepoCredentialGrant(repoGrant), nil
		},
	)
	if err != nil {
		return CredentialMetadata{}, err
	}
	if grant.Owner.Kind != params.Owner.Kind {
		return CredentialMetadata{}, ErrInvalidInput.Detail("Manage the shared GitLab connection in organization settings.")
	}
	if memberBoundConsent(grant.Provider) && grant.Status == CredentialStatusRevoked {
		return CredentialMetadata{}, ErrProviderGrantRevoked
	}
	if authorization.DelegatedSource(ctx) != "" {
		return s.refreshDelegatedGrant(ctx, grant, params)
	}
	if grant.Owner.Kind == CredentialOwnerKindOrganizationGitLab && grant.Provider == "gitlab" {
		ctx = gitlaboauth.WithVerifiedRefresh(ctx)
	}
	refreshed, err := s.refreshGrant(postgres.WithoutTransaction(ctx), grant, s.now(), params.Actor)
	if err != nil {
		return CredentialMetadata{}, err
	}
	return metadataFromGrant(refreshed), nil
}

// Revoke invalidates the active credential for a supported owner without exposing secret material.
func (s *service) Revoke(ctx context.Context, params RevokeParams) (CredentialMetadata, error) {
	if err := validate.Default().Struct(params); err != nil {
		return CredentialMetadata{}, ErrInvalidInput.With(err)
	}
	if err := validateCredentialOwner(params.Owner); err != nil {
		return CredentialMetadata{}, err
	}
	switch params.Owner.Kind {
	case CredentialOwnerKindDataSource:
		return s.revokeDataSourceOAuthGrant(ctx, params)
	case CredentialOwnerKindOrganizationGitLab, CredentialOwnerKindNotificationConnection:
		return s.revokeDataSourceOAuthGrant(ctx, params)
	case CredentialOwnerKindEnvironmentSecret:
		return s.revokeStaticEnvironmentSecret(ctx, params)
	default:
		return CredentialMetadata{}, ErrInvalidInput.Detailf("unsupported credential owner kind %q", params.Owner.Kind)
	}
}

// Rotate starts a replacement OAuth install while the current grant remains active.
func (s *service) Rotate(ctx context.Context, params RotateParams) (ProviderConnectorInstall, error) {
	if err := validate.Default().Struct(params); err != nil {
		return ProviderConnectorInstall{}, ErrInvalidInput.With(err)
	}
	if err := validateOAuthOwner(params.Owner); err != nil {
		return ProviderConnectorInstall{}, err
	}
	var install ProviderConnectorInstall
	err := s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		repoFound, err := s.repo.FindOAuthGrant(ctx, tx, toRepoResolveParams(ResolveRuntimeCredentialParams{Owner: params.Owner}))
		if err != nil {
			return err
		}
		grant := fromRepoCredentialGrant(repoFound)
		if grant.Owner.Kind != params.Owner.Kind {
			return ErrInvalidInput.Detail("Manage the shared GitLab connection in organization settings.")
		}
		install, err = s.startOAuthInstall(ctx, tx, StartOAuthInstallParams{
			Owner:              params.Owner,
			Provider:           grant.Provider,
			RequestedScopes:    append([]string{}, grant.Scopes...),
			IncludeWriteScopes: params.IncludeWriteScopes,
			AccessMode:         params.AccessMode,
			Intent:             OAuthInstallIntentRotate,
			Actor:              params.Actor,
		})
		return err
	})
	if err != nil {
		return ProviderConnectorInstall{}, err
	}
	return install, nil
}

// findStaticSecret dispatches active static-secret lookup by validated owner kind.
func (s *service) findStaticSecret(
	ctx context.Context,
	tx postgres.DBTX,
	owner CredentialOwner,
) (repocredentials.CredentialRecord, error) {
	repoParams := toRepoResolveParams(ResolveRuntimeCredentialParams{Owner: owner})
	switch owner.Kind {
	case CredentialOwnerKindDataSource:
		return s.repo.FindStaticSecretByDataSource(ctx, tx, repoParams)
	case CredentialOwnerKindEnvironmentSecret:
		return s.repo.FindStaticSecretByEnvironmentSecret(ctx, tx, repoParams)
	default:
		return repocredentials.CredentialRecord{}, ErrInvalidInput.Detailf("unsupported credential owner kind %q", owner.Kind)
	}
}

func (s *service) markOAuthGrantRevoked(ctx context.Context, tx postgres.DBTX, grant CredentialGrant) (repocredentials.CredentialGrant, error) {
	if grant.Provider == model.DataSourceTypeGoogleWorkspace.String() {
		// Serialize with consent so a late revocation cannot clear a replacement account's inventory.
		owner := grant.Owner
		current, err := s.repo.LockOAuthGrantIntent(ctx, tx, toRepoResolveParams(ResolveRuntimeCredentialParams{Owner: owner}))
		if err != nil {
			return repocredentials.CredentialGrant{}, err
		}
		if current.SourceType != grant.Provider || current.CredentialSlug != grant.Slug {
			return repocredentials.CredentialGrant{}, ErrOAuthGrantConflict
		}
		if err := schemacache.Invalidate(ctx, tx, repods.NewSchemaMetadataRepository(), owner.OrgSlug, owner.DataSourceSlug); err != nil {
			return repocredentials.CredentialGrant{}, err
		}
	}
	return s.repo.MarkOAuthGrantRevoked(ctx, tx, toRepoCredentialGrant(grant))
}

// revokeDataSourceOAuthGrant revokes a data-source OAuth grant locally and at the provider when available.
func (s *service) revokeDataSourceOAuthGrant(ctx context.Context, params RevokeParams) (CredentialMetadata, error) {
	now := s.now()
	grant, err := postgres.InRead(
		postgres.WithoutTransaction(ctx),
		s.txm,
		func(ctx context.Context, db postgres.DBTX) (CredentialGrant, error) {
			repoGrant, err := s.repo.FindOAuthGrant(
				ctx,
				db,
				toRepoResolveParams(ResolveRuntimeCredentialParams{Owner: params.Owner}),
			)
			if err != nil {
				return CredentialGrant{}, err
			}
			return fromRepoCredentialGrant(repoGrant), nil
		},
	)
	if err != nil {
		if params.ExpectedETag != nil && xerror.Is(err, ErrCredentialNotFound) {
			return CredentialMetadata{}, ErrOAuthGrantConflict
		}
		return CredentialMetadata{}, err
	}
	if params.ExpectedETag != nil && (grant.Status != CredentialStatusActive ||
		*params.ExpectedETag != metadataFromGrant(grant).GrantETag(grant.Owner)) {
		return CredentialMetadata{}, ErrOAuthGrantConflict
	}
	if grant.Owner.Kind != params.Owner.Kind {
		return CredentialMetadata{}, ErrInvalidInput.Detail("Manage the shared GitLab connection in organization settings.")
	}
	policy := provider.Revocation(grant.Provider)
	localDisconnect := grant.Owner.Kind == CredentialOwnerKindNotificationConnection
	if localDisconnect && !policy.LocalOnly {
		return CredentialMetadata{}, ErrInvalidInput.Detail("Unsupported notification connection provider.")
	}
	if grant.Status == CredentialStatusActive && params.ExpectedETag == nil && policy.ReviewRequired != nil {
		return CredentialMetadata{}, policy.ReviewRequired
	}
	unconfirmed := policy.Unconfirmed
	if grant.Status == CredentialStatusRevoked {
		metadata := metadataFromGrant(grant)
		if policy.Outcome(grant.FailureCode) == "unconfirmed" {
			metadata.OAuth.FailureCode = unconfirmed.Code()
			metadata.OAuth.FailureMessage = unconfirmed.Message()
			return metadata, unconfirmed
		}
		return metadata, nil
	}
	if grant.Status != CredentialStatusActive {
		return CredentialMetadata{}, ErrCredentialNotFound
	}
	var tokenSet OAuthTokenSet
	if !localDisconnect {
		tokenSet, err = s.decryptTokenSet(grant)
		if err != nil {
			return CredentialMetadata{}, err
		}
	}
	grant.Status = CredentialStatusRevoked
	grant.RevokedAt = &now
	grant.UpdatedAt = now
	if unconfirmed != nil {
		// Revocation clears stored tokens. Persist the unconfirmed outcome before calling the provider.
		grant.FailureCode = unconfirmed.Code()
		grant.FailureMessage = unconfirmed.Message()
	}
	finalizeCtx, cancel := credentialFinalizeContext(ctx)
	defer cancel()
	var stored CredentialGrant
	err = s.txm.RunInTx(finalizeCtx, func(ctx context.Context, tx postgres.DBTX) error {
		repoStored, err := s.markOAuthGrantRevoked(ctx, tx, grant)
		if err != nil {
			return err
		}
		stored = fromRepoCredentialGrant(repoStored)
		return s.recordCredentialLifecycle(ctx, stored.Owner, params.Actor, model.EventActionRevoke, metadataFromGrant(stored), "revoked_locally")
	})
	if err != nil {
		var conflict *pgconn.PgError
		if params.ExpectedETag != nil && xerror.As(err, &conflict) && conflict.Code == "40001" {
			return CredentialMetadata{}, ErrOAuthGrantConflict.With(err)
		}
		return CredentialMetadata{}, err
	}
	metadata := metadataFromGrant(stored)
	if localDisconnect {
		return metadata, nil
	}
	provider, providerErr := s.providerForGrant(grant, tokenSet)
	providerCtx := postgres.WithoutTransaction(ctx)
	if providerErr == nil && (grant.Owner.Kind == CredentialOwnerKindOrganizationGitLab || params.ExpectedETag != nil) {
		callerCtx := providerCtx
		providerCtx = providercall.WithCheck(callerCtx, func(ctx context.Context) error {
			if err := providercall.Check(callerCtx); err != nil {
				return err
			}
			// Replay the caller's authority in a fresh read of the just-revoked revision.
			return s.txm.RunRead(ctx, func(ctx context.Context, db postgres.DBTX) error {
				current, err := s.repo.FindOAuthGrant(ctx, db, toRepoResolveParams(ResolveRuntimeCredentialParams{Owner: params.Owner}))
				if err != nil {
					return err
				}
				if current.Slug != stored.Slug || current.Status != CredentialStatusRevoked.String() ||
					!current.GrantUpdatedAt.Equal(stored.GrantUpdatedAt) {
					return ErrOAuthIntentConflict
				}
				return nil
			})
		})
		providerErr = providercall.Check(providerCtx)
	}
	if providerErr == nil {
		if unconfirmed != nil && strings.TrimSpace(tokenSet.RefreshToken) == "" {
			return metadata, unconfirmed
		}
		providerErr = provider.Revoke(providerCtx, RevokeProviderGrantParams{
			AccessToken:  tokenSet.AccessToken,
			RefreshToken: tokenSet.RefreshToken,
		})
	}
	if unconfirmed == nil {
		return metadata, nil
	}
	if providerErr != nil && !xerror.Is(providerErr, ErrProviderInvalidGrant) {
		return metadata, unconfirmed.With(providerErr)
	}

	stored.FailureCode = policy.ConfirmedCode
	if providerErr != nil {
		stored.FailureCode = policy.InvalidCode
	}
	stored.FailureMessage = ""
	confirmedCtx, cancelConfirmation := credentialFinalizeContext(ctx)
	defer cancelConfirmation()
	confirmed, err := postgres.InTx(confirmedCtx, s.txm, func(ctx context.Context, tx postgres.DBTX) (CredentialGrant, error) {
		result, err := s.markOAuthGrantRevoked(ctx, tx, stored)
		if err != nil {
			return CredentialGrant{}, err
		}
		return fromRepoCredentialGrant(result), nil
	})
	if err != nil {
		return metadata, unconfirmed.With(err)
	}
	return metadataFromGrant(confirmed), nil
}

// revokeStaticEnvironmentSecret tombstones the encrypted payload for an environment-scoped static secret.
func (s *service) revokeStaticEnvironmentSecret(ctx context.Context, params RevokeParams) (CredentialMetadata, error) {
	now := s.now()
	var metadata CredentialMetadata
	err := s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		repoRecord, err := s.repo.MarkStaticEnvironmentSecretRevoked(
			ctx,
			tx,
			toRepoResolveParams(ResolveRuntimeCredentialParams{Owner: params.Owner}),
			now,
		)
		if err != nil {
			return err
		}
		record := fromRepoCredentialRecord(repoRecord)
		metadata = metadataFromRecord(record)
		return s.recordCredentialLifecycle(ctx, record.Owner, params.Actor, model.EventActionRevoke, metadata, "revoked_locally")
	})
	if err != nil {
		return CredentialMetadata{}, err
	}
	return metadata, nil
}

// createStaticSecret encrypts and stores a static credential using the supplied DB handle.
func (s *service) createStaticSecret(
	ctx context.Context,
	tx postgres.DBTX,
	params CreateStaticSecretParams,
) (CredentialMetadata, error) {
	if err := validate.Default().Struct(params); err != nil {
		return CredentialMetadata{}, ErrInvalidInput.With(err)
	}
	if err := validateCredentialOwner(params.Owner); err != nil {
		return CredentialMetadata{}, err
	}

	now := s.now()
	slugBase, err := credentialSlugBase(params.Owner)
	if err != nil {
		return CredentialMetadata{}, err
	}
	credentialSlug, err := s.nextSlug("cred", slugBase)
	if err != nil {
		return CredentialMetadata{}, ErrInvalidInput.With(err)
	}

	encrypted, err := s.encryptPayload(credentialScope(params.Owner.OrgSlug, credentialSlug, "static-secret"), params.PlaintextJSON)
	if err != nil {
		return CredentialMetadata{}, err
	}

	record := CredentialRecord{
		Slug:             credentialSlug,
		Owner:            params.Owner,
		Kind:             CredentialKindStaticSecret,
		CredentialType:   params.CredentialType,
		Status:           CredentialStatusActive,
		EncryptedPayload: encrypted,
		CreatedAt:        now,
		UpdatedAt:        now,
	}

	repoStored, err := s.repo.CreateStaticSecret(ctx, tx, toRepoCredentialRecord(record))
	if err != nil {
		return CredentialMetadata{}, xerror.Wrapf("create static credential: %w", err)
	}
	stored := fromRepoCredentialRecord(repoStored)
	action := model.EventActionCreate
	if params.Replace {
		action = model.EventActionRotate
	}
	if params.Owner.Kind == CredentialOwnerKindEnvironmentSecret {
		rotated, err := s.repo.MarkStaticEnvironmentSecretRotated(
			ctx,
			tx,
			toRepoResolveParams(ResolveRuntimeCredentialParams{Owner: params.Owner}),
			stored.Slug,
			now,
		)
		if err != nil {
			return CredentialMetadata{}, xerror.Wrapf("rotate previous environment secret credential: %w", err)
		}
		if len(rotated) > 0 {
			action = model.EventActionRotate
		}
	}
	metadata := metadataFromRecord(stored)
	if err := s.recordCredentialLifecycle(ctx, params.Owner, params.Actor, action, metadata, "active"); err != nil {
		return CredentialMetadata{}, err
	}
	return metadata, nil
}

// finalizeOAuthCallback revalidates the intent before storing the exchanged grant.
func (s *service) finalizeOAuthCallback(
	ctx context.Context,
	tx postgres.DBTX,
	params CompleteOAuthCallbackParams,
	install CredentialInstall,
	grant CredentialGrant,
	tokenSet OAuthTokenSet,
	now time.Time,
) (CompleteOAuthCallbackResult, error) {
	stateHash := s.callbackHash(params.Provider, params.State)
	if memberBoundConsent(params.Provider) {
		if err := s.repo.LockMemberInstallOrganization(ctx, tx, params.Provider, stateHash); err != nil {
			return CompleteOAuthCallbackResult{}, err
		}
		now = s.now()
	}
	if install.Intent == OAuthInstallIntentEnableBigQueryWrites {
		// This attempt was consumed before exchange, even when verification fails.
		if now.After(install.ExpiresAt) {
			return CompleteOAuthCallbackResult{}, ErrOAuthStateExpired
		}
		if !tokenSet.ExpiresAt.After(now) {
			return CompleteOAuthCallbackResult{}, ErrOAuthIntentConflict
		}
	} else {
		repoInstall, err := s.repo.ConsumeOAuthInstall(ctx, tx, params.Provider, stateHash, now)
		if err != nil {
			return CompleteOAuthCallbackResult{}, err
		}
		if repoInstall.Slug != install.Slug || repoInstall.Intent != install.Intent.String() {
			return CompleteOAuthCallbackResult{}, ErrOAuthStateInvalid
		}
		install = fromRepoCredentialInstall(repoInstall)
	}
	if !install.AllowsCallbackActor(params.Actor) {
		return CompleteOAuthCallbackResult{}, ErrOAuthStateInvalid
	}
	intentState, err := s.repo.LockOAuthGrantIntent(ctx, tx, toRepoResolveParams(ResolveRuntimeCredentialParams{Owner: install.Owner}))
	if err != nil {
		return CompleteOAuthCallbackResult{}, err
	}
	if err := validateOAuthGrantIntentState(install, intentState); err != nil {
		return CompleteOAuthCallbackResult{}, err
	}
	if stripeOAuthMode(params.Provider) != "" && intentState.HasGrant {
		current, err := s.repo.FindOAuthGrant(ctx, tx, toRepoResolveParams(ResolveRuntimeCredentialParams{Owner: install.Owner}))
		if err != nil {
			return CompleteOAuthCallbackResult{}, err
		}
		previous := fromRepoCredentialGrant(current)
		if previous.Provider != params.Provider || previous.Account.ID != grant.Account.ID {
			return CompleteOAuthCallbackResult{}, ErrOAuthIntentConflict.Detail("Stripe reconnect must authorize the same account and mode")
		}
	}
	if params.Provider == "google_workspace" {
		if params.FinalizeWorkspace == nil {
			return CompleteOAuthCallbackResult{}, ErrInvalidInput.Detail("Workspace callback requires source verification")
		}
		if err := params.FinalizeWorkspace(ctx, install, tokenSet); err != nil {
			return CompleteOAuthCallbackResult{}, err
		}
	}
	storageIntent := install.Intent
	if storageIntent == OAuthInstallIntentEnableBigQueryWrites {
		storageIntent = OAuthInstallIntentRotate
	}
	record := toRepoCredentialGrant(grant)
	if memberBoundConsent(params.Provider) {
		record.InstallStateHash = stateHash
	}
	repoStored, err := s.repo.CreateOAuthGrant(ctx, tx, record, storageIntent.String())
	if err != nil {
		return CompleteOAuthCallbackResult{}, xerror.Wrapf("create oauth grant: %w", err)
	}
	if install.Intent == OAuthInstallIntentEnableBigQueryWrites {
		if err := params.FinalizeBigQueryWrites(ctx, install); err != nil {
			return CompleteOAuthCallbackResult{}, err
		}
	}
	stored := fromRepoCredentialGrant(repoStored)
	if err := s.recordOAuthLifecycle(ctx, install, install.Actor, metadataFromGrant(stored), "active"); err != nil {
		return CompleteOAuthCallbackResult{}, err
	}

	return CompleteOAuthCallbackResult{
		InstallSlug: install.Slug,
		Owner:       install.Owner,
		Intent:      install.Intent,
		Actor:       install.Actor,
		Credential:  metadataFromGrant(stored),
	}, nil
}

// validateOAuthGrantIntentState rejects callbacks whose locked credential state no longer matches their intent.
func validateOAuthGrantIntentState(
	install CredentialInstall,
	state repocredentials.OAuthGrantIntentState,
) error {
	if mode := stripeOAuthMode(install.Provider); mode != "" && (state.SourceType != "stripe" || state.SourceMode != mode) {
		return ErrOAuthIntentConflict
	}
	if install.Intent == OAuthInstallIntentEnableBigQueryWrites {
		if install.Owner.Kind != CredentialOwnerKindDataSource || install.Provider != model.DataSourceTypeBigQuery.String() ||
			install.Actor.UserSlugValue() == "" || !canUpgradeBigQueryGrant(state) ||
			install.ExpectedCredentialStatus != CredentialStatusActive || bq.GrantScope(install.RequestedScopes) != bq.FullScope {
			return ErrOAuthIntentConflict
		}
	} else if install.Provider == model.DataSourceTypeBigQuery.String() {
		scope := bq.GrantScope(install.RequestedScopes)
		if state.SourceType != install.Provider || scope == "" || (scope == bq.ReadOnlyScope) != state.ReadOnly {
			return ErrOAuthIntentConflict
		}
	}
	if (install.Provider == "http" || stripeOAuthMode(install.Provider) != "" || install.Provider == model.DataSourceTypeBigQuery.String()) &&
		(install.ExpectedSourceRevision == nil || *install.ExpectedSourceRevision != state.SourceRevision || install.ExpectedCredentialSlug != state.CredentialSlug) {
		return ErrOAuthIntentConflict
	}
	if install.Intent == OAuthInstallIntentEnableBigQueryWrites {
		return nil
	}
	if install.Intent == OAuthInstallIntentRotate {
		// Rotation can either replace an OAuth grant or switch a static credential to OAuth.
		validSourceState := state.Kind == CredentialKindStaticSecret.String() && !state.HasGrant ||
			state.Kind == CredentialKindOAuth2Grant.String() && state.HasGrant
		if state.CredentialSlug == install.ExpectedCredentialSlug &&
			state.Status == install.ExpectedCredentialStatus.String() &&
			validSourceState {
			return nil
		}
		return ErrOAuthIntentConflict
	}
	if install.Intent == OAuthInstallIntentCreate &&
		state.Kind == CredentialKindOAuth2Grant.String() &&
		state.Status == CredentialStatusPending.String() &&
		!state.HasGrant {
		return nil
	}
	return ErrOAuthIntentConflict
}

// HTTP client credentials bypass interactive consent and belong to the organization.
func memberBoundConsent(provider string) bool {
	return googleGrant(provider) || provider == "http"
}

func googleGrant(provider string) bool {
	return provider == model.DataSourceTypeGoogleWorkspace.String() || provider == model.DataSourceTypeBigQuery.String()
}

func (s *service) startOAuthInstall(
	ctx context.Context,
	tx postgres.DBTX,
	params StartOAuthInstallParams,
) (ProviderConnectorInstall, error) {
	if memberBoundConsent(params.Provider) && params.Actor.UserSlugValue() == "" {
		return ProviderConnectorInstall{}, ErrInvalidInput.Detail("Personal consent requires an organization member")
	}
	if params.Intent == OAuthInstallIntentEnableBigQueryWrites && params.Provider != model.DataSourceTypeBigQuery.String() {
		return ProviderConnectorInstall{}, ErrInvalidInput.Detail("Only BigQuery supports Google write consent")
	}
	if (params.RepositorySetupSlug != "" || params.RepositorySetupProjectSlug != "") && (params.RepositorySetupSlug == "" || params.RepositorySetupProjectSlug == "" || params.Provider != "gitlab" || params.Owner.Kind != CredentialOwnerKindOrganizationGitLab || params.Actor.UserSlugValue() == "" || !params.IncludeWriteScopes) {
		return ProviderConnectorInstall{}, ErrInvalidInput.Detail("Repository setup consent requires a GitLab organization connection, user actor and API write access.")
	}
	if params.Owner.Kind != CredentialOwnerKindNotificationConnection && params.Provider == "slack" {
		return ProviderConnectorInstall{}, ErrInvalidInput.Detail("Slack OAuth requires a notification connection")
	}
	if mode := stripeOAuthMode(params.Provider); mode != "" {
		if params.Owner.Kind != CredentialOwnerKindDataSource || params.IncludeWriteScopes {
			return ProviderConnectorInstall{}, ErrInvalidInput.Detail("Stripe OAuth requires a read-only data source")
		}
		source, err := s.repo.LockOAuthGrantIntent(ctx, tx, toRepoResolveParams(ResolveRuntimeCredentialParams{Owner: params.Owner}))
		if err != nil {
			return ProviderConnectorInstall{}, err
		}
		if source.SourceType != "stripe" || source.SourceMode != mode {
			return ProviderConnectorInstall{}, ErrInvalidInput.Detail("Stripe OAuth provider must match the source mode")
		}
	}
	if params.AccessMode != "" && params.Provider != "google_workspace" {
		return ProviderConnectorInstall{}, ErrInvalidInput.Detail("OAuth file access mode is only supported by Google Workspace")
	}
	if err := validateOAuthOwner(params.Owner); err != nil {
		return ProviderConnectorInstall{}, err
	}
	// Match departure and deletion lock order before HTTP locks the source.
	if memberBoundConsent(params.Provider) {
		if err := s.repo.LockMemberConsentStart(ctx, tx, params.Owner.OrgSlug); err != nil {
			return ProviderConnectorInstall{}, err
		}
	}
	if params.Provider == model.DataSourceTypeBigQuery.String() {
		if params.Owner.Kind != CredentialOwnerKindDataSource {
			return ProviderConnectorInstall{}, ErrInvalidInput.Detail("BigQuery OAuth requires a data source")
		}
		// The caller may have read the source before a concurrent access-mode change.
		source, err := s.repo.LockOAuthGrantIntent(ctx, tx, toRepoResolveParams(ResolveRuntimeCredentialParams{Owner: params.Owner}))
		if err != nil {
			return ProviderConnectorInstall{}, err
		}
		if err := validateBigQueryInstallStart(params, source); err != nil {
			return ProviderConnectorInstall{}, err
		}
	}
	var provider ProviderAdapter
	var app *httpOAuthProvider
	var err error
	if params.Provider == "http" {
		if params.HTTPAuthorizationCodeError != nil {
			return ProviderConnectorInstall{}, params.HTTPAuthorizationCodeError
		}
		// Hold the source revision stable while reading the app and persisting its install snapshot.
		if _, err := s.repo.LockOAuthGrantIntent(ctx, tx, toRepoResolveParams(ResolveRuntimeCredentialParams{Owner: params.Owner})); err != nil {
			return ProviderConnectorInstall{}, err
		}
		app, err = s.httpOAuthProvider(ctx, params.Owner)
		provider = app
	} else {
		provider, err = s.provider(params.Provider)
	}
	if err != nil {
		return ProviderConnectorInstall{}, err
	}

	rawState, err := oauthflow.RandomState()
	if err != nil {
		return ProviderConnectorInstall{}, err
	}
	now := s.now()
	slugBase, err := credentialSlugBase(params.Owner)
	if err != nil {
		return ProviderConnectorInstall{}, err
	}
	installSlug, err := s.nextSlug("oauth-install", slugBase)
	if err != nil {
		return ProviderConnectorInstall{}, ErrInvalidInput.With(err)
	}
	expiresAt := now.Add(oauthflow.CallbackWindow(params.MoreTime))
	scopePlan := OAuthScopePlan{Required: append([]string(nil), params.RequestedScopes...)}
	if contextualProvider, ok := provider.(ContextualScopePlanningProvider); ok {
		scopePlan = contextualProvider.OAuthScopePlanForInstall(OAuthScopePlanParams{
			IncludeWriteScopes: params.IncludeWriteScopes,
			AccessMode:         params.AccessMode,
		})
	} else if plannedProvider, ok := provider.(ScopePlanningProvider); ok {
		scopePlan = plannedProvider.OAuthScopePlan()
	}
	requestedScopes := append([]string{}, scopePlan.Required...)
	requestedScopes = append(requestedScopes, scopePlan.Optional...)
	if params.Intent == OAuthInstallIntentEnableBigQueryWrites && bq.GrantScope(requestedScopes) != bq.FullScope {
		return ProviderConnectorInstall{}, ErrOAuthIntentConflict
	}
	install := CredentialInstall{
		RepositorySetupSlug:        params.RepositorySetupSlug,
		RepositorySetupProjectSlug: params.RepositorySetupProjectSlug,
		Slug:                       installSlug,
		Owner:                      params.Owner,
		Provider:                   params.Provider,
		StateHash:                  s.callbackHash(params.Provider, rawState),
		Intent:                     params.Intent,
		Actor:                      normalizeEventActor(params.Actor),
		RequestedScopes:            requestedScopes,
		ExpiresAt:                  expiresAt,
		CreatedAt:                  now,
		UpdatedAt:                  now,
	}
	if params.Provider == "google_workspace" {
		if params.workspaceReview == nil {
			return s.startWorkspaceReview(ctx, tx, install, rawState, params.Picker, params.MoreTime)
		}
		if !slices.Equal(params.workspaceReview.RequestedScopes, requestedScopes) {
			return ProviderConnectorInstall{}, ErrOAuthIntentConflict
		}
	}
	verifier := ""
	if app != nil {
		if app.app.Config.GrantType != "authorization_code" {
			return ProviderConnectorInstall{}, ErrInvalidInput.Detail("HTTP OAuth app does not use authorization_code")
		}
		verifier, err = httpoauth.NewVerifier()
		if err != nil {
			return ProviderConnectorInstall{}, err
		}
		payload, marshalErr := json.Marshal(httpOAuthInstallContext{Verifier: verifier, App: app.app})
		if marshalErr != nil {
			return ProviderConnectorInstall{}, xerror.Unexpected().With(marshalErr)
		}
		install.EncryptedPKCEVerifier, err = s.encryptPayload(credentialScope(install.Owner.OrgSlug, install.Slug, "oauth-install-snapshot"), payload)
		if err != nil {
			return ProviderConnectorInstall{}, err
		}
	}
	authURL, err := provider.AuthorizationURL(ctx, AuthorizationURLParams{
		State:          rawState,
		PKCEVerifier:   verifier,
		Scopes:         append([]string(nil), scopePlan.Required...),
		OptionalScopes: append([]string(nil), scopePlan.Optional...),
	})
	if err != nil {
		return ProviderConnectorInstall{}, ErrProviderUnavailable.With(err)
	}

	repoStored, err := s.repo.CreateOAuthInstall(ctx, tx, toRepoCredentialInstall(install))
	if err != nil {
		return ProviderConnectorInstall{}, xerror.Wrapf("create oauth install: %w", err)
	}
	stored := fromRepoCredentialInstall(repoStored)
	revision := CredentialMetadata{Slug: stored.Slug, UpdatedAt: stored.UpdatedAt}
	if err := s.recordOAuthLifecycle(ctx, stored, stored.Actor, revision, "authorization_pending"); err != nil {
		return ProviderConnectorInstall{}, err
	}
	return ProviderConnectorInstall{
		Slug:             stored.Slug,
		Provider:         stored.Provider,
		AuthorizationURL: authURL,
		State:            rawState,
		ExpiresAt:        stored.ExpiresAt,
		Intent:           stored.Intent,
		RequestedScopes:  append([]string(nil), stored.RequestedScopes...),
	}, nil
}

func validBigQueryGrant(grant CredentialGrant, tokens OAuthTokenSet) bool {
	return strings.TrimSpace(grant.Account.ID) != "" && tokens.Account.ID == grant.Account.ID &&
		bq.GrantScope(grant.Scopes) != "" && googleoauth.SameScopes(grant.Scopes, tokens.Scopes)
}

func (s *service) resolveGrant(
	ctx context.Context,
	grant CredentialGrant,
	params ResolveRuntimeCredentialParams,
) (RuntimeCredential, error) {
	revision := RuntimeCredential{Version: RuntimeCredentialVersion(grant.Slug, grant.UpdatedAt)}
	if grant.Status == CredentialStatusRevoked {
		return revision, ErrProviderGrantRevoked
	}
	if grant.Status != CredentialStatusActive {
		return revision, ErrCredentialNotFound
	}

	tokenSet, err := s.decryptTokenSet(grant)
	if err != nil {
		return revision, err
	}
	if grant.Provider == model.DataSourceTypeBigQuery.String() && !validBigQueryGrant(grant, tokenSet) {
		return revision, ErrGoogleGrantReconnectRequired
	}
	if googleGrant(grant.Provider) &&
		(grant.Account.ID == "" || tokenSet.Account.ID != grant.Account.ID) {
		return revision, ErrOAuthIntentConflict.Detail("Google credential requires a bound account")
	}

	if !matchesGitLabRuntimeInstance(params.ExpectedGitLabInstance, grant, tokenSet) {
		return revision, ErrGitLabRepositoryGrantUnverified
	}
	now := s.now()
	if params.RequireUnexpired && !grant.AccessTokenExpires.IsZero() && !grant.AccessTokenExpires.After(now) {
		return revision, ErrGitLabRepositoryGrantExpired
	}
	refreshBefore := now
	if !params.RequireUnexpired && (grant.Provider == "http" || stripeOAuthMode(grant.Provider) != "") {
		lead := 30 * time.Second
		if grant.Provider == "http" && tokenSet.HTTPApp != nil && tokenSet.HTTPApp.Config.GrantType == "client_credentials" {
			// A fresh machine token can expire within the usual refresh buffer.
			lifetime := grant.AccessTokenExpires.Sub(grant.GrantUpdatedAt)
			lead = min(lead, max(0, lifetime/2))
		}
		refreshBefore = now.Add(lead)
	}
	if grant.AccessTokenExpires.IsZero() || grant.AccessTokenExpires.After(refreshBefore) {
		runtime, err := grantRuntimeCredential(grant, tokenSet)
		if err != nil {
			return revision, err
		}
		runtime.Version = revision.Version
		return runtime, nil
	}

	updated, err := s.refreshGrant(ctx, grant, now, reqctx.AuditActor(ctx))
	if err != nil {
		return revision, err
	}
	revision.Version = RuntimeCredentialVersion(updated.Slug, updated.UpdatedAt)
	refreshed, err := s.decryptTokenSet(updated)
	if err != nil {
		return revision, err
	}
	if !matchesGitLabRuntimeInstance(params.ExpectedGitLabInstance, updated, refreshed) {
		return revision, ErrGitLabRepositoryGrantUnverified
	}
	runtime, err := grantRuntimeCredential(updated, refreshed)
	if err != nil {
		return revision, err
	}
	runtime.Version = revision.Version
	return runtime, nil
}

func matchesGitLabRuntimeInstance(expected string, grant CredentialGrant, tokens OAuthTokenSet) bool {
	return expected == "" || (grant.Provider == "gitlab" && tokens.GitLabBaseURL == expected &&
		grant.Account.ID != "" && tokens.Account.ID == grant.Account.ID)
}

type (
	gitLabRenewalRecorderKey struct{}
	gitLabRenewalRecorder    func(context.Context, postgres.DBTX, time.Time, time.Time) error
)

// WithGitLabRenewalRecorder records verified worker provenance in the transaction
// that saves the rotated token, without releasing any credential material.
func WithGitLabRenewalRecorder(ctx context.Context, record func(context.Context, postgres.DBTX, time.Time, time.Time) error) context.Context {
	return context.WithValue(ctx, gitLabRenewalRecorderKey{}, gitLabRenewalRecorder(record))
}

func (s *service) refreshGrantUnlocked(
	ctx context.Context,
	grant CredentialGrant,
	now time.Time,
	actor model.EventActor,
) (CredentialGrant, error) {
	if grant.Status == CredentialStatusRevoked {
		return CredentialGrant{}, ErrProviderGrantRevoked
	}
	if grant.Status != CredentialStatusActive {
		return CredentialGrant{}, ErrCredentialNotFound
	}
	tokenSet, err := s.decryptTokenSet(grant)
	if err != nil {
		return CredentialGrant{}, err
	}
	if googleGrant(grant.Provider) && (grant.Account.ID == "" || tokenSet.Account.ID != grant.Account.ID) {
		return CredentialGrant{}, ErrGoogleGrantReconnectRequired
	}
	if grant.Provider == model.DataSourceTypeBigQuery.String() && !validBigQueryGrant(grant, tokenSet) {
		return CredentialGrant{}, ErrGoogleGrantReconnectRequired
	}
	provider, err := s.providerForGrant(grant, tokenSet)
	if err != nil {
		return CredentialGrant{}, err
	}
	if grant.Provider == "gitlab" {
		if tokenSet.GitLabBaseURL != "" {
			ctx = gitlaboauth.WithExpectedBaseURL(ctx, tokenSet.GitLabBaseURL)
		}
		if !providercall.HasCheck(ctx) {
			if tokenSet.GitLabBaseURL == "" || grant.Account.ID == "" || tokenSet.Account.ID != grant.Account.ID {
				return CredentialGrant{}, ErrGitLabRepositoryGrantUnverified
			}
			ctx = gitlaboauth.WithExpectedRefreshAccount(ctx, grant.Account.ID)
		}
	}
	if grant.Provider == model.DataSourceTypeHubSpot.String() && tokenSet.HubSpotBaseURL != "" {
		ctx = hubspotoauth.WithExpectedBaseURL(ctx, tokenSet.HubSpotBaseURL)
	}
	if err := providercall.Check(ctx); err != nil {
		return CredentialGrant{}, err
	}
	verifiedGitLab := gitlaboauth.RequiresVerifiedRefresh(ctx)
	verifiedHubSpot := hubspotoauth.RequiresVerifiedRefresh(ctx)
	verifiedGoogle := grant.Provider == model.DataSourceTypeBigQuery.String() || ctx.Value(verifiedGoogleRefreshKey{}) != nil
	verifiedHTTP := ctx.Value(verifiedHTTPRefreshKey{}) != nil
	verifiedStripe := ctx.Value(verifiedStripeRefreshKey{}) != nil
	refreshed, err := provider.Refresh(
		postgres.WithoutTransaction(ctx),
		RefreshParams{RefreshToken: tokenSet.RefreshToken, Scopes: append([]string(nil), grant.Scopes...)},
	)
	if err != nil {
		if verifiedGoogle && xerror.Is(err, googleoauth.ErrScopeMismatch) {
			return CredentialGrant{}, ErrGoogleGrantReconnectRequired
		}
		if verifiedStripe && xerror.Is(err, stripeoauth.ErrGrantMismatch) {
			return CredentialGrant{}, ErrStripeGrantReconnectRequired
		}
		if verifiedGitLab && xerror.Is(err, gitlaboauth.ErrRefreshVerificationIncomplete) {
			if blockErr := s.blockUnverifiedGrant(ctx, grant, now, actor, ErrGitLabGrantReconnectRequired); blockErr != nil {
				return CredentialGrant{}, blockErr
			}
			var denied providercall.DispatchDeniedError
			if xerror.As(err, &denied) {
				return CredentialGrant{}, denied
			}
			return CredentialGrant{}, ErrGitLabGrantReconnectRequired.With(err)
		}
		if verifiedHubSpot && xerror.Is(err, hubspotoauth.ErrRefreshVerificationIncomplete) {
			if blockErr := s.blockUnverifiedGrant(ctx, grant, now, actor, ErrHubSpotGrantReconnectRequired); blockErr != nil {
				return CredentialGrant{}, blockErr
			}
			return CredentialGrant{}, ErrHubSpotGrantReconnectRequired.With(err)
		}
		var denied providercall.DispatchDeniedError
		if xerror.As(err, &denied) {
			return CredentialGrant{}, denied
		}
		if xerror.Is(err, ErrProviderInvalidGrant) {
			revoked := grant
			revoked.Status = CredentialStatusRevoked
			revoked.RevokedAt = &now
			revoked.FailureCode = "invalid_grant"
			revoked.FailureMessage = "Provider grant was revoked"
			revoked.UpdatedAt = now
			finalizeCtx, cancel := credentialRefreshFinalizeContext(ctx)
			defer cancel()
			updateErr := s.txm.RunInTx(finalizeCtx, func(ctx context.Context, tx postgres.DBTX) error {
				stored, updateErr := s.markOAuthGrantRevoked(ctx, tx, revoked)
				if updateErr != nil {
					return updateErr
				}
				return s.recordCredentialLifecycle(ctx, grant.Owner, actor, model.EventActionRevoke, metadataFromGrant(fromRepoCredentialGrant(stored)), "provider_invalid_grant")
			})
			if updateErr != nil {
				return CredentialGrant{}, updateErr
			}
			return CredentialGrant{}, ErrProviderGrantRevoked
		}
		if verifiedHTTP && xerror.Is(err, ErrHTTPGrantReconnectRequired) {
			return CredentialGrant{}, ErrHTTPGrantReconnectRequired
		}
		if verifiedGoogle || verifiedHTTP || verifiedStripe || grant.Provider == model.DataSourceTypeHubSpot.String() {
			return CredentialGrant{}, ErrProviderRefreshUnavailable.With(err)
		}
		return CredentialGrant{}, ErrProviderUnavailable.With(err)
	}
	if verifiedStripe && (refreshed.Account.ID != grant.Account.ID || !refreshed.ExpiresAt.After(s.now()) || !slices.Equal(grant.Scopes, refreshed.Scopes)) {
		return CredentialGrant{}, ErrStripeGrantReconnectRequired
	}
	if stripeOAuthMode(grant.Provider) != "" && (refreshed.Account.ID == "" || refreshed.Account.ID != tokenSet.Account.ID) {
		return CredentialGrant{}, ErrOAuthIntentConflict.Detail("Stripe refresh returned a different account")
	}
	if verifiedHubSpot && (refreshed.HubSpotBaseURL != tokenSet.HubSpotBaseURL || refreshed.Account.ID != grant.Account.ID ||
		!refreshed.ExpiresAt.After(s.now()) || !sameHubSpotGrantScopes(grant.Scopes, refreshed.Scopes)) {
		if err := s.blockUnverifiedGrant(ctx, grant, now, actor, ErrHubSpotGrantReconnectRequired); err != nil {
			return CredentialGrant{}, err
		}
		return CredentialGrant{}, ErrHubSpotGrantReconnectRequired
	}
	if grant.Provider == model.DataSourceTypeHubSpot.String() && providercall.HasCheck(ctx) &&
		(!hubspotoauth.ValidAccountID(refreshed.Account.ID) || refreshed.Account.ID != grant.Account.ID || !refreshed.ExpiresAt.After(now)) {
		return CredentialGrant{}, ErrOAuthIntentConflict.Detail("HubSpot refresh returned a different account or an expired credential")
	}
	if googleGrant(grant.Provider) {
		valid := refreshed.Account.ID == grant.Account.ID && refreshed.ExpiresAt.After(s.now())
		if verifiedGoogle && (!valid || !googleoauth.SameScopes(grant.Scopes, refreshed.Scopes)) {
			return CredentialGrant{}, ErrGoogleGrantReconnectRequired
		}
		if !valid {
			return CredentialGrant{}, ErrOAuthIntentConflict.Detail("Google refresh returned a different account or an expired credential")
		}
	}
	if grant.Provider == "gitlab" {
		if err := gitlaboauth.CheckRefreshAccount(ctx, refreshed.Account.ID); err != nil {
			if !verifiedGitLab {
				return CredentialGrant{}, err
			}
			if blockErr := s.blockUnverifiedGrant(ctx, grant, now, actor, ErrGitLabGrantReconnectRequired); blockErr != nil {
				return CredentialGrant{}, blockErr
			}
			return CredentialGrant{}, ErrGitLabGrantReconnectRequired.With(err)
		}
		// Only a completed browser grant binds the issuer of a stored token.
		refreshed.GitLabBaseURL = tokenSet.GitLabBaseURL
		if providercall.HasCheck(ctx) {
			refreshed.Account = tokenSet.Account
		}
	}
	if verifiedGitLab {
		expected := slices.Compact(slices.Sorted(slices.Values(grant.Scopes)))
		received := slices.Compact(slices.Sorted(slices.Values(refreshed.Scopes)))
		scopesChanged := refreshed.Scopes != nil && (len(received) == 0 || !slices.Equal(expected, received))
		if !refreshed.ExpiresAt.After(s.now()) || scopesChanged {
			if err := s.blockUnverifiedGrant(ctx, grant, now, actor, ErrGitLabGrantReconnectRequired); err != nil {
				return CredentialGrant{}, err
			}
			return CredentialGrant{}, ErrGitLabGrantReconnectRequired
		}
		refreshed.Scopes = grant.Scopes
	}
	if grant.Provider == model.DataSourceTypeHubSpot.String() {
		refreshed.HubSpotBaseURL = tokenSet.HubSpotBaseURL
	}
	if refreshed.RefreshToken == "" {
		refreshed.RefreshToken = tokenSet.RefreshToken
	}

	updated, err := s.grantFromTokenSet(grant.Owner, grant.Provider, refreshed, now, grant.Slug)
	if err != nil {
		return CredentialGrant{}, err
	}
	updated.Slug = grant.Slug
	updated.CreatedAt = grant.CreatedAt
	updated.GrantUpdatedAt = grant.GrantUpdatedAt
	updated.LastRefreshedAt = &now
	finalizeCtx, cancel := credentialRefreshFinalizeContext(ctx)
	defer cancel()
	var repoUpdated repocredentials.CredentialGrant
	var provenanceErr error
	err = s.txm.RunInTx(finalizeCtx, func(ctx context.Context, tx postgres.DBTX) error {
		var updateErr error
		repoUpdated, updateErr = s.repo.UpsertOAuthGrant(ctx, tx, toRepoCredentialGrant(updated))
		if updateErr != nil {
			return updateErr
		}
		if err := s.recordCredentialLifecycle(ctx, grant.Owner, actor, model.EventActionRefresh, metadataFromGrant(fromRepoCredentialGrant(repoUpdated)), "active"); err != nil {
			return err
		}
		if record, ok := ctx.Value(gitLabRenewalRecorderKey{}).(gitLabRenewalRecorder); ok && verifiedGitLab && grant.Provider == "gitlab" {
			// GitLab may already have invalidated the earlier token. A failed
			// cleanup ledger write cannot undo the grant's rotation.
			provenanceErr = postgres.InSavepoint(ctx, tx, func(savepoint postgres.DBTX) error {
				if _, err := savepoint.Exec(ctx, "SELECT set_config('lock_timeout', '500ms', true), set_config('statement_timeout', '1s', true)"); err != nil {
					return err
				}
				return record(ctx, savepoint, grant.UpdatedAt, repoUpdated.UpdatedAt)
			})
		}
		return nil
	})
	if err != nil {
		return CredentialGrant{}, err
	}
	return fromRepoCredentialGrant(repoUpdated), provenanceErr
}

func (s *service) blockUnverifiedGrant(ctx context.Context, grant CredentialGrant, now time.Time, actor model.EventActor, reconnect *xerror.Error) error {
	grant.Status = CredentialStatusRevoked
	grant.RevokedAt = &now
	grant.FailureCode = reconnect.Code()
	grant.FailureMessage = reconnect.Message()
	finalizeCtx, cancel := credentialRefreshFinalizeContext(ctx)
	defer cancel()
	return s.txm.RunInTx(finalizeCtx, func(ctx context.Context, tx postgres.DBTX) error {
		stored, err := s.markOAuthGrantRevoked(ctx, tx, grant)
		if err != nil {
			return err
		}
		return s.recordCredentialLifecycle(ctx, grant.Owner, actor, model.EventActionRevoke, metadataFromGrant(fromRepoCredentialGrant(stored)), "refresh_verification_incomplete")
	})
}

func credentialFinalizeContext(ctx context.Context) (context.Context, context.CancelFunc) {
	base := postgres.WithoutTransaction(context.WithoutCancel(ctx))
	return context.WithTimeout(base, 5*time.Second)
}

func credentialRefreshFinalizeContext(ctx context.Context) (context.Context, context.CancelFunc) {
	// An exchange already sent to the provider may rotate its token after the caller loses access.
	return credentialFinalizeContext(postgres.WithoutTransactionChecks(ctx))
}

func (s *service) grantFromTokenSet(
	owner CredentialOwner,
	provider string,
	tokenSet OAuthTokenSet,
	now time.Time,
	grantSlug slug.Slug,
) (CredentialGrant, error) {
	if err := validateOAuthOwner(owner); err != nil {
		return CredentialGrant{}, err
	}
	if googleGrant(provider) && strings.TrimSpace(tokenSet.Account.ID) == "" {
		return CredentialGrant{}, ErrGoogleGrantReconnectRequired
	}
	if stripeOAuthMode(provider) != "" && (tokenSet.Account.ID == "" || tokenSet.AccessToken == "" || tokenSet.RefreshToken == "" || tokenSet.ExpiresAt.IsZero()) {
		return CredentialGrant{}, ErrInvalidInput.Detail("Stripe returned an incomplete OAuth grant")
	}
	payload, err := marshalOAuthTokenSet(tokenSet)
	if err != nil {
		return CredentialGrant{}, xerror.Unexpected().With(err)
	}
	slugBase, err := credentialSlugBase(owner)
	if err != nil {
		return CredentialGrant{}, err
	}
	if grantSlug == "" {
		grantSlug, err = s.nextSlug("grant", slugBase)
		if err != nil {
			return CredentialGrant{}, ErrInvalidInput.With(err)
		}
	}
	encrypted, err := s.encryptPayload(credentialScope(owner.OrgSlug, grantSlug, "oauth-token-set"), payload)
	if err != nil {
		return CredentialGrant{}, err
	}
	return CredentialGrant{
		Slug:               grantSlug,
		Owner:              owner,
		Kind:               CredentialKindOAuth2Grant,
		Provider:           provider,
		Status:             CredentialStatusActive,
		EncryptedTokenSet:  encrypted,
		AccessTokenExpires: tokenSet.ExpiresAt,
		Scopes:             append([]string(nil), tokenSet.Scopes...),
		Account:            tokenSet.Account,
		CreatedAt:          now,
		UpdatedAt:          now,
	}, nil
}

func marshalOAuthTokenSet(tokenSet OAuthTokenSet) ([]byte, error) {
	payload := map[string]any{
		"access_token":  tokenSet.AccessToken,
		"refresh_token": tokenSet.RefreshToken,
		"expires_at":    tokenSet.ExpiresAt,
		"scopes":        append([]string(nil), tokenSet.Scopes...),
		"account":       tokenSet.Account,
	}
	if tokenSet.SlackWebhookURL != "" {
		payload["slack_webhook_url"] = tokenSet.SlackWebhookURL
	}
	if tokenSet.HTTPApp != nil {
		payload["http_app"] = tokenSet.HTTPApp
	}
	if tokenSet.GitLabBaseURL != "" {
		payload["gitlab_base_url"] = tokenSet.GitLabBaseURL
	}
	if tokenSet.HubSpotBaseURL != "" {
		payload["hubspot_base_url"] = tokenSet.HubSpotBaseURL
	}
	return json.Marshal(payload)
}

func (s *service) provider(provider string) (ProviderAdapter, error) {
	provider = strings.TrimSpace(provider)
	if provider == "" {
		return nil, ErrProviderNotConfigured
	}
	adapter, ok := s.providers[provider]
	if !ok || adapter == nil {
		return nil, ErrProviderNotConfigured
	}
	return adapter, nil
}

func (s *service) encryptPayload(scope crypto.CredentialScope, plaintext []byte) ([]byte, error) {
	encoded := []byte(base64.RawStdEncoding.EncodeToString(plaintext))
	encrypted, err := s.enc.Seal(scope, encoded)
	if err != nil {
		return nil, xerror.Wrapf("encrypt credential payload: %w", err)
	}
	return encrypted, nil
}

func (s *service) decryptPayload(scope crypto.CredentialScope, ciphertext []byte) ([]byte, error) {
	decrypted, err := s.enc.Open(scope, ciphertext)
	if err != nil {
		return nil, xerror.Wrapf("decrypt credential payload: %w", err)
	}
	if decoded, err := base64.RawStdEncoding.DecodeString(string(decrypted)); err == nil {
		return decoded, nil
	}
	raw := string(decrypted)
	if strings.HasPrefix(raw, "encrypted:") {
		return []byte(strings.TrimPrefix(raw, "encrypted:")), nil
	}
	return decrypted, nil
}

func (s *service) decryptTokenSet(grant CredentialGrant) (OAuthTokenSet, error) {
	payload, err := s.decryptPayload(credentialScope(grant.Owner.OrgSlug, grant.Slug, "oauth-token-set"), grant.EncryptedTokenSet)
	if err != nil {
		return OAuthTokenSet{}, err
	}
	var tokenSet OAuthTokenSet
	if err := json.Unmarshal(payload, &tokenSet); err != nil {
		return OAuthTokenSet{}, xerror.Unexpected().With(err)
	}
	return tokenSet, nil
}

// accessTokenRuntime serializes an OAuth access token and granted scopes for runtime connector use.
func accessTokenRuntime(accessToken string, scopes []string) (RuntimeCredential, error) {
	payload, err := json.Marshal(map[string]any{
		"access_token":   accessToken,
		"bearer_token":   accessToken,
		"granted_scopes": append([]string(nil), scopes...),
	})
	if err != nil {
		return RuntimeCredential{}, xerror.Unexpected().With(err)
	}
	return RuntimeCredential{Kind: CredentialKindOAuth2Grant, PlaintextJSON: payload}, nil
}

// RuntimeCredentialVersion identifies the exact credential expected by a runtime caller.
func RuntimeCredentialVersion(credentialSlug slug.Slug, updatedAt time.Time) string {
	return credentialSlug.String() + "/" + updatedAt.UTC().Format(time.RFC3339Nano)
}

// GrantETag binds a browser review to the owner and current credential version.
func (metadata CredentialMetadata) GrantETag(owner CredentialOwner) string {
	identity := fmt.Sprintf("%s/%s/%s/%s/%s", owner.Kind, owner.OrgSlug, owner.DataSourceSlug,
		owner.NotificationConnectionSlug, RuntimeCredentialVersion(metadata.Slug, metadata.UpdatedAt))
	return fmt.Sprintf(`"%x"`, sha256.Sum256([]byte(identity)))
}

func metadataFromRecord(record CredentialRecord) CredentialMetadata {
	return CredentialMetadata{
		Slug:      record.Slug,
		Kind:      record.Kind,
		Status:    record.Status,
		UpdatedAt: record.UpdatedAt,
	}
}

func metadataFromGrant(grant CredentialGrant) CredentialMetadata {
	failureCode := grant.FailureCode
	outcome := ""
	if grant.Status == CredentialStatusRevoked {
		failureCode, outcome = provider.Revocation(grant.Provider).PublicResult(failureCode)
	}
	return CredentialMetadata{
		Slug:      grant.Slug,
		Kind:      CredentialKindOAuth2Grant,
		Status:    grant.Status,
		UpdatedAt: grant.UpdatedAt,
		OAuth: CredentialOAuthMetadata{
			Provider:             grant.Provider,
			Scopes:               append([]string(nil), grant.Scopes...),
			Account:              grant.Account,
			AccessTokenExpiresAt: grant.AccessTokenExpires,
			LastRefreshedAt:      grant.LastRefreshedAt,
			RevokedAt:            grant.RevokedAt,
			RevocationOutcome:    outcome,
			FailureCode:          failureCode,
			FailureMessage:       grant.FailureMessage,
		},
	}
}

func (s *service) now() time.Time {
	return s.clock.Now().UTC()
}

func (s *service) nextSlug(prefix string, ownerSlug slug.Slug) (slug.Slug, error) {
	return slug.WithRandomSuffix(slug.Slug(prefix+"-"+ownerSlug.String()), 6)
}

// validateCredentialOwner enforces exactly one supported owner shape before persistence.
func validateCredentialOwner(owner CredentialOwner) error {
	if owner.OrgSlug == "" {
		return ErrInvalidInput.Detail("credential owner org slug is required")
	}
	if owner.Kind != CredentialOwnerKindNotificationConnection && owner.NotificationConnectionSlug != "" {
		return ErrInvalidInput.Detail("notification connection slug requires notification connection ownership")
	}
	switch owner.Kind {
	case CredentialOwnerKindDataSource:
		if owner.DataSourceSlug == "" {
			return ErrInvalidInput.Detail("data source credential owner requires data_source_slug")
		}
		if owner.EnvironmentSlug != "" || owner.EnvironmentSecretKey != "" {
			return ErrInvalidInput.Detail("data source credential owner cannot include environment secret fields")
		}
	case CredentialOwnerKindEnvironmentSecret:
		if owner.EnvironmentSlug == "" {
			return ErrInvalidInput.Detail("environment secret credential owner requires environment_slug")
		}
		if strings.TrimSpace(owner.EnvironmentSecretKey) == "" {
			return ErrInvalidInput.Detail("environment secret credential owner requires environment_secret_key")
		}
		if owner.DataSourceSlug != "" {
			return ErrInvalidInput.Detail("environment secret credential owner cannot include data_source_slug")
		}
	case CredentialOwnerKindNotificationConnection:
		if owner.NotificationConnectionSlug == "" || owner.DataSourceSlug != "" || owner.EnvironmentSlug != "" || owner.EnvironmentSecretKey != "" {
			return ErrInvalidInput.Detail("notification connection owner requires only organization and connection slugs")
		}
	case CredentialOwnerKindOrganizationGitLab:
		if owner.DataSourceSlug != "" || owner.EnvironmentSlug != "" || owner.EnvironmentSecretKey != "" {
			return ErrInvalidInput.Detail("organization GitLab credential owner only permits org_slug")
		}
	default:
		return ErrInvalidInput.Detailf("unsupported credential owner kind %q", owner.Kind)
	}
	return nil
}

func validateOAuthOwner(owner CredentialOwner) error {
	if err := validateCredentialOwner(owner); err != nil {
		return err
	}
	if owner.Kind != CredentialOwnerKindDataSource && owner.Kind != CredentialOwnerKindOrganizationGitLab && owner.Kind != CredentialOwnerKindNotificationConnection {
		return ErrInvalidInput.Detail("oauth credential lifecycle requires a data source, organization GitLab, or notification connection owner")
	}
	return nil
}

// credentialSlugBase derives a URL-safe base for generated credential slugs.
func credentialSlugBase(owner CredentialOwner) (slug.Slug, error) {
	if err := validateCredentialOwner(owner); err != nil {
		return "", err
	}
	switch owner.Kind {
	case CredentialOwnerKindDataSource:
		return owner.DataSourceSlug, nil
	case CredentialOwnerKindEnvironmentSecret:
		keySlug, err := slug.FromName(owner.EnvironmentSecretKey)
		if err != nil {
			return "", ErrInvalidInput.With(err)
		}
		return slug.New(owner.EnvironmentSlug.String() + "-" + keySlug.String())
	case CredentialOwnerKindNotificationConnection:
		return owner.NotificationConnectionSlug, nil
	case CredentialOwnerKindOrganizationGitLab:
		return owner.OrgSlug, nil
	default:
		return "", ErrInvalidInput.Detailf("unsupported credential owner kind %q", owner.Kind)
	}
}

func toRepoResolveParams(params ResolveRuntimeCredentialParams) repocredentials.ResolveRuntimeCredentialParams {
	return repocredentials.ResolveRuntimeCredentialParams{
		OwnerKind:                  params.Owner.Kind.String(),
		OrgSlug:                    params.Owner.OrgSlug,
		DataSourceSlug:             params.Owner.DataSourceSlug,
		NotificationConnectionSlug: params.Owner.NotificationConnectionSlug,
		EnvironmentSlug:            params.Owner.EnvironmentSlug,
		EnvironmentSecretKey:       params.Owner.EnvironmentSecretKey,
	}
}

func toRepoCredentialRecord(record CredentialRecord) repocredentials.CredentialRecord {
	return repocredentials.CredentialRecord{
		Slug:                       record.Slug,
		OrgSlug:                    record.Owner.OrgSlug,
		OwnerKind:                  record.Owner.Kind.String(),
		DataSourceSlug:             record.Owner.DataSourceSlug,
		NotificationConnectionSlug: record.Owner.NotificationConnectionSlug,
		EnvironmentSlug:            record.Owner.EnvironmentSlug,
		EnvironmentSecretKey:       record.Owner.EnvironmentSecretKey,
		Kind:                       record.Kind.String(),
		CredentialType:             record.CredentialType.String(),
		Status:                     record.Status.String(),
		EncryptedPayload:           append([]byte(nil), record.EncryptedPayload...),
		CreatedAt:                  record.CreatedAt,
		UpdatedAt:                  record.UpdatedAt,
		RotatedAt:                  record.RotatedAt,
		RevokedAt:                  record.RevokedAt,
		FailureCode:                record.FailureCode,
		FailureMessage:             record.FailureMessage,
	}
}

func fromRepoCredentialRecord(record repocredentials.CredentialRecord) CredentialRecord {
	return CredentialRecord{
		Slug: record.Slug,
		Owner: CredentialOwner{
			Kind:                       mustCredentialOwnerKind(record.OwnerKind),
			OrgSlug:                    record.OrgSlug,
			DataSourceSlug:             record.DataSourceSlug,
			NotificationConnectionSlug: record.NotificationConnectionSlug,
			EnvironmentSlug:            record.EnvironmentSlug,
			EnvironmentSecretKey:       record.EnvironmentSecretKey,
		},
		Kind:             mustCredentialKind(record.Kind),
		CredentialType:   mustStaticCredentialType(record.CredentialType),
		Status:           mustCredentialStatus(record.Status),
		EncryptedPayload: append([]byte(nil), record.EncryptedPayload...),
		CreatedAt:        record.CreatedAt,
		UpdatedAt:        record.UpdatedAt,
		RotatedAt:        record.RotatedAt,
		RevokedAt:        record.RevokedAt,
		FailureCode:      record.FailureCode,
		FailureMessage:   record.FailureMessage,
	}
}

func toRepoCredentialInstall(install CredentialInstall) repocredentials.CredentialInstall {
	return repocredentials.CredentialInstall{
		MemberBound:                memberBoundConsent(install.Provider),
		RepositorySetupSlug:        install.RepositorySetupSlug,
		RepositorySetupProjectSlug: install.RepositorySetupProjectSlug,
		Slug:                       install.Slug,
		OrgSlug:                    install.Owner.OrgSlug,
		OwnerKind:                  install.Owner.Kind.String(),
		DataSourceSlug:             install.Owner.DataSourceSlug,
		NotificationConnectionSlug: install.Owner.NotificationConnectionSlug,
		Provider:                   install.Provider,
		StateHash:                  install.StateHash,
		EncryptedPKCEVerifier:      append([]byte(nil), install.EncryptedPKCEVerifier...),
		Intent:                     install.Intent.String(),
		ExpectedCredentialSlug:     install.ExpectedCredentialSlug,
		ExpectedCredentialStatus:   install.ExpectedCredentialStatus.String(),
		ActorType:                  install.Actor.Type.String(),
		ActorSlug:                  install.Actor.Slug,
		RequestedScopes:            append([]string(nil), install.RequestedScopes...),
		ExpectedSourceRevision:     install.ExpectedSourceRevision,
		ExpiresAt:                  install.ExpiresAt,
		ConsumedAt:                 install.ConsumedAt,
		CreatedAt:                  install.CreatedAt,
		UpdatedAt:                  install.UpdatedAt,
	}
}

func fromRepoCredentialInstall(install repocredentials.CredentialInstall) CredentialInstall {
	return CredentialInstall{
		RepositorySetupSlug:        install.RepositorySetupSlug,
		RepositorySetupProjectSlug: install.RepositorySetupProjectSlug,
		Slug:                       install.Slug,
		Owner: CredentialOwner{
			Kind:                       mustCredentialOwnerKind(install.OwnerKind),
			OrgSlug:                    install.OrgSlug,
			DataSourceSlug:             install.DataSourceSlug,
			NotificationConnectionSlug: install.NotificationConnectionSlug,
		},
		Provider:                 install.Provider,
		StateHash:                install.StateHash,
		EncryptedPKCEVerifier:    append([]byte(nil), install.EncryptedPKCEVerifier...),
		Intent:                   mustOAuthInstallIntent(install.Intent),
		ExpectedCredentialSlug:   install.ExpectedCredentialSlug,
		ExpectedCredentialStatus: mustCredentialStatus(install.ExpectedCredentialStatus),
		Actor:                    repoEventActor(install.ActorType, install.ActorSlug),
		RequestedScopes:          append([]string(nil), install.RequestedScopes...),
		ExpectedSourceRevision:   install.ExpectedSourceRevision,
		ExpiresAt:                install.ExpiresAt,
		ConsumedAt:               install.ConsumedAt,
		CreatedAt:                install.CreatedAt,
		UpdatedAt:                install.UpdatedAt,
	}
}

func toRepoCredentialGrant(grant CredentialGrant) repocredentials.CredentialGrant {
	account, err := json.Marshal(grant.Account)
	if err != nil {
		account = []byte("{}")
	}
	return repocredentials.CredentialGrant{
		Slug:                       grant.Slug,
		OrgSlug:                    grant.Owner.OrgSlug,
		OwnerKind:                  grant.Owner.Kind.String(),
		DataSourceSlug:             grant.Owner.DataSourceSlug,
		NotificationConnectionSlug: grant.Owner.NotificationConnectionSlug,
		Kind:                       grant.Kind.String(),
		Provider:                   grant.Provider,
		Status:                     grant.Status.String(),
		EncryptedTokenSet:          append([]byte(nil), grant.EncryptedTokenSet...),
		AccessTokenExpires:         grant.AccessTokenExpires,
		Scopes:                     append([]string(nil), grant.Scopes...),
		Account:                    account,
		LastRefreshedAt:            grant.LastRefreshedAt,
		RevokedAt:                  grant.RevokedAt,
		RotatedAt:                  grant.RotatedAt,
		FailureCode:                grant.FailureCode,
		FailureMessage:             grant.FailureMessage,
		CreatedAt:                  grant.CreatedAt,
		UpdatedAt:                  grant.UpdatedAt,
		GrantUpdatedAt:             grant.GrantUpdatedAt,
	}
}

func fromRepoCredentialGrant(grant repocredentials.CredentialGrant) CredentialGrant {
	var account ProviderAccount
	if len(grant.Account) > 0 {
		_ = json.Unmarshal(grant.Account, &account)
	}
	return CredentialGrant{
		Slug: grant.Slug,
		Owner: CredentialOwner{
			Kind:                       mustCredentialOwnerKind(grant.OwnerKind),
			OrgSlug:                    grant.OrgSlug,
			DataSourceSlug:             grant.DataSourceSlug,
			NotificationConnectionSlug: grant.NotificationConnectionSlug,
		},
		Kind:               mustCredentialKind(grant.Kind),
		Provider:           grant.Provider,
		Status:             mustCredentialStatus(grant.Status),
		EncryptedTokenSet:  append([]byte(nil), grant.EncryptedTokenSet...),
		AccessTokenExpires: grant.AccessTokenExpires,
		Scopes:             append([]string(nil), grant.Scopes...),
		Account:            account,
		LastRefreshedAt:    grant.LastRefreshedAt,
		RevokedAt:          grant.RevokedAt,
		RotatedAt:          grant.RotatedAt,
		FailureCode:        grant.FailureCode,
		FailureMessage:     grant.FailureMessage,
		CreatedAt:          grant.CreatedAt,
		UpdatedAt:          grant.UpdatedAt,
		GrantUpdatedAt:     grant.GrantUpdatedAt,
	}
}

func mustCredentialKind(value string) CredentialKind {
	parsed, err := CredentialKindString(value)
	if err != nil {
		return CredentialKindStaticSecret
	}
	return parsed
}

func mustCredentialOwnerKind(value string) CredentialOwnerKind {
	parsed, err := CredentialOwnerKindString(value)
	if err != nil {
		return CredentialOwnerKindDataSource
	}
	return parsed
}

func mustCredentialStatus(value string) CredentialStatus {
	parsed, err := CredentialStatusString(value)
	if err != nil {
		return CredentialStatusPending
	}
	return parsed
}

func mustStaticCredentialType(value string) StaticCredentialType {
	parsed, err := StaticCredentialTypeString(value)
	if err != nil {
		return StaticCredentialTypePostgres
	}
	return parsed
}

func mustOAuthInstallIntent(value string) OAuthInstallIntent {
	parsed, err := OAuthInstallIntentString(value)
	if err != nil {
		return OAuthInstallIntentCreate
	}
	return parsed
}

func repoEventActor(actorType string, actorSlug *slug.Slug) model.EventActor {
	parsed, err := model.EventActorTypeString(actorType)
	if err != nil || parsed == model.EventActorTypeUnknown {
		return model.SystemEventActor()
	}
	return model.EventActor{Type: parsed, Slug: actorSlug}
}

func normalizeEventActor(actor model.EventActor) model.EventActor {
	if actor.Type == model.EventActorTypeUnknown {
		return model.SystemEventActor()
	}
	return actor
}

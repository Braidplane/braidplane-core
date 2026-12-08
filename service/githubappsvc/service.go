package githubappsvc

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	githubprovider "github.com/Braidplane/braidplane-core/pkg/gitprovider/github"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	repoevents "github.com/Braidplane/braidplane-core/postgres/events"
	"github.com/Braidplane/braidplane-core/postgres/githubapps"
	"github.com/Braidplane/braidplane-core/service/eventrecorder"
	"github.com/Braidplane/braidplane-core/service/eventssvc"
	workerproducer "github.com/Braidplane/braidplane-core/service/worker/producer"
)

const bindingTransactionTimeout = 30 * time.Second

var ErrInvalidInstall = xerror.New(xerror.KindInvalidInput, "GITHUB_APP_INSTALL_INVALID", "GitHub App installation could not be verified")

var githubAccountLogin = regexp.MustCompile(`^[A-Za-z0-9](?:[A-Za-z0-9-]{0,37}[A-Za-z0-9])?$`)

type Provider interface {
	AuthorizationURL(string) (string, error)
	VerifyInstallation(context.Context, string, int64) (githubapps.VerifiedInstallation, error)
	VerifyAuthorizedInstallation(context.Context, string, string, int64) (githubapps.VerifiedInstallation, error)
	VerifyRepositoryInstallation(context.Context, string, int64, gitprovider.RepositoryBootstrapRequest) (githubapps.VerifiedInstallation, *gitprovider.RepositoryBootstrapResult, error)
	InstallationToken(context.Context, int64, []int64) (InstallationToken, error)
}

// InstallationToken is the provider-issued authority for one bound installation token.
type InstallationToken struct {
	Token                   string
	ExpiresAt               time.Time
	ContentsPermission      string
	PullRequestsPermission  string
	ChecksPermission        string
	AppID                   int64
	InstallationID          int64
	AccountID               int64
	PrincipalID             int64
	PrincipalLogin          string
	RepositoryID            int64
	RepositoryName          string
	RepositoryDefaultBranch string
}

type Connection struct {
	Organization        slug.Slug
	InstallationID      int64
	AccountID           int64
	AccountLogin        string
	AccountType         string
	RepositorySelection string
	Repositories        []githubapps.RepositoryBinding
	SuspendedAt         *time.Time
	DeletedAt           *time.Time
	updatedAt           time.Time
}

type Service struct {
	txm        postgres.TransactionManager
	repo       githubapps.Repository
	provider   Provider
	events     workerproducer.EventProducer
	audit      eventrecorder.Recorder
	installURL string
	now        func() time.Time
}

func New(txm postgres.TransactionManager, repo githubapps.Repository, provider Provider, events workerproducer.EventProducer, installURL string) (*Service, error) {
	parsed, err := url.Parse(installURL)
	if txm == nil || repo == nil || provider == nil || events == nil || err != nil || (installURL != "" && (parsed.Scheme != "https" || parsed.Hostname() != "github.com")) {
		return nil, xerror.Unexpected().Detail("GitHub App connection dependencies are invalid")
	}
	return &Service{txm: txm, repo: repo, provider: provider, events: events, audit: eventrecorder.New(eventssvc.New(txm, repoevents.New(), nil)), installURL: installURL, now: time.Now}, nil
}

func (s *Service) Start(ctx context.Context, org slug.Slug, actor model.EventActor, moreTime bool) (string, error) {
	return s.start(ctx, org, actor, "", "", moreTime)
}

// RepositorySetupAvailable reports whether Core can start GitHub repository authorization.
func (s *Service) RepositorySetupAvailable() bool {
	return s != nil && s.installURL != ""
}

func (s *Service) StartRepositorySetup(ctx context.Context, org slug.Slug, actor model.EventActor, setup slug.Slug, moreTime bool) (string, error) {
	if setup == "" {
		return "", ErrInvalidInstall
	}
	return s.start(ctx, org, actor, setup, "", moreTime)
}

func (s *Service) StartExistingAuthorization(ctx context.Context, org slug.Slug, actor model.EventActor, accountLogin string, moreTime bool) (string, error) {
	accountLogin = strings.TrimSpace(accountLogin)
	if !githubAccountLogin.MatchString(accountLogin) {
		return "", ErrInvalidInstall.Detail("GitHub account login is invalid")
	}
	return s.start(ctx, org, actor, "", strings.ToLower(accountLogin), moreTime)
}

func (s *Service) start(ctx context.Context, org slug.Slug, actor model.EventActor, setup slug.Slug, requestedAccountLogin string, moreTime bool) (string, error) {
	if s.installURL == "" {
		return "", xerror.Unavailable(xerror.Organization).Detail("GitHub App is not configured")
	}
	actorSlug := actor.UserSlugValue()
	if actorSlug == "" {
		return "", ErrInvalidInstall.Detail("GitHub App installation requires a user actor")
	}
	stateBytes := make([]byte, 32)
	if _, err := rand.Read(stateBytes); err != nil {
		return "", xerror.Unexpected().With(err)
	}
	state := base64.RawURLEncoding.EncodeToString(stateBytes)
	authorizationURL := ""
	if requestedAccountLogin != "" {
		var err error
		authorizationURL, err = s.provider.AuthorizationURL(state)
		if err != nil {
			return "", err
		}
	}
	hash := sha256.Sum256([]byte(state))
	err := s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		return s.repo.CreateIntent(ctx, tx, org, actorSlug.String(), hex.EncodeToString(hash[:]), s.now().Add(oauthflow.CallbackWindow(moreTime)), setup, requestedAccountLogin)
	})
	if err != nil {
		return "", err
	}
	if authorizationURL != "" {
		return authorizationURL, nil
	}
	install, _ := url.Parse(s.installURL)
	query := install.Query()
	query.Set("state", state)
	install.RawQuery = query.Encode()
	return install.String(), nil
}

func (s *Service) Complete(ctx context.Context, actor model.EventActor, state, code string, installationID int64) (*Connection, error) {
	intent, err := s.installationIntent(ctx, actor, state, code, installationID)
	if err != nil {
		return nil, err
	}
	if intent.RepositorySetupSlug != "" {
		return nil, ErrInvalidInstall.Detail("Resume repository setup to complete this authorization.")
	}
	if intent.RequestedAccountLogin != "" {
		verified, err := s.provider.VerifyAuthorizedInstallation(ctx, code, intent.RequestedAccountLogin, installationID)
		if err != nil {
			return nil, ErrInvalidInstall.With(err)
		}
		return s.bindInstallation(ctx, actor, state, intent, verified.InstallationID, verified)
	}
	if installationID <= 0 {
		return nil, ErrInvalidInstall
	}
	verified, err := s.provider.VerifyInstallation(ctx, code, installationID)
	if err != nil {
		return nil, ErrInvalidInstall.With(err)
	}
	return s.bindInstallation(ctx, actor, state, intent, installationID, verified)
}

func (s *Service) CompleteRepositorySetup(ctx context.Context, org, setup slug.Slug, actor model.EventActor, state, code string, installationID int64, request gitprovider.RepositoryBootstrapRequest) (*gitprovider.RepositoryBootstrapResult, error) {
	intent, err := s.installationIntent(ctx, actor, state, code, installationID)
	if err != nil {
		return nil, err
	}
	if setup == "" || intent.Organization != org || intent.RepositorySetupSlug != setup || intent.RequestedAccountLogin != "" || request.Marker != setup.String() || installationID <= 0 {
		return nil, ErrInvalidInstall
	}
	current, err := s.Get(ctx, org)
	if err != nil {
		return nil, err
	}
	if current != nil && current.InstallationID != installationID {
		return nil, ErrInvalidInstall.Detail("This organization is connected to another GitHub installation. Use its owner or deliberately reconnect GitHub before creating this repository.")
	}
	verified, result, err := s.provider.VerifyRepositoryInstallation(ctx, code, installationID, request)
	if err != nil {
		return incompleteRepositoryResult(result), err
	}
	if _, err := s.bindInstallation(ctx, actor, state, intent, installationID, verified); err != nil {
		return incompleteRepositoryResult(result), err
	}
	return result, nil
}

func (s *Service) installationIntent(ctx context.Context, actor model.EventActor, state, code string, installationID int64) (githubapps.Intent, error) {
	if actor.UserSlugValue() == "" || state == "" || code == "" || installationID < 0 {
		return githubapps.Intent{}, ErrInvalidInstall
	}
	hash := sha256.Sum256([]byte(state))
	intent, err := postgres.InRead(ctx, s.txm, func(ctx context.Context, db postgres.DBTX) (githubapps.Intent, error) {
		return s.repo.GetIntent(ctx, db, hex.EncodeToString(hash[:]))
	})
	if err != nil {
		if xerror.Is(err, githubapps.ErrNotFound) {
			return githubapps.Intent{}, ErrInvalidInstall
		}
		return githubapps.Intent{}, err
	}
	if err := s.validateIntent(intent, actor); err != nil {
		return githubapps.Intent{}, err
	}
	return intent, nil
}

func (s *Service) bindInstallation(ctx context.Context, actor model.EventActor, state string, intent githubapps.Intent, installationID int64, verified githubapps.VerifiedInstallation) (*Connection, error) {
	hash := sha256.Sum256([]byte(state))
	stateHash := hex.EncodeToString(hash[:])
	if verified.InstallationID != installationID || verified.AccountID <= 0 ||
		strings.TrimSpace(verified.AccountLogin) == "" || strings.TrimSpace(verified.AccountType) == "" ||
		(verified.RepositorySelection != "all" && verified.RepositorySelection != "selected") {
		return nil, ErrInvalidInstall
	}
	// The binding must finish atomically after provider verification even if the client disconnects.
	txCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bindingTransactionTimeout)
	defer cancel()
	err := s.txm.RunInTx(txCtx, func(ctx context.Context, tx postgres.DBTX) error {
		locked, err := s.repo.LockIntent(ctx, tx, stateHash)
		if err != nil {
			if xerror.Is(err, githubapps.ErrNotFound) {
				return ErrInvalidInstall
			}
			return err
		}
		if locked.Organization != intent.Organization || locked.RepositorySetupSlug != intent.RepositorySetupSlug || locked.RequestedAccountLogin != intent.RequestedAccountLogin {
			return ErrInvalidInstall
		}
		if err := s.validateIntent(locked, actor); err != nil {
			return err
		}
		internalInstallationID, err := s.repo.UpsertInstallation(ctx, tx, locked, verified)
		if err != nil {
			if postgres.IsUniqueViolation(err, "github_app_installations_installation_id_key") {
				return ErrInvalidInstall
			}
			return err
		}
		repositoryIDs := make([]int64, 0, len(verified.Repositories))
		for _, repository := range verified.Repositories {
			repositoryIDs = append(repositoryIDs, repository.ID)
			if err := s.repo.UpsertRepository(ctx, tx, locked.OrganizationID, internalInstallationID, repository); err != nil {
				return err
			}
		}
		// User authorization can return only a subset of the installation's repositories.
		if locked.RepositorySetupSlug == "" && locked.RequestedAccountLogin == "" {
			if err := s.repo.RemoveMissingRepositories(ctx, tx, locked.OrganizationID, internalInstallationID, repositoryIDs); err != nil {
				return err
			}
		}
		if err := s.repo.ConsumeIntent(ctx, tx, locked.ID); err != nil {
			return err
		}
		return s.recordConnectionChange(ctx, tx, locked.Organization, actor, "authorized")
	})
	if err != nil {
		return nil, err
	}
	return connection(intent.Organization, verified, nil, nil), nil
}

func (s *Service) OrganizationForState(ctx context.Context, actor model.EventActor, state string) (slug.Slug, error) {
	org, _, err := s.RepositorySetupForState(ctx, actor, state)
	if err != nil {
		return "", err
	}
	return org, err
}

func (s *Service) RepositorySetupForState(ctx context.Context, actor model.EventActor, state string) (slug.Slug, slug.Slug, error) {
	if actor.UserSlugValue() == "" || state == "" {
		return "", "", ErrInvalidInstall
	}
	hash := sha256.Sum256([]byte(state))
	intent, err := postgres.InRead(ctx, s.txm, func(ctx context.Context, tx postgres.DBTX) (githubapps.Intent, error) {
		return s.repo.GetIntent(ctx, tx, hex.EncodeToString(hash[:]))
	})
	if err != nil {
		if xerror.Is(err, githubapps.ErrNotFound) {
			return "", "", ErrInvalidInstall
		}
		return "", "", err
	}
	if err := s.validateIntent(intent, actor); err != nil {
		if intent.RepositorySetupSlug != "" && xerror.Is(err, oauthflow.ErrOAuthStateExpired) {
			return intent.Organization, intent.RepositorySetupSlug, err
		}
		return "", "", err
	}
	return intent.Organization, intent.RepositorySetupSlug, nil
}

func (s *Service) ConsumeRejectedInstall(ctx context.Context, org, setup slug.Slug, actor model.EventActor, state string) error {
	if actor.UserSlugValue() == "" || state == "" {
		return ErrInvalidInstall
	}
	hash := sha256.Sum256([]byte(state))
	txCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bindingTransactionTimeout)
	defer cancel()
	return s.txm.RunInTx(txCtx, func(ctx context.Context, tx postgres.DBTX) error {
		intent, err := s.repo.LockIntent(ctx, tx, hex.EncodeToString(hash[:]))
		if err != nil {
			if xerror.Is(err, githubapps.ErrNotFound) {
				return ErrInvalidInstall
			}
			return err
		}
		if intent.Organization != org || intent.RepositorySetupSlug != setup {
			return ErrInvalidInstall
		}
		if err := s.validateIntent(intent, actor); err != nil {
			return err
		}
		return s.repo.ConsumeIntent(ctx, tx, intent.ID)
	})
}

func (s *Service) Get(ctx context.Context, org slug.Slug) (*Connection, error) {
	return postgres.InRead(ctx, s.txm, func(ctx context.Context, db postgres.DBTX) (*Connection, error) {
		installation, err := s.repo.GetInstallation(ctx, db, org)
		if err != nil || installation == nil {
			return nil, err
		}
		repos, err := s.repo.ListRepositories(ctx, db, org)
		if err != nil {
			return nil, err
		}
		return &Connection{
			Organization:   org,
			InstallationID: installation.InstallationID, AccountID: installation.AccountID,
			AccountLogin: installation.AccountLogin, AccountType: installation.AccountType,
			RepositorySelection: installation.RepositorySelection, Repositories: repos,
			SuspendedAt: installation.SuspendedAt, DeletedAt: installation.DeletedAt, updatedAt: installation.UpdatedAt,
		}, nil
	})
}

func (s *Service) Disconnect(ctx context.Context, org slug.Slug, actor model.EventActor) error {
	return s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		if err := s.repo.Disconnect(ctx, tx, org); err != nil {
			return err
		}
		return s.recordConnectionChange(ctx, tx, org, actor, "disconnected")
	})
}

func (s *Service) Resolve(ctx context.Context, installationID, repositoryID int64) (slug.Slug, error) {
	return postgres.InRead(ctx, s.txm, func(ctx context.Context, db postgres.DBTX) (slug.Slug, error) {
		return s.repo.Resolve(ctx, db, installationID, repositoryID)
	})
}

func (s *Service) ApplyLifecycle(ctx context.Context, event githubprovider.InstallationLifecycleEvent) error {
	return s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		org, err := s.repo.OrganizationForInstallation(ctx, tx, event.InstallationID)
		if xerror.Is(err, githubapps.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		changed := false
		change := event.Action
		if event.Action == "suspend" || event.Action == "unsuspend" || event.Action == "deleted" {
			if err := s.repo.UpdateLifecycle(ctx, tx, event.Action, event.InstallationID); err != nil {
				if xerror.Is(err, githubapps.ErrNotFound) {
					return nil
				}
				return err
			}
			changed = true
		} else {
			change = "repositories_changed"
			for _, repository := range event.Added {
				binding := githubapps.RepositoryBinding{ID: repository.ID, FullName: repository.FullName, OwnerLogin: repository.OwnerLogin, Name: repository.Name}
				if err := s.repo.AddRepository(ctx, tx, event.InstallationID, binding); err != nil {
					if xerror.Is(err, githubapps.ErrNotFound) {
						continue
					}
					return err
				}
				changed = true
			}
			for _, repositoryID := range event.Removed {
				if err := s.repo.RemoveRepository(ctx, tx, event.InstallationID, repositoryID); err != nil {
					if xerror.Is(err, githubapps.ErrNotFound) {
						continue
					}
					return err
				}
				changed = true
			}
		}
		if !changed {
			return nil
		}
		return s.recordConnectionChange(ctx, tx, org, model.SystemEventActor(), change)
	})
}

func (s *Service) Token(ctx context.Context, org slug.Slug, repositoryIDs []int64) (InstallationToken, error) {
	return s.token(ctx, org, repositoryIDs, nil)
}

// ProposalTokenScope identifies the saved installation and repository and checks the initiating grant.
type ProposalTokenScope struct {
	InstallationID int64
	AccountID      int64
	RepositoryID   int64
	RepositoryName string
	Authorize      func(context.Context) error
	Purpose        RepositoryTokenPurpose
}

type RepositoryTokenPurpose string

const (
	RepositoryTokenProposalRead    RepositoryTokenPurpose = "proposal_read"
	RepositoryTokenProofChecks     RepositoryTokenPurpose = "proof_checks"
	repositoryTokenContentsRead    RepositoryTokenPurpose = "contents_read"
	repositoryTokenProjectCleanup  RepositoryTokenPurpose = "project_cleanup"
	repositoryTokenBackendAdoption RepositoryTokenPurpose = "backend_adoption"
)

type (
	proposalTokenAuthorizeKey struct{}
	repositoryTokenPurposeKey struct{}
)

func (s *Service) TokenForProposal(ctx context.Context, org slug.Slug, scope ProposalTokenScope) (InstallationToken, error) {
	if scope.Purpose != "" && scope.Purpose != RepositoryTokenProposalRead && scope.Purpose != RepositoryTokenProofChecks {
		return InstallationToken{}, ErrInvalidInstall
	}
	return s.scopedToken(ctx, org, scope)
}

// TokenForRepositoryRead issues contents-read access for a single saved repository.
func (s *Service) TokenForRepositoryRead(ctx context.Context, org slug.Slug, scope ProposalTokenScope) (InstallationToken, error) {
	scope.Purpose = repositoryTokenContentsRead
	return s.scopedToken(ctx, org, scope)
}

// TokenForBackendAdoption proves the saved installation can publish proposals while issuing only a repository read token.
func (s *Service) TokenForBackendAdoption(ctx context.Context, org slug.Slug, scope ProposalTokenScope) (InstallationToken, error) {
	scope.Purpose = repositoryTokenBackendAdoption
	return s.scopedToken(ctx, org, scope)
}

// TokenForProjectCleanup issues contents-write access for one saved repository.
func (s *Service) TokenForProjectCleanup(ctx context.Context, org slug.Slug, scope ProposalTokenScope) (InstallationToken, error) {
	authorize := scope.Authorize
	if authorize == nil || !providercall.HasCheck(ctx) {
		return InstallationToken{}, ErrInvalidInstall
	}
	scope.Authorize = func(callCtx context.Context) error {
		if err := providercall.Check(ctx); err != nil {
			return err
		}
		if err := authorize(ctx); err != nil {
			return err
		}
		fresh := postgres.WithConsistentSnapshot(postgres.WithoutTransaction(callCtx))
		return s.txm.RunInTx(fresh, func(ctx context.Context, _ postgres.DBTX) error {
			connection, err := s.Get(ctx, org)
			if err != nil {
				return err
			}
			if connection == nil || connection.DeletedAt != nil || connection.SuspendedAt != nil ||
				connection.InstallationID != scope.InstallationID || connection.AccountID != scope.AccountID {
				return ErrInvalidInstall
			}
			for _, repository := range connection.Repositories {
				if repository.ID == scope.RepositoryID && repository.FullName == scope.RepositoryName {
					return nil
				}
			}
			return ErrInvalidInstall
		})
	}
	scope.Purpose = repositoryTokenProjectCleanup
	return s.scopedToken(providercall.WithCheck(ctx, scope.Authorize), org, scope)
}

func (s *Service) scopedToken(ctx context.Context, org slug.Slug, scope ProposalTokenScope) (InstallationToken, error) {
	if scope.Authorize == nil || scope.InstallationID <= 0 || scope.AccountID <= 0 || scope.RepositoryID <= 0 || scope.RepositoryName == "" {
		return InstallationToken{}, ErrInvalidInstall
	}
	return s.token(ctx, org, []int64{scope.RepositoryID}, &scope)
}

func (s *Service) token(ctx context.Context, org slug.Slug, repositoryIDs []int64, proposal *ProposalTokenScope) (InstallationToken, error) {
	connection, err := s.Get(ctx, org)
	if err != nil {
		return InstallationToken{}, err
	}
	if connection == nil {
		return InstallationToken{}, ErrInvalidInstall
	}
	if connection.DeletedAt != nil || connection.SuspendedAt != nil {
		_ = s.recordTokenUse(ctx, connection, repositoryIDs, "denied")
		return InstallationToken{}, ErrInvalidInstall
	}
	if len(repositoryIDs) == 0 {
		_ = s.recordTokenUse(ctx, connection, repositoryIDs, "denied")
		return InstallationToken{}, ErrInvalidInstall.Detail("at least one bound repository is required")
	}
	bound := make(map[int64]string, len(connection.Repositories))
	for _, repository := range connection.Repositories {
		bound[repository.ID] = repository.FullName
	}
	for _, repositoryID := range repositoryIDs {
		if _, ok := bound[repositoryID]; !ok {
			_ = s.recordTokenUse(ctx, connection, repositoryIDs, "denied")
			return InstallationToken{}, ErrInvalidInstall.Detail("repository is not bound to the organization")
		}
	}
	if proposal != nil {
		if connection.InstallationID != proposal.InstallationID || connection.AccountID != proposal.AccountID ||
			bound[proposal.RepositoryID] != proposal.RepositoryName {
			return InstallationToken{}, ErrInvalidInstall
		}
		if err := proposal.Authorize(ctx); err != nil {
			return InstallationToken{}, err
		}
		ctx = context.WithValue(ctx, proposalTokenAuthorizeKey{}, proposal.Authorize)
		if proposal.Purpose != "" {
			ctx = context.WithValue(ctx, repositoryTokenPurposeKey{}, proposal.Purpose)
		}
	}
	if err := providercall.Check(ctx); err != nil {
		return InstallationToken{}, err
	}
	token, err := s.provider.InstallationToken(ctx, connection.InstallationID, repositoryIDs)
	if err != nil {
		return InstallationToken{}, err
	}
	if err := providercall.Check(ctx); err != nil {
		return InstallationToken{}, err
	}
	if proposal != nil {
		if err := proposal.Authorize(ctx); err != nil {
			return InstallationToken{}, err
		}
		if !matchesScopedToken(token, *proposal) {
			return InstallationToken{}, ErrInvalidInstall.Detail("GitHub did not issue a token with the requested repository permissions")
		}
	}
	if err := s.recordTokenUse(ctx, connection, repositoryIDs, "released"); err != nil {
		return InstallationToken{}, err
	}
	token.InstallationID = connection.InstallationID
	token.AccountID = connection.AccountID
	return token, nil
}

func matchesScopedToken(token InstallationToken, scope ProposalTokenScope) bool {
	if scope.Purpose == "" {
		return true
	}
	if token.Token == "" || !token.ExpiresAt.After(time.Now()) {
		return false
	}
	if scope.Purpose == repositoryTokenProjectCleanup {
		return token.ContentsPermission == "write" && token.PullRequestsPermission == "" && token.ChecksPermission == "" &&
			token.AppID > 0 && token.RepositoryID == scope.RepositoryID && token.RepositoryName == scope.RepositoryName
	}
	if scope.Purpose == repositoryTokenContentsRead || scope.Purpose == repositoryTokenBackendAdoption {
		exactRead := token.ContentsPermission == "read" && token.PullRequestsPermission == "" && token.ChecksPermission == "" &&
			token.RepositoryID == scope.RepositoryID && token.RepositoryName == scope.RepositoryName
		if scope.Purpose == repositoryTokenBackendAdoption {
			return exactRead && token.InstallationID == scope.InstallationID && token.AccountID == scope.AccountID &&
				token.AppID > 0 && token.PrincipalID > 0 && token.PrincipalLogin != ""
		}
		return exactRead
	}
	if token.ContentsPermission != "" || token.PullRequestsPermission != "read" {
		return false
	}
	switch scope.Purpose {
	case RepositoryTokenProposalRead:
		return token.ChecksPermission == ""
	case RepositoryTokenProofChecks:
		return token.ChecksPermission == "write" && token.AppID > 0
	default:
		return false
	}
}

func (s *Service) validateIntent(intent githubapps.Intent, actor model.EventActor) error {
	if intent.Consumed || intent.Actor != actor.UserSlugValue().String() {
		return ErrInvalidInstall
	}
	if !s.now().Before(intent.ExpiresAt) {
		return ErrInvalidInstall.With(oauthflow.ErrOAuthStateExpired)
	}
	return nil
}

func connection(org slug.Slug, v githubapps.VerifiedInstallation, suspended, deleted *time.Time) *Connection {
	return &Connection{
		Organization:   org,
		InstallationID: v.InstallationID, AccountID: v.AccountID, AccountLogin: v.AccountLogin,
		AccountType: v.AccountType, RepositorySelection: v.RepositorySelection, Repositories: v.Repositories,
		SuspendedAt: suspended, DeletedAt: deleted,
	}
}

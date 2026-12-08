package gitlabproofwebhooksvc

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	gitconnector "github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	gitlabprovider "github.com/Braidplane/braidplane-core/pkg/gitprovider/gitlab"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/gitlabproofwebhooks"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
)

const routePrefix = "/api/webhooks/gitlab/merge-requests/"

type ResolvedWebhook struct {
	SigningToken string
	Organization slug.Slug
	Authority    gitlabprovider.WebhookAuthority
}

type Service struct {
	txm            postgres.TransactionManager
	repo           gitlabproofwebhooks.Repository
	cipher         crypto.CredentialCipher
	baseURL        *url.URL
	providerConfig gitprovider.Config
}

type secretPayload struct {
	RouteKey     string `json:"route_key"`
	SigningToken string `json:"signing_token"`
	CallbackURL  string `json:"callback_url,omitempty"`
}

func New(txm postgres.TransactionManager, repo gitlabproofwebhooks.Repository, cipher crypto.CredentialCipher, publicURL string, providerConfig gitprovider.Config) (*Service, error) {
	baseURL, err := url.Parse(strings.TrimRight(publicURL, "/"))
	if txm == nil || repo == nil || cipher == nil || err != nil || baseURL.Scheme == "" || baseURL.Host == "" {
		return nil, xerror.Unexpected().With(err).Detail("GitLab Proof webhook dependencies are invalid")
	}
	apiURL := strings.TrimRight(providerConfig.BaseURL, "/")
	if apiURL != "" {
		apiURL += "/api/v4"
	}
	providerConfig.BaseURL = apiURL
	return &Service{txm: txm, repo: repo, cipher: cipher, baseURL: baseURL, providerConfig: providerConfig}, nil
}

func (s *Service) Ensure(ctx context.Context, org, dataSource slug.Slug, configJSON, credentialJSON []byte) error {
	var config gitconnector.Config
	if err := json.Unmarshal(configJSON, &config); err != nil {
		return xerror.InvalidInput(xerror.DataSource).With(err)
	}
	var tokens credentialssvc.OAuthTokenSet
	if err := json.Unmarshal(credentialJSON, &tokens); err != nil {
		return xerror.InvalidCredentials().With(err)
	}
	accessToken := strings.TrimSpace(tokens.AccessToken)
	newClient := gitlabprovider.NewOAuth
	if accessToken == "" {
		var credentials gitconnector.Credentials
		if err := json.Unmarshal(credentialJSON, &credentials); err != nil || credentials.Username != "oauth2" {
			return xerror.InvalidCredentials().Detail("GitLab OAuth access token is required")
		}
		accessToken = strings.TrimSpace(credentials.Token)
		if accessToken == "" {
			return xerror.InvalidCredentials().Detail("GitLab OAuth access token is required")
		}
		newClient = gitlabprovider.New
	}
	repository, err := gitprovider.RepositoryRefFromRemoteURL("gitlab", config.RepoURL)
	if err != nil {
		return err
	}
	client, err := newClient(ctx, s.providerConfig, gitprovider.Credentials{Token: accessToken}, repository)
	if err != nil {
		return err
	}
	return s.ensure(ctx, org, dataSource, client, 0)
}

// EnsureBound provisions a hook only at the saved numeric project on the configured OAuth server.
func (s *Service) EnsureBound(ctx context.Context, org, dataSource slug.Slug, projectID int64, apiBaseURL, accessToken string) error {
	configured := s.providerConfig.BaseURL
	if configured == "" {
		configured = "https://gitlab.com/api/v4"
	}
	if projectID <= 0 || apiBaseURL != configured || !providercall.HasCheck(ctx) {
		return xerror.Forbidden(xerror.DataSource).Detail("GitLab webhook setup requires the saved provider project and caller authority")
	}
	if err := providercall.Check(ctx); err != nil {
		return err
	}
	client, err := gitlabprovider.NewOAuth(ctx, s.providerConfig, gitprovider.Credentials{Token: accessToken}, gitprovider.RepositoryRef{
		Provider: repostore.ProviderGitLab, ProjectPath: strconv.FormatInt(projectID, 10),
	})
	if err != nil {
		return err
	}
	return s.ensure(ctx, org, dataSource, client, projectID)
}

func (s *Service) ensure(ctx context.Context, org, dataSource slug.Slug, client *gitlabprovider.Client, projectID int64) error {
	binding, err := postgres.InRead(ctx, s.txm, func(ctx context.Context, db postgres.DBTX) (gitlabproofwebhooks.Binding, error) {
		return s.repo.GetByDataSource(ctx, db, org, dataSource)
	})
	if err != nil && !xerror.Is(err, gitlabproofwebhooks.ErrNotFound) {
		return err
	}
	if projectID == 0 {
		projectID, err = client.ProjectID(ctx)
		if err != nil {
			return err
		}
	}
	if binding.ProjectID == projectID {
		switch binding.Status {
		case "active":
			return nil
		case "pending", "failed":
			secrets, err := s.decrypt(binding)
			if err != nil {
				return err
			}
			// Older binaries also marked uncertain writes as failed.
			if binding.Status == "failed" && secrets.CallbackURL != "" && binding.HookID == 0 {
				break
			}
			routePath := routePrefix + secrets.RouteKey
			hook, err := client.RecoverProofWebhook(ctx, projectID, binding.HookID, secrets.CallbackURL, routePath)
			if xerror.Is(err, gitlabprovider.ErrProofWebhookMissing) && binding.RetryAvailable {
				// Confirm absence again after the setup lease before allowing another create.
				hook, err = client.RecoverProofWebhook(ctx, projectID, binding.HookID, secrets.CallbackURL, routePath)
				if xerror.Is(err, gitlabprovider.ErrProofWebhookMissing) {
					binding.HookID = 0
					break
				}
			}
			if xerror.Is(err, gitlabprovider.ErrProofWebhookMissing) {
				return gitlabprovider.ErrProofWebhookSetupUnconfirmed
			}
			if err != nil {
				return err
			}
			binding.HookID = hook.HookID
			currentCallback := s.callbackURL(secrets.RouteKey)
			if hook.CallbackURL != currentCallback {
				secrets.CallbackURL = currentCallback
				binding.EncryptedSigningToken, err = s.encrypt(org, dataSource, secrets)
				if err != nil {
					return err
				}
				if err := s.claim(ctx, &binding); err != nil {
					return err
				}
				return s.applySetup(ctx, client, binding, secrets)
			}
			if binding.Status == "failed" {
				if err := s.claim(ctx, &binding); err != nil {
					return err
				}
			}
			return s.activate(ctx, binding)
		}
	}
	// Hook IDs belong to a project; replacing the repository must create a new hook.
	if binding.ProjectID != projectID {
		binding.HookID = 0
	}
	secrets, err := s.newSecrets()
	if err != nil {
		return err
	}
	secrets.CallbackURL = s.callbackURL(secrets.RouteKey)
	encrypted, err := s.encrypt(org, dataSource, secrets)
	if err != nil {
		return err
	}
	hash := sha256.Sum256([]byte(secrets.RouteKey))
	pending := gitlabproofwebhooks.Binding{
		Organization: org, DataSource: dataSource, ProjectID: projectID, HookID: binding.HookID,
		RouteKeyHash: hex.EncodeToString(hash[:]), EncryptedSigningToken: encrypted, UpdatedAt: binding.UpdatedAt,
	}
	if err := s.claim(ctx, &pending); err != nil {
		return err
	}
	return s.applySetup(ctx, client, pending, secrets)
}

func (s *Service) applySetup(ctx context.Context, client *gitlabprovider.Client, pending gitlabproofwebhooks.Binding, secrets secretPayload) error {
	setupCtx, cancel := context.WithTimeout(ctx, time.Minute)
	setupCtx = providercall.WithCheck(setupCtx, func(checkCtx context.Context) error {
		if err := providercall.Check(ctx); err != nil {
			return err
		}
		current, err := postgres.InRead(postgres.WithoutTransaction(checkCtx), s.txm, func(ctx context.Context, db postgres.DBTX) (gitlabproofwebhooks.Binding, error) {
			return s.repo.GetByDataSource(ctx, db, pending.Organization, pending.DataSource)
		})
		if err != nil {
			return err
		}
		if current.Status != "pending" || !current.DispatchAvailable || !current.UpdatedAt.Time.Equal(pending.UpdatedAt.Time) || current.RouteKeyHash != pending.RouteKeyHash {
			return gitlabproofwebhooks.ErrSetupInProgress
		}
		return nil
	})
	hook, err := client.EnsureProofWebhook(setupCtx, pending.ProjectID, secrets.CallbackURL, secrets.SigningToken, pending.HookID)
	cancel()
	if err != nil {
		if xerror.Is(err, gitlabprovider.ErrProofWebhookSetupUnconfirmed) || xerror.Is(err, gitlabproofwebhooks.ErrSetupInProgress) {
			return err
		}
		if failErr := s.fail(ctx, pending); failErr != nil {
			return xerror.Join(err, xerror.Wrapf("retain failed GitLab Proof webhook setup: %w", failErr))
		}
		return err
	}
	pending.HookID = hook.HookID
	return s.activate(ctx, pending)
}

func (s *Service) callbackURL(routeKey string) string {
	callback := *s.baseURL
	callback.Path = strings.TrimRight(callback.Path, "/") + routePrefix + routeKey
	return callback.String()
}

func (s *Service) claim(ctx context.Context, binding *gitlabproofwebhooks.Binding) error {
	updatedAt, err := postgres.InTx(ctx, s.txm, func(ctx context.Context, tx postgres.DBTX) (pgtype.Timestamptz, error) {
		return s.repo.ClaimSetup(ctx, tx, *binding)
	})
	if err == nil {
		binding.UpdatedAt = updatedAt
	}
	return err
}

func (s *Service) activate(ctx context.Context, binding gitlabproofwebhooks.Binding) error {
	if err := providercall.Check(ctx); err != nil {
		return err
	}
	return s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		return s.repo.Activate(ctx, tx, binding)
	})
}

func (s *Service) fail(ctx context.Context, binding gitlabproofwebhooks.Binding) error {
	return s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		return s.repo.FailSetup(ctx, tx, binding)
	})
}

func (s *Service) Resolve(ctx context.Context, routeKey string) (ResolvedWebhook, error) {
	routeKey = strings.TrimSpace(routeKey)
	hash := sha256.Sum256([]byte(routeKey))
	binding, err := postgres.InRead(ctx, s.txm, func(ctx context.Context, db postgres.DBTX) (gitlabproofwebhooks.Binding, error) {
		return s.repo.GetByRoute(ctx, db, hex.EncodeToString(hash[:]))
	})
	if err != nil {
		if xerror.Is(err, gitlabproofwebhooks.ErrNotFound) {
			return ResolvedWebhook{}, gitprovider.ErrChangeAuthentication.With(err)
		}
		return ResolvedWebhook{}, err
	}
	secrets, err := s.decrypt(binding)
	if err != nil {
		return ResolvedWebhook{}, err
	}
	if secrets.RouteKey != routeKey {
		return ResolvedWebhook{}, gitprovider.ErrChangeAuthentication.Detail("GitLab Proof webhook binding is invalid")
	}
	return ResolvedWebhook{SigningToken: secrets.SigningToken, Organization: binding.Organization, Authority: gitlabprovider.WebhookAuthority{
		ProviderConnectionID: binding.DataSource.String(),
		RepositoryID:         strconv.FormatInt(binding.ProjectID, 10),
	}}, nil
}

func (s *Service) decrypt(binding gitlabproofwebhooks.Binding) (secretPayload, error) {
	plaintext, err := s.cipher.Open(bindingScope(binding.Organization, binding.DataSource), binding.EncryptedSigningToken)
	if err != nil {
		return secretPayload{}, xerror.Wrapf("decrypt GitLab Proof webhook binding: %w", err)
	}
	var secrets secretPayload
	if err := json.Unmarshal(plaintext, &secrets); err != nil || secrets.RouteKey == "" || secrets.SigningToken == "" {
		return secretPayload{}, gitprovider.ErrChangeAuthentication.Detail("GitLab Proof webhook binding is invalid")
	}
	hash := sha256.Sum256([]byte(secrets.RouteKey))
	if hex.EncodeToString(hash[:]) != binding.RouteKeyHash {
		return secretPayload{}, gitprovider.ErrChangeAuthentication.Detail("GitLab Proof webhook binding is invalid")
	}
	return secrets, nil
}

func (s *Service) newSecrets() (secretPayload, error) {
	route := make([]byte, 24)
	key := make([]byte, 32)
	if _, err := rand.Read(route); err != nil {
		return secretPayload{}, xerror.Unexpected().With(err)
	}
	if _, err := rand.Read(key); err != nil {
		return secretPayload{}, xerror.Unexpected().With(err)
	}
	return secretPayload{RouteKey: base64.RawURLEncoding.EncodeToString(route), SigningToken: "whsec_" + base64.StdEncoding.EncodeToString(key)}, nil
}

func (s *Service) encrypt(org, source slug.Slug, payload secretPayload) ([]byte, error) {
	encoded, err := json.Marshal(payload)
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	encrypted, err := s.cipher.Seal(bindingScope(org, source), encoded)
	if err != nil {
		return nil, xerror.Wrapf("encrypt GitLab Proof webhook binding: %w", err)
	}
	return encrypted, nil
}

func bindingScope(org, source slug.Slug) crypto.CredentialScope {
	return crypto.CredentialScope{Tenant: org.String(), Resource: source.String(), Purpose: "gitlab-webhook-secret", SchemaVersion: 1}
}

package gitlab

import (
	"context"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	gogitlab "gitlab.com/gitlab-org/api/client-go/v2"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

var ErrProofWebhookSetupUnconfirmed = xerror.New(xerror.KindUnavailable, "GITLAB_PROOF_WEBHOOK_SETUP_UNCONFIRMED", "GitLab webhook setup could not be confirmed")

var ErrProofWebhookMissing = xerror.New(xerror.KindNotFound, "GITLAB_PROOF_WEBHOOK_MISSING", "GitLab did not report the saved Proof webhook")

const proofWebhookName = "Braidplane Proof"

type ProofWebhook struct {
	ProjectID   int64
	HookID      int64
	CallbackURL string
}

func (c *Client) ProjectID(ctx context.Context) (int64, error) {
	project, _, err := c.client.Projects.GetProject(c.repo.ProjectPath, nil, gogitlab.WithContext(ctx))
	if err != nil {
		return 0, mapProviderError(err, c.token)
	}
	if project == nil || project.ID <= 0 {
		return 0, gitprovider.ErrChangeUnavailable.Detail("GitLab project identity is unavailable")
	}
	return project.ID, nil
}

// EnsureProofWebhook creates or rotates the Braidplane-managed merge-request hook.
func (c *Client) EnsureProofWebhook(ctx context.Context, projectID int64, callbackURL, signingToken string, existingHookID int64) (ProofWebhook, error) {
	if projectID <= 0 {
		return ProofWebhook{}, gitprovider.ErrChangeUnavailable.Detail("GitLab project identity is unavailable")
	}
	callback, err := url.Parse(callbackURL)
	if err != nil || callback.Hostname() == "" || (callback.Scheme != "http" && callback.Scheme != "https") {
		return ProofWebhook{}, xerror.InvalidInput(xerror.DataSource).Detail("GitLab webhook callback URL is invalid")
	}
	if _, ok := standardWebhookSigningKey(signingToken); !ok {
		return ProofWebhook{}, xerror.InvalidCredentials().Detail("GitLab webhook signing token is invalid")
	}
	mergeRequests := true
	ssl := true
	name := proofWebhookName
	var hook *gogitlab.ProjectHook
	var response *gogitlab.Response
	if existingHookID > 0 {
		hook, response, err = c.client.Projects.EditProjectHook(projectID, existingHookID, &gogitlab.EditProjectHookOptions{
			Name: &name, URL: &callbackURL, SigningToken: &signingToken,
			MergeRequestsEvents: &mergeRequests, EnableSSLVerification: &ssl,
		}, gogitlab.WithContext(ctx), gogitlab.WithRequestRetry(noRetry))
	} else {
		hook, response, err = c.client.Projects.AddProjectHook(projectID, &gogitlab.AddProjectHookOptions{
			Name: &name, URL: &callbackURL, SigningToken: &signingToken,
			MergeRequestsEvents: &mergeRequests, EnableSSLVerification: &ssl,
		}, gogitlab.WithContext(ctx), gogitlab.WithRequestRetry(noRetry))
	}
	if err != nil {
		var denied providercall.DispatchDeniedError
		if xerror.As(err, &denied) {
			return ProofWebhook{}, denied
		}
		if response == nil || response.Response == nil || response.StatusCode < http.StatusBadRequest ||
			response.StatusCode == http.StatusRequestTimeout || response.StatusCode >= http.StatusInternalServerError {
			return ProofWebhook{}, ErrProofWebhookSetupUnconfirmed
		}
		return ProofWebhook{}, proofWebhookProviderError(err)
	}
	result, err := proofWebhook(projectID, hook)
	if err != nil || (existingHookID > 0 && result.HookID != existingHookID) {
		return ProofWebhook{}, ErrProofWebhookSetupUnconfirmed
	}
	return result, nil
}

// RecoverProofWebhook resolves a previously dispatched setup by its exact callback.
func (c *Client) RecoverProofWebhook(ctx context.Context, projectID, hookID int64, callbackURL, routePath string) (ProofWebhook, error) {
	var found ProofWebhook
	for page, remaining := int64(1), 10; page > 0 && remaining > 0; remaining-- {
		hooks, response, err := c.client.Projects.ListProjectHooks(projectID, &gogitlab.ListProjectHooksOptions{
			ListOptions: gogitlab.ListOptions{Page: page, PerPage: 100},
		}, gogitlab.WithContext(ctx))
		if err != nil {
			return ProofWebhook{}, proofWebhookProviderError(err)
		}
		if hooks == nil {
			return ProofWebhook{}, ErrProofWebhookSetupUnconfirmed
		}
		for _, hook := range hooks {
			if hook == nil || hook.ID <= 0 || hook.ProjectID != projectID || hook.URL == "" {
				return ProofWebhook{}, ErrProofWebhookSetupUnconfirmed
			}
			if hook.URL != callbackURL {
				if !matchesProofWebhookRoute(hook.URL, routePath) {
					if hook.ID == hookID {
						return ProofWebhook{}, ErrProofWebhookSetupUnconfirmed
					}
					continue
				}
				if callbackURL != "" && hookID == 0 {
					return ProofWebhook{}, ErrProofWebhookSetupUnconfirmed
				}
			}
			result, err := proofWebhook(projectID, hook)
			if err != nil || found.HookID != 0 || (hookID > 0 && result.HookID != hookID) ||
				hook.Name != proofWebhookName || !hook.SigningTokenPresent || !hook.MergeRequestsEvents || !hook.EnableSSLVerification {
				return ProofWebhook{}, ErrProofWebhookSetupUnconfirmed
			}
			found = result
		}
		next, ok := nextProofWebhookPage(response, page)
		if !ok {
			break
		}
		if next == 0 {
			if found.HookID == 0 {
				return ProofWebhook{}, ErrProofWebhookMissing
			}
			return found, nil
		}
		page = next
	}
	return ProofWebhook{}, ErrProofWebhookSetupUnconfirmed
}

func nextProofWebhookPage(response *gogitlab.Response, page int64) (int64, bool) {
	if response == nil || response.Response == nil {
		return 0, false
	}
	next, ok := nextProjectPage(response)
	if !ok || (next != 0 && next != page+1) {
		return 0, false
	}
	// The SDK discards pagination parse errors, which cannot establish absence.
	if raw := response.Header.Get("X-Next-Page"); raw != "" {
		reported, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || reported != next {
			return 0, false
		}
	}
	if raw := response.Header.Get("X-Total-Pages"); raw != "" {
		total, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || !(total >= page || (total == 0 && page == 1)) || ((next > 0) != (page < total)) {
			return 0, false
		}
	}
	return next, true
}

func matchesProofWebhookRoute(raw, routePath string) bool {
	if routePath == "" {
		return false
	}
	parsed, err := url.Parse(raw)
	return err == nil && parsed.User == nil && parsed.Hostname() != "" &&
		(parsed.Scheme == "https" || parsed.Scheme == "http") && strings.HasSuffix(parsed.Path, routePath)
}

func proofWebhookProviderError(err error) error {
	var denied providercall.DispatchDeniedError
	if xerror.As(err, &denied) {
		return denied
	}
	var providerErr *gogitlab.ErrorResponse
	if xerror.As(err, &providerErr) {
		switch providerErr.StatusCode {
		case http.StatusUnauthorized:
			return xerror.InvalidCredentials().Detail("GitLab rejected the webhook credentials")
		case http.StatusForbidden:
			return xerror.Forbidden(xerror.DataSource).Detail("GitLab denied webhook access")
		case http.StatusNotFound:
			return xerror.NotFound(xerror.DataSource).Detail("GitLab project or webhook was not found")
		case http.StatusTooManyRequests:
			return xerror.Unavailable(xerror.DataSource).Detail("GitLab rate limited webhook access")
		default:
			if providerErr.StatusCode >= http.StatusBadRequest && providerErr.StatusCode < http.StatusInternalServerError {
				return xerror.InvalidInput(xerror.DataSource).Detail("GitLab rejected the webhook settings")
			}
		}
	}
	return xerror.Unavailable(xerror.DataSource).Detail("GitLab webhook request could not be completed")
}

func proofWebhook(projectID int64, hook *gogitlab.ProjectHook) (ProofWebhook, error) {
	if hook == nil || hook.ID <= 0 || hook.ProjectID != projectID {
		return ProofWebhook{}, xerror.Unavailable(xerror.DataSource).Detail("GitLab project webhook response is invalid")
	}
	return ProofWebhook{ProjectID: projectID, HookID: hook.ID, CallbackURL: hook.URL}, nil
}

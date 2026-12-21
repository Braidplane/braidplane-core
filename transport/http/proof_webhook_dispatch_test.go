package http

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/gofiber/fiber/v3"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	githubprovider "github.com/Braidplane/braidplane-core/pkg/gitprovider/github"
	gitlabprovider "github.com/Braidplane/braidplane-core/pkg/gitprovider/gitlab"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/gitlabproofwebhooksvc"
	"github.com/Braidplane/braidplane-core/service/proofwebhooksvc"
)

type recordingGitLabProofBindingResolver struct {
	route string
	token string
	err   error
}

func (r *recordingGitLabProofBindingResolver) Resolve(_ context.Context, key string) (gitlabproofwebhooksvc.ResolvedWebhook, error) {
	r.route = key
	return gitlabproofwebhooksvc.ResolvedWebhook{
		SigningToken: r.token, Organization: "north",
		Authority: gitlabprovider.WebhookAuthority{ProviderConnectionID: "gitlab-ds", RepositoryID: "42"},
	}, r.err
}

func assertProofWebhookResponse(t *testing.T, app *fiber.App, req *http.Request, status int) {
	t.Helper()
	resp, err := app.Test(req, fiber.TestConfig{Timeout: 0})
	require.NoError(t, err)
	defer func() { require.NoError(t, resp.Body.Close()) }()
	require.Equal(t, status, resp.StatusCode)
}

func TestGitLabProofDeliveryResolvesBindingBeforeEnqueue(t *testing.T) {
	key := []byte("01234567890123456789012345678901")
	valid := []byte(`{"object_kind":"merge_request","event_type":"merge_request","project":{"id":42},"object_attributes":{"iid":7,"state":"opened","action":"update","source_branch":"feature","target_branch":"main","last_commit":{"id":"a123456789012345678901234567890123456789"}}}`)
	require.Error(t, RegisterGitLabProofWebhookRoute(fiber.New(), nil, &recordingProofWebhookAcceptor{}, nil))
	for _, tc := range []struct {
		name                 string
		body                 []byte
		resolveErr, queueErr error
		unsigned             bool
		status               int
	}{
		{name: "unknown binding", body: valid, resolveErr: gitprovider.ErrChangeAuthentication, status: 401},
		{name: "resolver down", body: valid, resolveErr: io.ErrUnexpectedEOF, status: 503},
		{name: "unsigned", body: valid, unsigned: true, status: 401},
		{name: "malformed", body: []byte("{"), status: 400},
		{name: "too large", body: bytes.Repeat([]byte("x"), gitprovider.MaxChangeWebhookBytes+1), status: 413},
		{name: "ignored", body: bytes.Replace(valid, []byte("update"), []byte("other"), 1), status: 204},
		{name: "rejected", body: valid, queueErr: proofwebhooksvc.ErrDeliveryRejected, status: 422},
		{name: "queue down", body: valid, queueErr: io.ErrUnexpectedEOF, status: 503},
		{name: "accepted", body: valid, status: 202},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app := fiber.New()
			resolver := &recordingGitLabProofBindingResolver{token: "whsec_" + base64.StdEncoding.EncodeToString(key), err: tc.resolveErr}
			queue := &recordingProofWebhookAcceptor{err: tc.queueErr}
			require.NoError(t, RegisterGitLabProofWebhookRoute(app, resolver, queue, nil))
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/webhooks/gitlab/merge-requests/route-7", bytes.NewReader(tc.body))
			timestamp := strconv.FormatInt(time.Now().Unix(), 10)
			req.Header.Set("webhook-id", "delivery-1")
			req.Header.Set("webhook-timestamp", timestamp)
			req.Header.Set("X-Gitlab-Event", "Merge Request Hook")
			if !tc.unsigned {
				mac := hmac.New(sha256.New, key)
				_, _ = mac.Write([]byte("delivery-1." + timestamp + "."))
				_, _ = mac.Write(tc.body)
				req.Header.Set("webhook-signature", "v1,"+base64.StdEncoding.EncodeToString(mac.Sum(nil)))
			}
			assertProofWebhookResponse(t, app, req, tc.status)
			require.Equal(t, "route-7", resolver.route)
			if tc.queueErr == nil && tc.status != 202 {
				require.Empty(t, queue.events)
				return
			}
			require.Len(t, queue.events, 1)
			event := queue.events[0]
			require.Equal(t, slug.Slug("north"), event.OrganizationSlug)
			require.Equal(t, "gitlab-ds", event.ProviderConnectionID)
			require.Equal(t, "42", event.RepositoryID)
			require.Equal(t, "delivery-1", event.DeliveryID)
		})
	}
}

type recordingGitHubInstallationLifecycle struct {
	events []githubprovider.InstallationLifecycleEvent
	err    error
}

func (l *recordingGitHubInstallationLifecycle) ApplyLifecycle(_ context.Context, event githubprovider.InstallationLifecycleEvent) error {
	l.events = append(l.events, event)
	return l.err
}

func TestGitHubProofAndStandaloneLifecycleDispatch(t *testing.T) {
	key := []byte("01234567890123456789012345678901")
	valid := []byte(`{"action":"suspend","installation":{"id":9001}}`)
	large := bytes.Repeat([]byte("x"), gitprovider.MaxChangeWebhookBytes+1)
	require.Error(t, RegisterGitHubProofWebhookRoute(fiber.New(), &recordingProofWebhookAcceptor{}, nil, key, nil))
	require.Error(t, RegisterGitHubAppWebhookRoute(fiber.New(), &recordingGitHubInstallationLifecycle{}, nil, nil))
	for _, tc := range []struct {
		name, event                        string
		body                               []byte
		proof, unsigned                    bool
		failure                            error
		status, lifecycleCalls, queueCalls int
	}{
		{"standalone", "installation", valid, false, false, nil, 204, 1, 0},
		{"ignored", "installation", bytes.Replace(valid, []byte("suspend"), []byte("created"), 1), false, false, nil, 204, 0, 0},
		{"unsigned", "installation", valid, false, true, nil, 401, 0, 0},
		{"invalid", "installation", []byte("{}"), false, false, nil, 400, 0, 0},
		{"oversize", "installation", large, false, false, nil, 413, 0, 0},
		{"unavailable", "installation", valid, false, false, io.ErrUnexpectedEOF, 503, 1, 0},
		{"shared", "installation", valid, true, false, nil, 204, 1, 0},
		{"shared invalid", "installation_repositories", []byte("{}"), true, false, nil, 400, 0, 0},
		{"shared unavailable", "installation", valid, true, false, io.ErrUnexpectedEOF, 503, 1, 0},
		{"pull request too large", "pull_request", large, true, false, nil, 413, 0, 0},
		{"pull request rejected", "pull_request", githubPullRequestFixture("opened"), true, false, proofwebhooksvc.ErrDeliveryRejected, 422, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app := fiber.New()
			lifecycle := &recordingGitHubInstallationLifecycle{err: tc.failure}
			queue := &recordingProofWebhookAcceptor{err: tc.failure}
			if tc.proof {
				require.NoError(t, RegisterGitHubProofWebhookRoute(app, queue, lifecycle, key, nil))
			} else {
				require.NoError(t, RegisterGitHubAppWebhookRoute(app, lifecycle, key, nil))
			}
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, GitHubAppEndpointPath, bytes.NewReader(tc.body))
			req.Header.Set("X-GitHub-Event", tc.event)
			req.Header.Set("X-GitHub-Delivery", "delivery-1")
			if !tc.unsigned {
				req.Header.Set("X-Hub-Signature-256", webhookSignature(key, tc.body))
			}
			assertProofWebhookResponse(t, app, req, tc.status)
			require.Len(t, queue.events, tc.queueCalls)
			require.Len(t, lifecycle.events, tc.lifecycleCalls)
			if tc.lifecycleCalls > 0 {
				require.Equal(t, int64(9001), lifecycle.events[0].InstallationID)
				require.Equal(t, "suspend", lifecycle.events[0].Action)
			}
		})
	}
}

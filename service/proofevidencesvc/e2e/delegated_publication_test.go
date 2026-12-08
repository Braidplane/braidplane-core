package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/gofiber/fiber/v3"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	bigquery "github.com/Braidplane/braidplane-core/connector/bigquery/client"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/clock"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider/providerclient"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	testfakes "github.com/Braidplane/braidplane-core/pkg/testutil/fakes"
	"github.com/Braidplane/braidplane-core/postgres"
	authstore "github.com/Braidplane/braidplane-core/postgres/authorization"
	"github.com/Braidplane/braidplane-core/postgres/events"
	"github.com/Braidplane/braidplane-core/postgres/githubapps"
	"github.com/Braidplane/braidplane-core/postgres/mcpauth"
	"github.com/Braidplane/braidplane-core/postgres/proofreceipts"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	gitlabcredential "github.com/Braidplane/braidplane-core/service/credentialssvc/provider/gitlab"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/eventssvc"
	"github.com/Braidplane/braidplane-core/service/githubappsvc"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	"github.com/Braidplane/braidplane-core/service/proofstatussvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

func TestDelegatedObservedProofPublication(t *testing.T) {
	f := newFixture(t)
	compiler, services := newReceiptCompiler(t, f)
	completeReceiptObservation(t, f, bigquery.TableTypeView, "publication-observation")
	tx := postgres.NewTransactionManager(f.pool)
	org := f.scope.Organization
	user := org + "-reviewer"
	_, err := f.pool.Exec(t.Context(), `
		UPDATE data_sources SET proof_checks_enabled = true
		WHERE organization_id = (SELECT id FROM organizations WHERE slug = $1) AND slug = 'github'
	`, org)
	require.NoError(t, err)
	native, err := compiler.CompileObserved(t.Context(), f.scope, "reviewer", f.request.CandidateSlug, []slug.Slug{f.request.JobID})
	require.NoError(t, err)
	_, err = f.pool.Exec(t.Context(), `
		INSERT INTO permissions (resource, action)
		VALUES ('pipelines','read'), ('pipelines','execute'), ('datasources','read')
		ON CONFLICT (resource, action) DO NOTHING
	`)
	require.NoError(t, err)
	_, err = f.pool.Exec(t.Context(), `
		WITH reviewer AS (
			INSERT INTO users (slug, email, role, verified_at)
			VALUES ($2, $3, 'user', now()) RETURNING id
		), role AS (
			INSERT INTO roles (organization_id, name, slug)
			SELECT id, 'Proof reviewer', 'proof-reviewer' FROM organizations WHERE slug = $1 RETURNING id, organization_id
		), membership AS (
			INSERT INTO organization_members (organization_id, user_id, role_id)
			SELECT role.organization_id, reviewer.id, role.id FROM role CROSS JOIN reviewer
		)
		INSERT INTO role_permissions (role_id, permission_id)
		SELECT role.id, permission.id FROM role CROSS JOIN permissions permission
		WHERE (permission.resource, permission.action) IN (('pipelines','read'), ('pipelines','execute'), ('datasources','read'))
	`, org, user, user.String()+"@example.test")
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := f.pool.Exec(context.WithoutCancel(t.Context()), `DELETE FROM users WHERE slug = $1`, user)
		require.NoError(t, err)
	})
	policy, err := authorization.New(nil, func(ctx context.Context, org, user, key slug.Slug, target model.AuthorizationTarget) (model.AuthorizationFacts, error) {
		return postgres.InRead(ctx, tx, func(ctx context.Context, db postgres.DBTX) (model.AuthorizationFacts, error) {
			return authstore.Resolve(ctx, db, org, user, key, target)
		})
	})
	require.NoError(t, err)
	const issuer, resource, client, redirect = "https://issuer.example.test/oauth", "https://api.example.test/api/mcp", "proof", "https://client.example.test/callback"
	deployment, err := mcpauthsvc.New(issuer, resource, []mcpauthsvc.Client{{ID: client, Name: "Proof reviewer", RedirectURIs: []string{redirect}}})
	require.NoError(t, err)
	tokens, err := mcpauthsvc.NewTokenService(deployment, tx)
	require.NoError(t, err)
	issue := func(t *testing.T, decision mcpauthsvc.ConsentDecision) string {
		t.Helper()
		const verifier = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
		browser := mcpauthsvc.BrowserIdentity{User: user, Organization: org, SessionID: "synthetic-session", AuthenticationVersion: 1}
		prompt, err := tokens.BeginUserConsent(t.Context(), mcpauthsvc.AuthorizationRequest{
			ClientID: client, RedirectURI: redirect, Resource: resource, ResponseType: "code",
			Challenge: oauthflow.S256Challenge(verifier), ChallengeMethod: oauthflow.PKCES256,
		}, "", browser)
		require.NoError(t, err)
		callback, err := tokens.CompleteUserConsent(t.Context(), prompt.ID, browser, decision)
		require.NoError(t, err)
		uri, err := url.Parse(callback)
		require.NoError(t, err)
		pair, err := tokens.RedeemUserCode(t.Context(), mcpauthsvc.CodeRedemption{
			Code: uri.Query().Get("code"), ClientID: client, RedirectURI: redirect, Resource: resource, Verifier: verifier,
		})
		require.NoError(t, err)
		return pair.AccessToken
	}
	eventService := eventssvc.New(tx, events.New(), clock.New())
	server := transport.NewServer(nil, nil, nil, nil, policy, nil, &testfakes.AdmissionService{}, nil,
		nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, eventService, nil, nil,
		nil, nil, compiler, nil, compiler, nil, nil, nil, "", "", false, false, nil)
	authenticate, err := transport.NewMCPDelegatedOperationAuth(tokens)
	require.NoError(t, err)
	app := fiber.New(fiber.Config{ErrorHandler: apierror.Middleware(), TrustProxy: true, TrustProxyConfig: fiber.TrustProxyConfig{Proxies: []string{"0.0.0.0"}}})
	api.RegisterHandlersWithOptions(app, server, api.FiberServerOptions{HandlerMiddlewares: []api.HandlerMiddlewareFunc{transport.RequireMappedOperation, authenticate}})
	limiter := httpsecurity.NewMemoryAbuseLimiter()
	require.NoError(t, server.RegisterMCPEndpoint(app, "api.example.test", tokens, limiter, 100, time.Minute, nil))
	callMCP := func(token, version, environment, wantError string) api.ProofReceipt {
		t.Helper()
		const tool = "compile_observed_proof_receipt"
		meta := ""
		if version == "2026-07-28" {
			meta = `,"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{},"io.modelcontextprotocol/clientInfo":{"name":"fixture","version":"1"}}`
		}
		body := fmt.Sprintf(`{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":%q,"arguments":{"path":{"project_slug":"etl","environment_slug":%q},"body":{"candidate_slug":%q,"observation_slugs":[%q]}}%s}}`,
			tool, environment, f.request.CandidateSlug, f.request.JobID, meta)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "http://backend.test/api/mcp", bytes.NewBufferString(body))
		req.Header.Set("Accept", "application/json, text/event-stream")
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("X-Forwarded-Host", "api.example.test")
		req.Header.Set("X-Forwarded-Proto", "https")
		req.Header.Set("Mcp-Protocol-Version", version)
		if version == "2026-07-28" {
			req.Header.Set("Mcp-Method", "tools/call")
			req.Header.Set("Mcp-Name", tool)
		}
		resp, err := app.Test(req)
		require.NoError(t, err)
		defer func() { require.NoError(t, resp.Body.Close()) }()
		raw, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode, "%s", raw)
		var result struct {
			Result struct {
				StructuredContent api.ProofReceipt `json:"structuredContent"`
				IsError           bool             `json:"isError"`
			} `json:"result"`
		}
		require.NoError(t, json.Unmarshal(raw, &result))
		if wantError != "" {
			require.True(t, result.Result.IsError, "%s", raw)
			require.Contains(t, string(raw), wantError)
			return api.ProofReceipt{}
		}
		require.False(t, result.Result.IsError, "%s", raw)
		require.NotEmpty(t, result.Result.StructuredContent.Id, "%s", raw)
		require.NotContains(t, string(raw), "private_")
		require.NotContains(t, string(raw), "append_capability")
		return result.Result.StructuredContent
	}
	request := func(t *testing.T, org slug.Slug, token string, want int) api.ProofReceipt {
		t.Helper()
		body, err := json.Marshal(api.CompileObservedProofReceiptInput{CandidateSlug: f.request.CandidateSlug.String(), ObservationSlugs: []api.Slug{f.request.JobID.String()}})
		require.NoError(t, err)
		path := "/organizations/" + org.String() + "/projects/etl/environments/staging/proof-receipts"
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		resp, err := app.Test(req)
		require.NoError(t, err)
		defer func() { require.NoError(t, resp.Body.Close()) }()
		raw, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, want, resp.StatusCode, "%s", raw)
		var receipt api.ProofReceipt
		if want == http.StatusOK {
			require.Equal(t, "no-store", resp.Header.Get("Cache-Control"))
			require.NotContains(t, string(raw), "private_")
			require.NotContains(t, string(raw), "append_capability")
			require.NoError(t, json.Unmarshal(raw, &receipt))
		}
		return receipt
	}
	publisher := &syntheticProofPublisher{head: f.request.Candidate.HeadSHA}
	var boundProviderFixture func(context.Context, gitprovider.Config, gitprovider.Credentials, gitprovider.RepositoryRef) (gitprovider.ProofCheckClient, error)
	repo := proofreceipts.New()
	apps, err := githubappsvc.New(tx, githubapps.New(), proofInstallationToken{}, eventtest.NewProducer(nil), "")
	require.NoError(t, err)
	resolver := &syntheticProofGitAuth{Service: datasourcee2e.NewStack(t, f.pool).ServiceWithConfig(t, datasourcee2e.ServiceConfig{GitHubApps: apps})}
	poolConfig := f.pool.Config()
	poolConfig.MaxConns = 1
	publicationPool, err := pgxpool.NewWithConfig(t.Context(), poolConfig)
	require.NoError(t, err)
	t.Cleanup(publicationPool.Close)
	status, err := proofstatussvc.New(postgres.NewTransactionManager(publicationPool), repo, postgres.NewSessionLocker(publicationPool), resolver, compiler, services.publication, true, false, "https://braidplane.example.test",
		func(context.Context, repostore.Provider, string, []string) (gitprovider.ProofCheckClient, error) {
			return publisher, nil
		}, func(ctx context.Context, config gitprovider.Config, credentials gitprovider.Credentials, ref gitprovider.RepositoryRef) (gitprovider.ProofCheckClient, error) {
			if boundProviderFixture != nil {
				return boundProviderFixture(ctx, config, credentials, ref)
			}
			require.Equal(t, "synthetic-proof-installation-token", credentials.Token)
			require.EqualValues(t, 36, credentials.GitHubAppID)
			require.Equal(t, gitprovider.RepositoryRef{Provider: repostore.ProviderGitHub, Owner: "fixture", Name: "pipelines"}, ref)
			return publisher, nil
		})
	require.NoError(t, err)
	worker, err := consumer.NewProofPublicationWorker(status, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	jobFor := func(t *testing.T, receipt api.ProofReceipt, token string) (*river.Job[jobs.ProofPublicationArgs], int64) {
		t.Helper()
		row := &rivertype.JobRow{}
		var grantID int64
		require.NoError(t, f.pool.QueryRow(t.Context(), `
			SELECT job.id, job.queue, job.args, authority.grant_id
			FROM river_job job JOIN queued_delegated_authorizations authority ON authority.job_id = job.id
			JOIN mcp_oauth_credentials credential ON credential.grant_id = authority.grant_id AND credential.credential_hash = authority.credential_hash
			JOIN proof_receipts receipt ON receipt.delegated_publication_job_id = job.id
			WHERE job.args->>'organization' = $1 AND job.args->>'receipt' = $2 AND credential.credential_hash = $3
		`, org, receipt.Id, oauthflow.HashState(token)).Scan(&row.ID, &row.Queue, &row.EncodedArgs, &grantID))
		require.Equal(t, jobs.DelegatedProofPublicationQueue, row.Queue)
		require.NotContains(t, string(row.EncodedArgs), "private_")
		job := &river.Job[jobs.ProofPublicationArgs]{JobRow: row}
		require.NoError(t, json.Unmarshal(row.EncodedArgs, &job.Args))
		return job, grantID
	}
	denied := func(t *testing.T, job *river.Job[jobs.ProofPublicationArgs]) {
		t.Helper()
		var cancel *river.JobCancelError
		require.ErrorAs(t, worker.Work(t.Context(), job), &cancel)
	}
	readOnly := issue(t, mcpauthsvc.ConsentReadOnly)
	request(t, org, readOnly, http.StatusForbidden)
	callMCP(readOnly, "2026-07-28", "staging", apierror.CodeAuthForbidden)
	_, err = f.pool.Exec(t.Context(), `
		INSERT INTO api_keys (organization_id, slug, name, token_hash, token_prefix, role_id)
		SELECT organization_id, 'proof-machine', 'Proof machine', 'synthetic-proof-machine-hash', 'proof', id
		FROM roles WHERE slug = 'proof-reviewer'
		    AND organization_id = (SELECT id FROM organizations WHERE slug = $1)
	`, org)
	require.NoError(t, err)
	machine, err := tokens.RegisterMachineClient(t.Context(), org, "proof-machine")
	require.NoError(t, err)
	machineTokens, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
	require.NoError(t, err)
	request(t, org, machineTokens.AccessToken, http.StatusForbidden)
	callMCP(machineTokens.AccessToken, "2025-11-25", "staging", apierror.CodeAuthForbidden)
	token := issue(t, mcpauthsvc.ConsentReadWrite)
	request(t, "other-tenant", token, http.StatusUnauthorized)
	callMCP(token, "2025-11-25", "other-environment", apierror.CodeAuthForbidden)
	receipt := callMCP(token, "2026-07-28", "staging", "")
	require.Equal(t, receipt, request(t, org, token, http.StatusOK))
	require.Equal(t, receipt, callMCP(token, "2025-11-25", "staging", ""))
	job, grantID := jobFor(t, receipt, token)
	require.Equal(t, []slug.Slug{f.request.JobID}, job.Args.Observations)
	var snooze *river.JobSnoozeError
	require.ErrorAs(t, worker.Work(t.Context(), job), &snooze)
	require.Len(t, publisher.checks, 1)
	require.Equal(t, f.request.Candidate.HeadSHA, publisher.checks[0].HeadSHA)
	require.True(t, publisher.checks[0].HideRerunAction)
	require.NotContains(t, publisher.checks[0].Summary, "private_")
	lockKey := "proof-check:" + publisher.checks[0].ExternalID
	proposalRead := false
	publisher.beforeReturn = func(context.Context) error { proposalRead = true; return nil }
	acquired, err := postgres.NewSessionLocker(f.pool).WithLock(t.Context(), lockKey, func(ctx context.Context) error {
		require.ErrorAs(t, worker.Work(ctx, job), &snooze)
		return nil
	})
	require.NoError(t, err)
	require.True(t, acquired)
	require.False(t, proposalRead, "a contended job must wait before reading the proposal")
	publisher.beforeReturn = nil

	raw, err := repo.FindBySlug(t.Context(), f.pool, org, f.scope.Project, f.scope.Environment, slug.Slug(receipt.Id))
	require.NoError(t, err)
	require.NoError(t, status.Publish(t.Context(), raw.Value))
	require.Len(t, publisher.checks, 1, "a native re-request cannot publish a delegated result")
	require.Equal(t, 1, resolver.calls)

	originalJobID := job.ID
	_, err = f.pool.Exec(t.Context(), `UPDATE river_job SET state = 'cancelled', finalized_at = clock_timestamp() WHERE id = $1`, originalJobID)
	require.NoError(t, err)
	require.Equal(t, receipt.Id, request(t, org, token, http.StatusOK).Id)
	replacement, replacementGrantID := jobFor(t, receipt, token)
	require.Equal(t, grantID, replacementGrantID)
	require.NotEqual(t, originalJobID, replacement.ID, "an authorized repeat replaces the cancelled job")
	job = replacement

	changed := *job
	changed.Args.Observations = []slug.Slug{"different-observation"}
	denied(t, &changed)
	_, err = f.pool.Exec(t.Context(), `UPDATE mcp_oauth_credentials SET expires_at = clock_timestamp() - interval '1 second' WHERE grant_id = $1 AND kind = 'access'`, grantID)
	require.NoError(t, err)
	denied(t, job)
	require.Equal(t, 1, resolver.calls, "tampered and expired jobs cannot resolve credentials")

	t.Run("revoked before publication", func(t *testing.T) {
		token := issue(t, mcpauthsvc.ConsentReadWrite)
		receipt := request(t, org, token, http.StatusOK)
		job, grantID := jobFor(t, receipt, token)
		revoked := false
		publisher.beforeReturn = func(ctx context.Context) error {
			err := mcpauth.RevokeGrant(ctx, f.pool, grantID)
			revoked = err == nil
			return err
		}
		t.Cleanup(func() { publisher.beforeReturn = nil })
		denied(t, job)
		require.True(t, revoked, "the provider lookup must reach the revocation hook")
		require.Len(t, publisher.checks, 1)
	})
	t.Run("changed retained receipt", func(t *testing.T) {
		token := issue(t, mcpauthsvc.ConsentReadWrite)
		receipt := request(t, org, token, http.StatusOK)
		job, _ := jobFor(t, receipt, token)
		before := resolver.calls
		_, err := f.pool.Exec(t.Context(), `
			UPDATE proof_receipts r SET receipt = jsonb_set(r.receipt, '{claims,0,description}', '"changed receipt claim"')
			FROM organizations o WHERE o.id = r.organization_id AND o.slug = $1 AND r.slug = $2
		`, org, receipt.Id)
		require.NoError(t, err)
		denied(t, job)
		require.Equal(t, before, resolver.calls)
	})
	t.Run("credential revision changed before mint", func(t *testing.T) {
		token := issue(t, mcpauthsvc.ConsentReadWrite)
		receipt := request(t, org, token, http.StatusOK)
		job, _ := jobFor(t, receipt, token)
		before := resolver.calls
		_, err := f.pool.Exec(t.Context(), `UPDATE credentials c SET updated_at = clock_timestamp()
            FROM data_sources ds, organizations o WHERE c.id=ds.credential_id AND ds.organization_id=o.id AND o.slug=$1 AND ds.slug='github'`, org)
		require.NoError(t, err)
		denied(t, job)
		require.Equal(t, before, resolver.calls)
	})
	t.Run("GitHub provider requests and uncertain creation", func(t *testing.T) {
		head := f.request.Candidate.HeadSHA
		var fixtureMu sync.Mutex
		marker, details, summary := "", "", ""
		var writes, laterPages int
		var exposeCreated, refuse bool
		var refusedID string
		var revoke func(context.Context) error
		var revokeAfterRefusal func(context.Context) error
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fixtureMu.Lock()
			defer fixtureMu.Unlock()
			if r.Header.Get("Authorization") != "Bearer synthetic-proof-installation-token" {
				t.Error("GitHub received the wrong repository credential")
			}
			w.Header().Set("Content-Type", "application/json")
			switch r.Method + " " + r.URL.Path {
			case "GET /repos/fixture/pipelines/pulls/42":
				_ = json.NewEncoder(w).Encode(map[string]any{"number": 42, "state": "open", "base": map[string]any{"ref": "main", "repo": map[string]any{"id": 42}}, "head": map[string]any{"sha": head}})
			case "GET /repos/fixture/pipelines/commits/" + head + "/check-runs":
				if r.URL.Query().Get("app_id") != "36" {
					t.Error("GitHub check lookup was not scoped to the app")
				}
				if revoke != nil {
					if r.URL.Query().Get("page") == "2" {
						laterPages++
					} else {
						w.Header().Set("Link", "<https://"+r.Host+r.URL.Path+"?page=2>; rel=\"next\"")
						if err := revoke(r.Context()); err != nil {
							t.Errorf("revoke synthetic grant: %v", err)
						}
					}
				}
				runs := []map[string]any{}
				if marker != "" {
					appID := 99
					if exposeCreated {
						appID = 36
					}
					runs = append(runs, map[string]any{
						"id": 7, "external_id": marker, "head_sha": head, "app": map[string]any{"id": appID},
						"status": "completed", "conclusion": "neutral", "details_url": details, "output": map[string]any{"summary": summary},
					})
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"check_runs": runs})
			case "POST /repos/fixture/pipelines/check-runs":
				var input struct {
					ExternalID string `json:"external_id"`
					DetailsURL string `json:"details_url"`
					Output     struct {
						Summary string `json:"summary"`
					} `json:"output"`
				}
				if err := json.NewDecoder(io.LimitReader(r.Body, 65536)).Decode(&input); err != nil {
					t.Errorf("decode check: %v", err)
				}
				if refuse {
					refusedID = input.ExternalID
					if revokeAfterRefusal != nil {
						assert.NoError(t, revokeAfterRefusal(r.Context()))
					}
					w.WriteHeader(http.StatusTooManyRequests)
					_, _ = w.Write([]byte(`{"message":"synthetic rate limit"}`))
					return
				}
				writes++
				marker, details, summary = input.ExternalID, input.DetailsURL, input.Output.Summary
				w.Header().Set("Content-Length", "500")
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"id":7}`))
			default:
				t.Errorf("unexpected provider call %s %s", r.Method, r.URL.Path)
				http.NotFound(w, r)
			}
		}))
		t.Cleanup(server.Close)
		oldTransport := http.DefaultTransport
		http.DefaultTransport = server.Client().Transport
		t.Cleanup(func() { http.DefaultTransport = oldTransport })
		boundProviderFixture = func(ctx context.Context, config gitprovider.Config, credentials gitprovider.Credentials, repo gitprovider.RepositoryRef) (gitprovider.ProofCheckClient, error) {
			config.BaseURL, config.AllowPrivateHosts = server.URL, true
			return providerclient.NewBoundProofCheckPublisher(ctx, config, credentials, repo)
		}
		t.Cleanup(func() { boundProviderFixture = nil })
		token := issue(t, mcpauthsvc.ConsentReadWrite)
		receipt := request(t, org, token, http.StatusOK)
		job, grantID := jobFor(t, receipt, token)
		fixtureMu.Lock()
		revoke = func(ctx context.Context) error { return mcpauth.RevokeGrant(ctx, f.pool, grantID) }
		fixtureMu.Unlock()
		denied(t, job)
		fixtureMu.Lock()
		assert.Zero(t, laterPages)
		assert.Zero(t, writes)
		revoke = nil
		fixtureMu.Unlock()

		token = issue(t, mcpauthsvc.ConsentReadWrite)
		receipt = request(t, org, token, http.StatusOK)
		job, grantID = jobFor(t, receipt, token)
		fixtureMu.Lock()
		refuse = true
		revokeAfterRefusal = func(ctx context.Context) error { return mcpauth.RevokeGrant(ctx, f.pool, grantID) }
		fixtureMu.Unlock()
		require.ErrorAs(t, worker.Work(t.Context(), job), &snooze)
		fixtureMu.Lock()
		identity := proofreceipts.PublicationCheckIdentity{Organization: org, Provider: "github", RepositoryID: "42", ExternalID: refusedID}
		refuse = false
		revokeAfterRefusal = nil
		fixtureMu.Unlock()
		require.NotEmpty(t, identity.ExternalID)
		pending, err := identity.CreationPending(t.Context(), f.pool)
		require.NoError(t, err)
		require.False(t, pending, "a confirmed refusal permits another authorized attempt")

		token = issue(t, mcpauthsvc.ConsentReadWrite)
		receipt = request(t, org, token, http.StatusOK)
		job, _ = jobFor(t, receipt, token)
		require.ErrorAs(t, worker.Work(t.Context(), job), &snooze)
		fixtureMu.Lock()
		externalID, writeCount := marker, writes
		fixtureMu.Unlock()
		require.Equal(t, 1, writeCount)
		require.Equal(t, identity.ExternalID, externalID)
		pending, err = identity.CreationPending(t.Context(), f.pool)
		require.NoError(t, err)
		require.True(t, pending)

		_, err = f.pool.Exec(t.Context(), `UPDATE river_job SET state='cancelled',finalized_at=clock_timestamp() WHERE id=$1`, job.ID)
		require.NoError(t, err)
		replacement, _ := jobFor(t, request(t, org, token, http.StatusOK), token)
		require.NotEqual(t, job.ID, replacement.ID)
		require.ErrorAs(t, worker.Work(t.Context(), replacement), &snooze)
		pending, err = identity.CreationPending(t.Context(), f.pool)
		require.NoError(t, err)
		require.True(t, pending, "a check from another app cannot confirm creation")
		fixtureMu.Lock()
		assert.Equal(t, 1, writes)
		exposeCreated = true
		fixtureMu.Unlock()
		require.ErrorAs(t, worker.Work(t.Context(), replacement), &snooze)
		pending, err = identity.CreationPending(t.Context(), f.pool)
		require.NoError(t, err)
		require.False(t, pending)
		fixtureMu.Lock()
		assert.Equal(t, 1, writes)
		fixtureMu.Unlock()
	})
	t.Run("GitLab renewal survives monitoring and revocation reaches the note boundary", func(t *testing.T) {
		var refreshes, creates, proposalReads int
		var note string
		var fixtureMu sync.Mutex
		var revoke func(context.Context) error
		var origin string
		server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fixtureMu.Lock()
			defer fixtureMu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			switch r.Method + " " + r.URL.Path {
			case "POST /oauth/token":
				r.Body = http.MaxBytesReader(w, r.Body, 4096)
				assert.NoError(t, r.ParseForm())
				if r.Form.Get("grant_type") == "refresh_token" {
					refreshes++
					assert.Equal(t, "initial-refresh", r.Form.Get("refresh_token"))
					_, _ = w.Write([]byte(`{"access_token":"rotated-proof-access","refresh_token":"rotated-refresh","expires_in":3600,"scope":"api read_repository read_user"}`))
				} else {
					assert.Equal(t, "authorization_code", r.Form.Get("grant_type"))
					_, _ = w.Write([]byte(`{"access_token":"initial-proof-access","refresh_token":"initial-refresh","expires_in":3600,"scope":"api read_repository read_user"}`))
				}
			case "GET /api/v4/projects/42":
				assert.Equal(t, "Bearer rotated-proof-access", r.Header.Get("Authorization"))
				assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{
					"id": 42, "name": "pipelines", "path_with_namespace": "fixture/pipelines",
					"web_url": origin + "/fixture/pipelines", "http_url_to_repo": origin + "/fixture/pipelines.git",
				}))
			case "GET /api/v4/projects/42/merge_requests/42":
				proposalReads++
				assert.Equal(t, "Bearer rotated-proof-access", r.Header.Get("Authorization"))
				assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"iid": 42, "target_project_id": 42, "target_branch": "main", "sha": f.request.Candidate.HeadSHA, "state": "opened"}))
			case "GET /api/v4/user":
				assert.Contains(t, []string{"Bearer initial-proof-access", "Bearer rotated-proof-access"}, r.Header.Get("Authorization"))
				_, _ = w.Write([]byte(`{"id":36,"name":"Synthetic Account","username":"synthetic"}`))
			case "GET /api/v4/projects/42/merge_requests/42/notes":
				assert.Equal(t, "Bearer rotated-proof-access", r.Header.Get("Authorization"))
				if revoke != nil {
					assert.NoError(t, revoke(r.Context()))
				}
				notes := []map[string]any{}
				if note != "" {
					notes = append(notes, map[string]any{"id": 36, "body": note, "author": map[string]any{"id": 36}})
				}
				assert.NoError(t, json.NewEncoder(w).Encode(notes))
			case "POST /api/v4/projects/42/merge_requests/42/notes":
				creates++
				assert.Equal(t, "Bearer rotated-proof-access", r.Header.Get("Authorization"))
				var input struct{ Body string }
				assert.NoError(t, json.NewDecoder(io.LimitReader(r.Body, 65536)).Decode(&input))
				note = input.Body
				w.WriteHeader(http.StatusCreated)
				assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"id": 36, "body": note, "author": map[string]any{"id": 36}}))
			default:
				t.Errorf("unexpected GitLab request %s %s", r.Method, r.URL.EscapedPath())
				http.NotFound(w, r)
			}
		}))
		origin = "https://" + server.Listener.Addr().String()
		server.StartTLS()
		t.Cleanup(server.Close)
		oldTransport := http.DefaultTransport
		http.DefaultTransport = server.Client().Transport
		t.Cleanup(func() { http.DefaultTransport = oldTransport })
		boundProviderFixture = func(ctx context.Context, config gitprovider.Config, credentials gitprovider.Credentials, repo gitprovider.RepositoryRef) (gitprovider.ProofCheckClient, error) {
			require.Equal(t, origin+"/api/v4", config.BaseURL)
			require.Equal(t, "42", repo.ProjectPath)
			config.AllowPrivateHosts = true
			return providerclient.NewBoundProofCheckPublisher(ctx, config, credentials, repo)
		}
		t.Cleanup(func() { boundProviderFixture = nil })
		provider, err := gitlabcredential.New(gitlabcredential.Config{BaseURL: origin, ClientID: "test-client", ClientSecret: "test-secret", RedirectURI: "https://example.test/return"})
		require.NoError(t, err)
		stack := datasourcee2e.NewStack(t, f.pool, credentialssvc.ProviderRegistry{"gitlab": provider})
		oldService := resolver.Service
		resolver.Service = stack.ServiceWithConfig(t, datasourcee2e.ServiceConfig{})
		t.Cleanup(func() { resolver.Service = oldService })
		useGitLabProofSource(t, stack, org, origin)
		token := issue(t, mcpauthsvc.ConsentReadWrite)
		job, grantID := jobFor(t, request(t, org, token, http.StatusOK), token)
		require.Equal(t, "gitlab", job.Args.Provider.Provider)
		require.ErrorAs(t, worker.Work(t.Context(), job), &snooze)
		revision, err := proofreceipts.PublicationCredentialVersion(t.Context(), f.pool, job.ID)
		require.NoError(t, err)
		require.NotEqual(t, job.Args.Provider.CredentialVersion, revision)
		require.ErrorAs(t, worker.Work(t.Context(), job), &snooze)
		fixtureMu.Lock()
		assert.Equal(t, 1, refreshes)
		assert.Equal(t, 1, creates)
		assert.Equal(t, 4, proposalReads)
		revoke = func(ctx context.Context) error { return mcpauth.RevokeGrant(ctx, f.pool, grantID) }
		fixtureMu.Unlock()
		denied(t, job)
		fixtureMu.Lock()
		assert.Equal(t, 5, proposalReads)
		assert.Equal(t, 1, creates)
		fixtureMu.Unlock()
	})
	t.Run("permission removed", func(t *testing.T) {
		token := issue(t, mcpauthsvc.ConsentReadWrite)
		receipt := request(t, org, token, http.StatusOK)
		job, _ := jobFor(t, receipt, token)
		before := resolver.calls
		_, err := f.pool.Exec(t.Context(), `
			DELETE FROM role_permissions rp USING roles r, organizations o, permissions p
			WHERE rp.role_id = r.id AND r.organization_id = o.id AND o.slug = $1
				AND p.id = rp.permission_id AND p.resource = 'datasources' AND p.action = 'read'
		`, org)
		require.NoError(t, err)
		denied(t, job)
		require.Equal(t, before, resolver.calls)
	})
	t.Run("native receipt survives delegated recompilation", func(t *testing.T) {
		retained, err := compiler.Compile(t.Context(), org, f.request.CandidateSlug)
		require.NoError(t, err)
		require.Equal(t, native.Value.ID, retained.Value.ID)
		before := len(publisher.checks)
		require.NoError(t, status.Publish(t.Context(), retained.Value))
		require.Len(t, publisher.checks, before+1)
		require.NotEqual(t, publisher.checks[0].ExternalID, publisher.checks[before].ExternalID)
		require.False(t, publisher.checks[before].HideRerunAction)
	})
}

func useGitLabProofSource(t *testing.T, stack *datasourcee2e.Stack, org slug.Slug, origin string) {
	t.Helper()
	ctx := t.Context()
	owner := credentialssvc.CredentialOwner{Kind: credentialssvc.CredentialOwnerKindOrganizationGitLab, OrgSlug: org}
	_, err := stack.Credentials.CreateOrganizationGitLabConnection(ctx, credentialssvc.CreateOrganizationGitLabConnectionParams{OrganizationSlug: org, Provider: "gitlab"})
	require.NoError(t, err)
	install, err := stack.Credentials.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{
		Owner: owner, Provider: "gitlab", Intent: credentialssvc.OAuthInstallIntentCreate, IncludeWriteScopes: true,
	})
	require.NoError(t, err)
	_, err = stack.Credentials.CompleteOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{Provider: "gitlab", State: install.State, Code: "synthetic-code"})
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx := context.WithoutCancel(t.Context())
		_, err := stack.Pool.Exec(ctx, `UPDATE data_sources ds SET type='github',config='{"repository":{"id":"42"}}',credential_id=c.id,organization_gitlab_connection_id=NULL
            FROM organizations o JOIN credentials c ON c.organization_id=o.id AND c.slug='git-credential'
            WHERE o.slug=$1 AND ds.organization_id=o.id AND ds.slug='github'`, org)
		require.NoError(t, err)
		_, err = stack.Pool.Exec(ctx, `UPDATE proof_change_candidate_mappings mapping SET provider='github',provider_connection_id=installation.installation_id::text,disabled_at=NULL
            FROM organizations o JOIN github_app_installations installation ON installation.organization_id=o.id
            WHERE o.slug=$1 AND mapping.organization_id=o.id`, org)
		require.NoError(t, err)
		setProofFixtureEnabled(t, ctx, stack.Pool, org)
	})
	_, err = stack.Pool.Exec(ctx, `UPDATE data_sources ds SET type='gitlab',config=jsonb_build_object('repository',jsonb_build_object(
        'id','42','name','pipelines','full_name','fixture/pipelines','web_url',$2::text||'/fixture/pipelines')),
        credential_id=connection.credential_id,organization_gitlab_connection_id=connection.id
        FROM organizations o JOIN organization_gitlab_connections connection ON connection.organization_id=o.id
        WHERE o.slug=$1 AND ds.organization_id=o.id AND ds.slug='github'`, org, origin)
	require.NoError(t, err)
	_, err = stack.Pool.Exec(ctx, `UPDATE proof_change_candidate_mappings mapping SET provider='gitlab',provider_connection_id='github',disabled_at=NULL
        FROM organizations o WHERE o.slug=$1 AND mapping.organization_id=o.id`, org)
	require.NoError(t, err)
	setProofFixtureEnabled(t, ctx, stack.Pool, org)
	_, err = stack.Pool.Exec(ctx, `UPDATE credential_oauth_grants g SET access_token_expires_at=clock_timestamp()-interval '1 minute'
        FROM organizations o JOIN organization_gitlab_connections c ON c.organization_id=o.id WHERE o.slug=$1 AND g.credential_id=c.credential_id`, org)
	require.NoError(t, err)
}

func setProofFixtureEnabled(t *testing.T, ctx context.Context, pool *pgxpool.Pool, org slug.Slug) {
	t.Helper()
	_, err := pool.Exec(ctx, `UPDATE data_sources ds SET proof_enabled=true,proof_checks_enabled=true
        FROM organizations o WHERE o.slug=$1 AND ds.organization_id=o.id AND ds.slug='github'`, org)
	require.NoError(t, err)
}

type syntheticProofGitAuth struct {
	datasourcessvc.Service
	calls int
}

func (s *syntheticProofGitAuth) ResolveGitAuth(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.GitDataSourceAuth, error) {
	return &datasourcessvc.GitDataSourceAuth{Provider: "github", RepoURL: "https://github.com/fixture/pipelines"}, nil
}

func (s *syntheticProofGitAuth) ResolveGitExecutionAuth(ctx context.Context, org, source slug.Slug) (*datasourcessvc.GitExecutionAuth, error) {
	s.calls++
	return s.Service.ResolveGitExecutionAuth(ctx, org, source)
}

type proofInstallationToken struct{ githubappsvc.Provider }

func (proofInstallationToken) InstallationToken(context.Context, int64, []int64) (githubappsvc.InstallationToken, error) {
	return githubappsvc.InstallationToken{Token: "synthetic-proof-installation-token", ExpiresAt: time.Now().Add(time.Hour), PullRequestsPermission: "read", ChecksPermission: "write", AppID: 36}, nil
}

type syntheticProofPublisher struct {
	gitprovider.ProposalReader
	head         string
	checks       []gitprovider.ProofCheck
	beforeReturn func(context.Context) error
}

func (s *syntheticProofPublisher) GetProposal(ctx context.Context, req gitprovider.ProposalGetRequest) (*gitprovider.ProposalRef, error) {
	proposal := &gitprovider.ProposalRef{State: gitprovider.ProposalStateOpen, RepositoryID: "42", HeadSHA: s.head, TargetBranch: "main", ID: req.ProposalID}
	if s.beforeReturn != nil {
		return proposal, s.beforeReturn(ctx)
	}
	return proposal, nil
}

func (s *syntheticProofPublisher) PublishProofCheck(_ context.Context, check gitprovider.ProofCheck) error {
	s.checks = append(s.checks, check)
	return nil
}

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/gofiber/fiber/v3"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	bigquery "github.com/Braidplane/braidplane-core/connector/bigquery/client"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	testfakes "github.com/Braidplane/braidplane-core/pkg/testutil/fakes"
	"github.com/Braidplane/braidplane-core/postgres"
	authstore "github.com/Braidplane/braidplane-core/postgres/authorization"
	"github.com/Braidplane/braidplane-core/postgres/mcpauth"
	"github.com/Braidplane/braidplane-core/postgres/proofreceipts"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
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
	const issuer, resource, client, redirect = "https://issuer.example.test/oauth", "https://api.example.test/mcp", "proof", "https://client.example.test/callback"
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
	server := transport.NewServer(nil, nil, nil, nil, policy, nil, &testfakes.AdmissionService{}, nil,
		nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
		nil, nil, compiler, nil, compiler, nil, nil, nil, "", "", false, false, nil)
	authenticate, err := transport.NewMCPDelegatedOperationAuth(tokens)
	require.NoError(t, err)
	app := fiber.New(fiber.Config{ErrorHandler: apierror.Middleware()})
	api.RegisterHandlersWithOptions(app, server, api.FiberServerOptions{HandlerMiddlewares: []api.HandlerMiddlewareFunc{transport.RequireMappedOperation, authenticate}})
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
	repo := proofreceipts.New()
	resolver := &syntheticProofGitAuth{}
	poolConfig := f.pool.Config()
	poolConfig.MaxConns = 1
	publicationPool, err := pgxpool.NewWithConfig(t.Context(), poolConfig)
	require.NoError(t, err)
	t.Cleanup(publicationPool.Close)
	status, err := proofstatussvc.New(postgres.NewTransactionManager(publicationPool), repo, postgres.NewSessionLocker(publicationPool), resolver, compiler, services.publication, true, "https://braidplane.example.test",
		func(context.Context, repostore.Provider, string, []string) (gitprovider.ProofCheckClient, error) {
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
		require.Equal(t, jobs.DelegatedPipelineGitQueue, row.Queue)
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
	request(t, org, issue(t, mcpauthsvc.ConsentReadOnly), http.StatusForbidden)
	token := issue(t, mcpauthsvc.ConsentReadWrite)
	request(t, "other-tenant", token, http.StatusUnauthorized)
	receipt := request(t, org, token, http.StatusOK)
	require.Equal(t, receipt.Id, request(t, org, token, http.StatusOK).Id)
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
	require.Equal(t, 2, resolver.calls)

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
	require.Equal(t, 2, resolver.calls, "tampered and expired jobs cannot resolve credentials")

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

type syntheticProofGitAuth struct{ calls int }

func (s *syntheticProofGitAuth) ResolveGitAuth(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.GitDataSourceAuth, error) {
	s.calls++
	return &datasourcessvc.GitDataSourceAuth{Provider: "github", RepoURL: "https://github.com/fixture/pipelines"}, nil
}

type syntheticProofPublisher struct {
	gitprovider.ProposalReader
	head         string
	checks       []gitprovider.ProofCheck
	beforeReturn func(context.Context) error
}

func (s *syntheticProofPublisher) GetProposal(ctx context.Context, req gitprovider.ProposalGetRequest) (*gitprovider.ProposalRef, error) {
	proposal := &gitprovider.ProposalRef{State: gitprovider.ProposalStateOpen, RepositoryID: "42", HeadSHA: s.head, ID: req.ProposalID}
	if s.beforeReturn != nil {
		return proposal, s.beforeReturn(ctx)
	}
	return proposal, nil
}

func (s *syntheticProofPublisher) PublishProofCheck(_ context.Context, check gitprovider.ProofCheck) error {
	s.checks = append(s.checks, check)
	return nil
}

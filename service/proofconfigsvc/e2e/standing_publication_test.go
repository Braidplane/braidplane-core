package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider/github"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider/gitlab"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/proofcandidates"
	"github.com/Braidplane/braidplane-core/postgres/proofconfig"
	"github.com/Braidplane/braidplane-core/postgres/proofreceipts"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/proofconfigsvc"
	"github.com/Braidplane/braidplane-core/service/proofreceiptsvc"
	"github.com/Braidplane/braidplane-core/service/proofstatussvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	"github.com/Braidplane/braidplane-core/service/worker/producer"
)

func TestStandingProofPublicationChecksConsentBeforeProviderWrite(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL for retained Proof authority")
	}
	for _, provider := range []repostore.Provider{repostore.ProviderGitHub, repostore.ProviderGitLab} {
		t.Run(string(provider), func(t *testing.T) { checkStandingProofPublication(t, provider) })
	}
}

func checkStandingProofPublication(t *testing.T, provider repostore.Provider) {
	t.Helper()
	org, user := slug.Slug("proof-standing-publication-"+string(provider)), slug.Slug("proof-standing-publisher-"+string(provider))
	source := slug.Slug(provider)
	const issuer, audience = "https://core.example.test", "https://core.example.test/api/mcp"
	ctx := t.Context()
	pool := e2edb.OpenPostgresPool(t, "standing Proof publication")
	txm := postgres.NewTransactionManager(pool)
	repo := proofreceipts.New()
	scope := authorization.DelegationScopeKey(authorization.SourceDelegatedUser, authorization.OperationEnableDataSourceProof)
	publishScope := authorization.DelegationScopeKey(authorization.SourceDelegatedUser, authorization.OperationPublishStandingProofChecks)
	scopes := []string{scope, publishScope}
	if provider == repostore.ProviderGitLab {
		scopes = append(scopes, authorization.DelegationScopeKey(authorization.SourceDelegatedUser, authorization.OperationSetupGitLabProofWebhook))
	}
	configuration, err := proofconfigsvc.New(txm, proofconfig.New(), standingPublicationSources{}, eventtest.NewProducer(nil))
	require.NoError(t, err)
	var grantID, mappingID int64
	var summary model.ProofReceipt
	err = txm.RunInTx(postgres.WithConsistentSnapshot(ctx), func(ctx context.Context, tx postgres.DBTX) error {
		installation := seedStandingProofTarget(t, ctx, tx, org, string(provider))
		principal := authorization.DelegatedPrincipal{Organization: org, User: user}
		var memberID int32
		var hash string
		grantID, memberID, hash = seedStandingProofGrant(t, ctx, tx, org, user, issuer, audience, scope, publishScope)
		_, err := tx.Exec(ctx, `UPDATE mcp_oauth_grants SET operation_scope_keys=$1 WHERE grant_id=$2`, scopes, grantID)
		require.NoError(t, err)
		principal.PrincipalID = fmt.Sprintf("member:%d", memberID)
		admission := authorization.WithDelegatedPrincipal(ctx, principal, scopes, func(context.Context, postgres.DBTX) error { return nil })
		admission = authorization.WithDelegatedCredential(admission, grantID, issuer, audience, hash)
		require.NoError(t, configuration.EnableRetained(admission, org, source, principal.EventActor(), proofconfigsvc.Settings{
			Enabled: true, PublishChecks: true, ExpectedRepositoryID: "42", Targets: []proofconfigsvc.Target{{
				Project: "data", Environment: "staging", Ref: "refs/heads/main", Path: "pipelines/acme.pipeline.yaml", CompareDeployed: true,
			}},
		}, proofconfigsvc.ActivationProviders{GitHub: true, GitLab: true, PublishChecks: true}))
		candidates := proofcandidates.New()
		mappings, err := candidates.ResolveWebhookMappings(ctx, tx, proofcandidates.WebhookMappingLookup{
			Provider: string(provider), ProviderConnectionID: installation, RepositoryID: "42", TargetRef: "refs/heads/main",
		})
		require.NoError(t, err)
		require.Len(t, mappings, 1)
		mappingID = mappings[0].ID
		admitted := proofcandidates.WithAdmittedMapping(ctx, org, mappingID, nil)
		candidate, err := candidates.Create(admitted, tx, org, proofCandidate(mappingID, slug.Slug("standing-"+string(provider)+"-candidate")))
		require.NoError(t, err)
		target, err := repo.FindCandidateTarget(admitted, tx, org, candidate.Slug)
		require.NoError(t, err)
		summary = createStandingPublicationReceipt(t, ctx, tx, repo, target)
		return nil
	})
	require.NoError(t, err)

	var loseConsentOnList atomic.Bool
	var proposalReads, checkReads, checkWrites atomic.Int32
	head := summary.Candidate.HeadSHA
	providerServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "Bearer synthetic-standing-token", r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/json")
		switch r.Method + " " + r.URL.Path {
		case "GET /repos/proof-test/data/pulls/7":
			proposalReads.Add(1)
			assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{
				"number": 7, "state": "open", "head": map[string]any{"sha": head},
				"base": map[string]any{"ref": "main", "repo": map[string]any{"id": 42}},
			}))
		case "GET /api/v4/projects/42/merge_requests/7":
			proposalReads.Add(1)
			assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{
				"iid": 7, "state": "opened", "sha": head, "source_project_id": 42, "target_project_id": 42, "target_branch": "main",
			}))
		case "GET /api/v4/user":
			_, _ = io.WriteString(w, `{"id":82}`)
		case "GET /repos/proof-test/data/commits/" + head + "/check-runs", "GET /api/v4/projects/42/merge_requests/7/notes":
			checkReads.Add(1)
			if loseConsentOnList.Load() {
				_, err := pool.Exec(r.Context(), `UPDATE mcp_oauth_grants SET operation_scope_keys=array_remove(operation_scope_keys,$1) WHERE grant_id=$2`, publishScope, grantID)
				assert.NoError(t, err)
			}
			if provider == repostore.ProviderGitLab {
				_, _ = io.WriteString(w, `[]`)
			} else {
				_, _ = io.WriteString(w, `{"total_count":0,"check_runs":[]}`)
			}
		case "POST /repos/proof-test/data/check-runs":
			checkWrites.Add(1)
			var payload map[string]any
			if !assert.NoError(t, json.NewDecoder(r.Body).Decode(&payload)) {
				return
			}
			assert.Equal(t, head, payload["head_sha"])
			assert.True(t, strings.HasSuffix(fmt.Sprint(payload["external_id"]), "-standing"))
			assert.NotContains(t, payload, "actions")
			w.WriteHeader(http.StatusCreated)
			assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"id": 99, "head_sha": head, "external_id": payload["external_id"], "app": map[string]any{"id": 82}}))
		case "POST /api/v4/projects/42/merge_requests/7/notes":
			checkWrites.Add(1)
			var payload map[string]string
			if !assert.NoError(t, json.NewDecoder(r.Body).Decode(&payload)) {
				return
			}
			assert.Contains(t, payload["body"], "-standing:"+head+" -->")
			assert.Contains(t, payload["body"], "Informational Proof")
			w.WriteHeader(http.StatusCreated)
			assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"id": 99, "body": payload["body"], "author": map[string]any{"id": 82}}))
		default:
			t.Errorf("unexpected provider request %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(providerServer.Close)

	binding, err := postgres.InRead(ctx, txm, func(ctx context.Context, db postgres.DBTX) (proofreceipts.PublicationProvider, error) {
		return proofreceipts.FindStandingPublicationProvider(ctx, db, org, summary.ID, mappingID)
	})
	require.NoError(t, err)
	queueClient, err := queue.NewEnqueueOnly(pool)
	require.NoError(t, err)
	publication, err := producer.NewProofPublicationProducer(queue.NewEnqueuer(queueClient))
	require.NoError(t, err)
	status, err := proofstatussvc.New(txm, repo, postgres.NewSessionLocker(pool), standingPublicationAuth{digest: binding.Binding.ConfigDigest, provider: provider, baseURL: providerServer.URL},
		standingReceiptReader{txm, repo}, publication, true, true, "https://core.example.test",
		func(context.Context, repostore.Provider, string, []string) (gitprovider.ProofCheckClient, error) {
			t.Error("standing publication must not use a native publisher")
			return nil, authorization.ErrQueuedDelegationDenied
		}, func(ctx context.Context, config gitprovider.Config, credentials gitprovider.Credentials, ref gitprovider.RepositoryRef) (gitprovider.ProofCheckClient, error) {
			config.AllowPlaintext, config.AllowPrivateHosts = true, true
			if provider == repostore.ProviderGitLab {
				return gitlab.NewOAuth(ctx, config, credentials, ref)
			}
			config.BaseURL = providerServer.URL
			return github.New(ctx, config, credentials, ref)
		})
	require.NoError(t, err)
	require.ErrorIs(t, status.PublishStanding(ctx, summary, mappingID), authorization.ErrQueuedDelegationDenied)
	require.NoError(t, status.PublishStanding(proofcandidates.WithAdmittedMapping(ctx, org, mappingID, nil), summary, mappingID))
	job := &river.Job[jobs.ProofPublicationArgs]{JobRow: &rivertype.JobRow{}}
	var raw []byte
	require.NoError(t, pool.QueryRow(ctx, `SELECT id, queue, args FROM river_job WHERE kind='proof_publication' AND args->>'organization'=$1 AND args->>'receipt'=$2`, org, summary.ID).Scan(&job.ID, &job.Queue, &raw))
	require.NoError(t, json.Unmarshal(raw, &job.Args))
	require.Equal(t, jobs.StandingProofPublicationQueue, job.Queue)
	require.Equal(t, mappingID, job.Args.StandingMappingID)
	worker, err := consumer.NewProofPublicationWorker(status, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	var canceled *river.JobCancelError
	job.Args.StandingMappingID++
	require.ErrorAs(t, worker.Work(ctx, job), &canceled)
	require.Zero(t, proposalReads.Load())
	job.Args.StandingMappingID = mappingID

	loseConsentOnList.Store(true)
	require.ErrorAs(t, worker.Work(ctx, job), &canceled)
	require.Equal(t, int32(1), proposalReads.Load())
	require.Equal(t, int32(1), checkReads.Load())
	require.Zero(t, checkWrites.Load(), "revocation after the provider read must prevent creation")

	_, err = pool.Exec(ctx, `UPDATE mcp_oauth_grants SET operation_scope_keys=array_append(operation_scope_keys,$1) WHERE grant_id=$2`, publishScope, grantID)
	require.NoError(t, err)
	loseConsentOnList.Store(false)
	var refresh *river.JobSnoozeError
	require.ErrorAs(t, worker.Work(ctx, job), &refresh)
	require.Equal(t, int32(1), checkWrites.Load())

	_, err = pool.Exec(ctx, `UPDATE mcp_oauth_grants SET revoked_at=now() WHERE grant_id=$1`, grantID)
	require.NoError(t, err)
	require.ErrorAs(t, worker.Work(ctx, job), &canceled)
	wantProposalReads := int32(2)
	if provider == repostore.ProviderGitLab {
		wantProposalReads++ // GitLab rereads the merge request after listing notes.
	}
	require.Equal(t, wantProposalReads, proposalReads.Load())
	require.Equal(t, int32(2), checkReads.Load())
	require.Equal(t, int32(1), checkWrites.Load())
	published, err := status.Refresh(ctx, org, "data", "staging", summary.ID)
	require.NoError(t, err)
	require.False(t, published, "native publication cannot resume after origin revocation")
}

func createStandingPublicationReceipt(t *testing.T, ctx context.Context, db postgres.DBTX, repo proofreceipts.Repository, target *proofreceipts.CandidateTarget) model.ProofReceipt {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Microsecond)
	fingerprint := target.SpecHash
	level := model.ProofEvidenceLevelStatic
	receipt, err := model.NewProofReceipt(model.ProofReceipt{
		SchemaVersion: model.ProofReceiptSchemaVersion, ID: "synthetic-standing-receipt", CreatedAt: now, RetainUntil: now.Add(time.Hour),
		Candidate: model.ProofCandidateIdentity{
			OrganizationSlug: target.OrganizationSlug, ProjectSlug: target.ProjectSlug, EnvironmentSlug: target.EnvironmentSlug,
			ProviderConnectionSlug: target.ProviderConnectionSlug, RepositoryID: target.RepositoryID, ChangeRequestID: target.ChangeRequestID,
			HeadSHA: target.HeadSHA, TargetRef: target.TargetRef, PipelinePath: target.PipelinePath, SpecHash: fingerprint,
			BindingFingerprint: fingerprint, CapabilityFingerprint: fingerprint, CompilerVersion: proofreceiptsvc.CompilerVersion, PolicyVersion: proofreceiptsvc.PolicyVersion,
		},
		Claims: []model.ProofClaim{{
			Identity:    model.ProofClaimIdentity{Family: model.ProofClaimFamilySourceIdentity, PipelineVersionHash: fingerprint, SemanticPath: "/steps/extract/source"},
			Description: "synthetic standing claim", RequiredEvidenceLevel: level, ActualEvidenceLevel: &level, ObservedAt: &now,
			Verdict: model.ProofVerdictPassed, Evidence: []model.ProofEvidenceReference{{Kind: model.ProofEvidenceReferenceKindValidation, Digest: fingerprint}},
		}},
	}, strings.Clone)
	require.NoError(t, err)
	evidence, err := repo.CreateEvidence(ctx, db, target, proofreceipts.EvidenceParams{
		Kind: "validation", Digest: fingerprint, SourceIdentifier: target.CandidateSlug.String(), BindingFingerprint: fingerprint, CapabilityFingerprint: fingerprint, ObservedAt: now,
	})
	require.NoError(t, err)
	_, err = repo.Create(ctx, db, target, proofreceipts.CreateReceiptParams{EvidenceID: evidence.ID, ReceiptKey: fingerprint, Receipt: receipt})
	require.NoError(t, err)
	return receipt
}

type standingPublicationSources struct{ repositories }

func (standingPublicationSources) EnsureDelegatedProofWebhook(context.Context, slug.Slug, slug.Slug, string) error {
	return nil
}

type standingPublicationAuth struct {
	digest, baseURL string
	provider        repostore.Provider
}

func (standingPublicationAuth) ResolveGitAuth(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.GitDataSourceAuth, error) {
	return nil, authorization.ErrQueuedDelegationDenied
}

func (a standingPublicationAuth) ResolveGitExecutionAuth(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.GitExecutionAuth, error) {
	access := &datasourcessvc.GitProviderAPIAccess{RepositoryPath: "proof-test/data", GitHubAppID: 82, ExpiresAt: time.Now().Add(time.Hour)}
	kind := model.DataSourceTypeGithub
	if a.provider == repostore.ProviderGitLab {
		kind = model.DataSourceTypeGitlab
		access = &datasourcessvc.GitProviderAPIAccess{RepositoryPath: "42", APIBaseURL: a.baseURL, OAuth: true, ExpiresAt: time.Now().Add(time.Hour)}
	}
	return &datasourcessvc.GitExecutionAuth{
		GitConfigurationHash: a.digest, GitDataSourceSlug: string(a.provider), DataSourceType: kind,
		CredentialsJSON: []byte(`{"auth_type":"https","token":"synthetic-standing-token"}`), ProviderAPI: access,
	}, nil
}

type standingReceiptReader struct {
	txm  postgres.TransactionManager
	repo proofreceipts.FullRepository
}

func (r standingReceiptReader) Get(ctx context.Context, org, project, environment, receipt slug.Slug) (*proofreceiptsvc.ReceiptDetail, error) {
	return postgres.InRead(ctx, r.txm, func(ctx context.Context, db postgres.DBTX) (*proofreceiptsvc.ReceiptDetail, error) {
		stored, err := r.repo.FindBySlug(ctx, db, org, project, environment, receipt)
		if err != nil {
			return nil, err
		}
		return &proofreceiptsvc.ReceiptDetail{Receipt: stored.Value}, nil
	})
}

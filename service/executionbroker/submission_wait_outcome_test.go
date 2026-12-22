package executionbroker

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gofiber/fiber/v3"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/executiondelivery"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	"github.com/Braidplane/braidplane-core/pkg/metrics"
	pipepayload "github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	transformsql "github.com/Braidplane/braidplane-core/pkg/pipeline/transform/sql"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	requestrepo "github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

func newSubmissionRecorder(t *testing.T) (*Broker, *fakeRequestRepo, *recordingDispatcher) {
	t.Helper()
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	repo := &fakeRequestRepo{}
	dispatch := &recordingDispatcher{}
	return &Broker{admission: testutil.FakeOperationAdmission{}, txm: fakeTXM{}, repo: repo, cipher: cipher, dispatcher: dispatch, requestTimeout: 3 * time.Second}, repo, dispatch
}

type cancelledWaitJournal struct {
	*fakeRequestRepo
	cancelledID      uuid.UUID
	cancelContextErr error
}

func (j *cancelledWaitJournal) Cancel(ctx context.Context, db postgres.DBTX, id uuid.UUID) (bool, error) {
	j.cancelledID, j.cancelContextErr = id, ctx.Err()
	return j.fakeRequestRepo.Cancel(ctx, db, id)
}

func TestBrokerWaitRecordsCancellationAfterDispatch(t *testing.T) { // Process meter is global.
	for _, tc := range []struct {
		kind    string
		payload any
		queued  bool
		outcome string
		want    error
	}{
		{kindQuery, queriessvc.ConnectorExecutionRequest{}, true, "cancelled", context.Canceled},
		{kindQuery, queriessvc.ConnectorExecutionRequest{}, false, "ambiguous", ErrAmbiguousExecution},
		{kindGitLabDraft, pipelinegit.RemoteProposalRequest{}, false, "ambiguous", gitprovider.ErrProposalWriteUncertain},
	} {
		t.Run(tc.kind+"_"+tc.outcome, func(t *testing.T) {
			meter, err := metrics.New(metrics.Config{Enabled: true, Path: "/metrics", ServiceName: "executor", Environment: "test"})
			require.NoError(t, err)
			t.Cleanup(metrics.SetProcessMeter(meter))
			b, repo, dispatch := newSubmissionRecorder(t)
			journal := &cancelledWaitJournal{fakeRequestRepo: repo}
			b.repo = journal
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			repo.cancelBeforeExecution = tc.queued
			repo.findHook = func(context.Context) error { cancel(); return context.Canceled }
			response, err := b.submitAndWait(ctx, "acme", tc.kind, tc.payload)
			require.ErrorIs(t, err, tc.want)
			require.Zero(t, response)
			require.EqualValues(t, 1, dispatch.calls.Load())
			require.NotEqual(t, uuid.Nil, repo.created.ID)
			require.Equal(t, repo.created.ID, dispatch.requestID)
			require.EqualValues(t, 1, repo.cancelCalls.Load())
			require.Equal(t, dispatch.requestID, journal.cancelledID)
			require.NoError(t, journal.cancelContextErr)
			app := fiber.New()
			meter.RegisterRoutes(app)
			res, err := app.Test(httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, res.Body.Close()) })
			body, err := io.ReadAll(res.Body)
			require.NoError(t, err)
			require.Contains(t, string(body), fmt.Sprintf(`braidplane_execution_broker_total{deployment_environment="test",execution_kind="%s",outcome="%s",service_name="executor"} 1`+"\n", tc.kind, tc.outcome))
		})
	}
}

type uncertainSubmissionCommit struct{ fakeTXM }

func (uncertainSubmissionCommit) RunInTx(ctx context.Context, fn func(context.Context, postgres.DBTX) error) error {
	if err := fn(ctx, nil); err != nil {
		return err
	}
	return xerror.Wrapf("commit acknowledgement lost")
}

func TestBrokerSubmissionGuardedProposalCommitIsUncertain(t *testing.T) {
	t.Parallel()
	b, repo, dispatch := newSubmissionRecorder(t)
	b.txm = uncertainSubmissionCommit{}
	_, err := b.submitAndWait(t.Context(), "acme", kindGitLabDraft, pipelinegit.RemoteProposalRequest{})
	require.ErrorIs(t, err, gitprovider.ErrProposalWriteUncertain)
	require.EqualValues(t, 1, dispatch.calls.Load())
	require.Equal(t, repo.created.ID, dispatch.requestID)
	require.Zero(t, repo.cancelCalls.Load())
}

func TestBrokerSubmissionRejectsUnboundAuthorityBeforeDispatch(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		kind    string
		payload any
		want    error
	}{
		{kindDelegatedSchema, datasourcessvc.SchemaIntrospectionRequest{}, authorization.ErrQueuedAuthorityLost},
		{kindDelegatedSavedQuery, queriessvc.ConnectorExecutionRequest{}, authorization.ErrQueuedAuthorityLost},
		{kindReviewedBackendBootstrap, pipelinegit.RemoteRepositoryRequest{}, pipelinegit.ErrReviewedBackendExecutionStale},
		{kindReviewedBackendSnapshot, pipelinegit.RemoteSourceRequest{}, pipelinegit.ErrReviewedBackendExecutionStale},
		{kindDelegatedProjectGitSource, pipelinegit.RemoteSourceRequest{}, authorization.ErrQueuedDelegationDenied},
		{kindDelegatedProjectGitCleanup, pipelinegit.RemoteProjectGitCleanupRequest{}, authorization.ErrQueuedAuthorityLost},
		{kindDelegatedGitBranchList, datasourcessvc.GitBranchRequest{}, authorization.ErrQueuedAuthorityLost},
		{kindDelegatedPipelineConnector, queriessvc.ConnectorExecutionRequest{}, authorization.ErrQueuedAuthorityLost},
		{kindDelegatedProposalRefresh, pipelinegit.RemoteProposalRefreshRequest{}, authorization.ErrQueuedAuthorityLost},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			b, repo, dispatch := newSubmissionRecorder(t)
			_, err := b.submitAndWait(t.Context(), "acme", tc.kind, tc.payload)
			require.ErrorIs(t, err, tc.want)
			require.NotEqual(t, uuid.Nil, repo.created.ID)
			require.Zero(t, dispatch.calls.Load())
			require.Zero(t, repo.cancelCalls.Load())
		})
	}
}

func TestBrokerSubmissionFailsBeforeEnqueue(t *testing.T) {
	t.Parallel()
	b, repo, dispatch := newSubmissionRecorder(t)
	_, err := b.submitAndWait(t.Context(), "acme", kindQuery, queriessvc.ConnectorExecutionRequest{DataSourceSlug: "source"})
	require.ErrorContains(t, err, "admission limits must be positive")
	failure := xerror.Wrapf("key unavailable")
	b.cipher = refusedEnvelopeEncryption{b.cipher, failure}
	_, err = b.submitAndWait(t.Context(), "acme", kindTransform, struct{}{})
	require.ErrorIs(t, err, failure)
	require.Zero(t, repo.created)
	require.Zero(t, dispatch.calls.Load())
}

func TestBrokerWaitRejectsInvalidRuntimeResultWithoutRedispatch(t *testing.T) {
	t.Parallel()
	const limits = `{"limits":{"MaxResponseBytes":16}}`
	for _, tc := range []struct {
		name, kind, request string
		runtime             executionResultRuntimePayload
		detail              string
	}{
		{"lost request", kindQuery, "", executionResultRuntimePayload{}, "decrypt execution request limits"},
		{"malformed request", kindQuery, "[", executionResultRuntimePayload{}, "decode execution request limits"},
		{"missing budget", kindQuery, "{}", executionResultRuntimePayload{}, "byte limit must be positive"},
		{"non query", kindTransform, "{}", executionResultRuntimePayload{}, "byte limit is required"},
		{"empty attachment", kindQuery, limits, executionResultRuntimePayload{}, "no bytes to restore"},
		{"wrong Mongo result", kindQuery, limits, executionResultRuntimePayload{MongoCursor: "cursor"}, "collection change result"},
		{"wrong Workspace result", kindQuery, limits, executionResultRuntimePayload{WorkspaceVersion: "version"}, "Workspace version"},
		{"wrong Git result", kindQuery, limits, executionResultRuntimePayload{GitBranchCursor: "branch"}, "Git checkpoint"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, repo, dispatch := newSubmissionRecorder(t)
			data, err := json.Marshal(encryptedResponse{Result: result.NewHTTPResult(&result.HTTPResult{}, 0, nil), ResultRuntime: &tc.runtime})
			require.NoError(t, err)
			repo.request = requestrepo.Request{Kind: tc.kind, State: requestrepo.StateSucceeded, ResultCiphertext: mustEncrypt(t, b.cipher, data)}
			if tc.request != "" {
				repo.request.RequestCiphertext = mustEncrypt(t, b.cipher, []byte(tc.request))
			}
			response, err := b.submitAndWait(t.Context(), "acme", tc.kind, queriessvc.ConnectorExecutionRequest{})
			require.ErrorContains(t, err, tc.detail)
			require.Zero(t, response)
			require.EqualValues(t, 1, dispatch.calls.Load())
			require.Zero(t, repo.cancelCalls.Load())
		})
	}
}

func TestBrokerWaitRejectsMissingWorkerOutput(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		kind, detail string
		invoke       func(*Broker) error
	}{
		{kindGitBranchList, "no Git branches", func(b *Broker) error {
			_, err := b.ListGitBranches(t.Context(), datasourcessvc.GitBranchRequest{})
			return err
		}},
		{kindGitSource, "no Git source snapshot", func(b *Broker) error {
			_, err := b.ExecuteGitSourceSnapshot(t.Context(), pipelinegit.RemoteSourceRequest{})
			return err
		}},
		{kindGitProposal, "no proposal result", func(b *Broker) error {
			_, err := b.ExecuteGitProposal(t.Context(), pipelinegit.RemoteProposalRequest{})
			return err
		}},
		{kindGitProposalRefresh, "no proposal refresh result", func(b *Broker) error {
			_, err := b.ExecuteGitProposalRefresh(t.Context(), pipelinegit.RemoteProposalRefreshRequest{})
			return err
		}},
		{kindGitRepository, "no repository result", func(b *Broker) error {
			_, err := b.ExecuteGitRepository(t.Context(), pipelinegit.RemoteRepositoryRequest{Action: pipelinegit.RepositoryActionBootstrap})
			return err
		}},
		{kindTransform, "no transform output", func(b *Broker) error {
			_, err := b.ExecuteTransform(t.Context(), pipelineruntime.TransformExecutionRequest{})
			return err
		}},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			b, repo, dispatch := newSubmissionRecorder(t)
			repo.request = requestrepo.Request{Kind: tc.kind, State: requestrepo.StateSucceeded, ResultCiphertext: mustEncrypt(t, b.cipher, []byte("{}"))}
			require.ErrorContains(t, tc.invoke(b), tc.detail)
			require.Equal(t, tc.kind, repo.created.Kind)
			require.EqualValues(t, 1, dispatch.calls.Load())
			require.Zero(t, repo.cancelCalls.Load())
		})
	}
}

func TestBrokerWaitMissingGuardedProposalIsUncertain(t *testing.T) {
	t.Parallel()
	b, repo, dispatch := newSubmissionRecorder(t)
	repo.request = requestrepo.Request{Kind: kindGitLabDraft, State: requestrepo.StateSucceeded, ResultCiphertext: mustEncrypt(t, b.cipher, []byte("{}"))}
	request := pipelinegit.RemoteProposalRequest{}
	request.Operation.Authority.AuthoritySource = model.PipelineProposalAuthoritySourceGitLabOAuth
	request.Operation.Authority.PublicationMode = model.PipelineProposalModeOrganizationService
	request.Auth.GitCredentialRevision = "2026-01-01T00:00:00Z"
	proposal, err := b.ExecuteGitProposal(t.Context(), request)
	require.ErrorIs(t, err, gitprovider.ErrProposalWriteUncertain)
	require.Nil(t, proposal)
	require.Equal(t, kindGitLabDraft, repo.created.Kind)
	require.EqualValues(t, 1, dispatch.calls.Load())
	require.Zero(t, repo.cancelCalls.Load())
}

func TestBrokerSubmissionRequiresConnectorAvailabilityAndAudit(t *testing.T) {
	t.Parallel()
	b, repo, dispatch := newSubmissionRecorder(t)
	b.registry = &connector.Registry{}
	err := b.TestConnection(t.Context(), datasourcessvc.ConnectionTestRequest{DataSourceType: model.DataSourceTypePostgres})
	require.ErrorIs(t, err, connector.ErrConnectorUnavailable)
	require.True(t, executiondelivery.IsNotExecuted(err))
	_, err = b.IntrospectSchema(t.Context(), datasourcessvc.SchemaIntrospectionRequest{DataSourceType: model.DataSourceTypePostgres})
	require.ErrorIs(t, err, connector.ErrConnectorUnavailable)
	require.True(t, executiondelivery.IsNotExecuted(err))
	require.Zero(t, repo.created)
	b.registry = nil
	err = b.TestConnection(t.Context(), datasourcessvc.ConnectionTestRequest{OrganizationSlug: "acme", DataSourceSlug: "warehouse", CredentialsJSON: []byte("{}")})
	require.ErrorIs(t, err, credentialssvc.ErrCredentialAuditUnavailable)
	require.True(t, executiondelivery.IsNotExecuted(err))
	require.Equal(t, kindConnectionTest, repo.created.Kind)
	require.Zero(t, dispatch.calls.Load())
}

func TestBrokerSubmissionChecksWorkerAuthorityBeforeEnqueue(t *testing.T) {
	t.Parallel()
	b, repo, dispatch := newSubmissionRecorder(t)
	ctx := authorization.WithQueuedPublication(t.Context(), authorization.QueuedPublication{JobID: 7})
	_, err := b.ExecuteConnector(ctx, queriessvc.ConnectorExecutionRequest{})
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	revoked := xerror.Wrapf("job revoked")
	ctx = providercall.WithCheck(ctx, func(context.Context) error { return revoked })
	_, err = b.ExecuteConnector(ctx, queriessvc.ConnectorExecutionRequest{})
	require.ErrorIs(t, err, revoked)
	_, err = b.ExecuteConnector(t.Context(), queriessvc.ConnectorExecutionRequest{QueuedSource: &queriessvc.QueuedConnectorSource{JobID: 7}})
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	_, err = b.IntrospectSchema(t.Context(), datasourcessvc.SchemaIntrospectionRequest{StandingPreflight: true})
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	schema := datasourcessvc.SchemaIntrospectionRequest{DelegatedJobID: 7}
	_, err = b.IntrospectSchema(ctx, schema)
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	_, err = b.IntrospectSchema(authorization.WithQueuedJobID(ctx, 7), schema)
	require.ErrorIs(t, err, revoked)
	require.Zero(t, repo.created)
	require.Zero(t, dispatch.calls.Load())
}

func TestBrokerSubmissionRejectsInconsistentGitAuthority(t *testing.T) {
	t.Parallel()
	b, repo, dispatch := newSubmissionRecorder(t)
	for _, op := range []pipelinegit.ProposalOperation{
		{Authority: model.PipelineProposalAuthorityPayload{AuthoritySource: model.PipelineProposalAuthoritySourceGitLabOAuth}},
		{DelegatedGitJobID: 1, DelegatedGitHubJobID: 1},
		{DelegatedGitHubJobID: 1, CreateOnly: true},
	} {
		_, err := b.ExecuteGitProposal(t.Context(), pipelinegit.RemoteProposalRequest{Operation: op})
		require.ErrorIs(t, err, pipelinegit.ErrProposalAuthorityInvalid)
	}
	_, err := b.ExecuteGitSourceSnapshot(t.Context(), pipelinegit.RemoteSourceRequest{Reviewed: &pipelinegit.ReviewedBackendExecution{}, Delegated: &datasourcessvc.DelegatedGitProjectSource{}})
	require.ErrorIs(t, err, pipelinegit.ErrReviewedBackendExecutionStale)
	_, err = b.ExecuteGitRepository(t.Context(), pipelinegit.RemoteRepositoryRequest{Reviewed: &pipelinegit.ReviewedBackendExecution{}, Action: "unknown"})
	require.ErrorIs(t, err, pipelinegit.ErrReviewedBackendExecutionStale)
	refresh := pipelinegit.RemoteProposalRefreshRequest{}
	refresh.Operation.DelegatedJobID = 7
	_, err = b.ExecuteGitProposalRefresh(t.Context(), refresh)
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	refresh.Auth.ProviderAPI = &datasourcessvc.GitProviderAPIAccess{}
	revoked := xerror.Wrapf("revoked before refresh")
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return revoked })
	_, err = b.ExecuteGitProposalRefresh(ctx, refresh)
	require.ErrorIs(t, err, revoked)
	require.Zero(t, repo.created)
	require.Zero(t, dispatch.calls.Load())
}

type refusedSourceBinding struct {
	*fakeRequestRepo
	failure error
}

func (r refusedSourceBinding) BindSource(context.Context, postgres.DBTX, uuid.UUID, string, slug.Slug) error {
	return r.failure
}

func (r refusedSourceBinding) BindProposal(context.Context, postgres.DBTX, uuid.UUID, slug.Slug, slug.Slug, slug.Slug, string, model.PipelineProposalAuthorityPayload, string) (bool, error) {
	return false, r.failure
}

func TestBrokerSubmissionStopsOnBindingFailure(t *testing.T) {
	t.Parallel()
	b, repo, dispatch := newSubmissionRecorder(t)
	failure := xerror.Wrapf("source removed")
	b.repo = refusedSourceBinding{repo, failure}
	_, err := b.ExecuteGitProposal(t.Context(), pipelinegit.RemoteProposalRequest{})
	require.ErrorIs(t, err, failure)
	err = b.TestConnection(t.Context(), datasourcessvc.ConnectionTestRequest{DataSourceSlug: "warehouse"})
	require.ErrorIs(t, err, failure)
	require.Zero(t, dispatch.calls.Load())
	require.Zero(t, repo.cancelCalls.Load())
}

func TestBrokerWaitReturnsTerminalWorkerFailureWithoutCancellation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		kind, code string
		payload    any
		want       error
	}{
		{kindTransform, "transform_interrupted", pipelineruntime.TransformExecutionRequest{}, transformsql.ErrExecutionBudgetInterrupted},
		{kindPrepareS3Write, errorCodeSinkPreparationFailed, queriessvc.ConnectorExecutionRequest{DataSourceType: model.DataSourceTypeS3, SinkExecution: true}, writegate.ErrPreparationFailed},
	} {
		t.Run(tc.code, func(t *testing.T) {
			b, repo, dispatch := newSubmissionRecorder(t)
			plain, err := json.Marshal(encryptedResponse{ErrorCode: tc.code})
			require.NoError(t, err)
			repo.request = requestrepo.Request{Kind: tc.kind, State: requestrepo.StateFailed, ResultCiphertext: mustEncrypt(t, b.cipher, plain)}
			_, err = b.submitAndWait(t.Context(), "acme", tc.kind, tc.payload)
			require.ErrorIs(t, err, tc.want)
			require.EqualValues(t, 1, dispatch.calls.Load())
			require.Zero(t, repo.cancelCalls.Load())
		})
	}
}

func TestBrokerWaitRestoresTransformOutputOnce(t *testing.T) {
	t.Parallel()
	b, repo, dispatch := newSubmissionRecorder(t)
	output := &pipepayload.Output{RowCount: 1, ColumnNames: []string{"city"}, Rows: []map[string]any{{"city": "Warsaw"}}}
	plain, err := json.Marshal(encryptedResponse{TransformOutput: output})
	require.NoError(t, err)
	repo.request = requestrepo.Request{Kind: kindTransform, State: requestrepo.StateSucceeded, ResultCiphertext: mustEncrypt(t, b.cipher, plain)}
	got, err := b.ExecuteTransform(t.Context(), pipelineruntime.TransformExecutionRequest{OrganizationSlug: "acme"})
	require.NoError(t, err)
	require.Equal(t, output, got)
	require.EqualValues(t, 1, dispatch.calls.Load())
	require.Zero(t, repo.cancelCalls.Load())
}

func TestBrokerWaitRestoresBootstrappedRepositoryOnce(t *testing.T) {
	t.Parallel()
	b, repo, dispatch := newSubmissionRecorder(t)
	output := &pipelinegit.RepositoryBootstrapResult{Owner: "acme", Repository: "pipelines", DefaultBranch: "main"}
	plain, err := json.Marshal(encryptedResponse{RepositoryResult: output})
	require.NoError(t, err)
	repo.request = requestrepo.Request{Kind: kindGitRepository, State: requestrepo.StateSucceeded, ResultCiphertext: mustEncrypt(t, b.cipher, plain)}
	got, err := b.ExecuteGitRepository(t.Context(), pipelinegit.RemoteRepositoryRequest{Action: pipelinegit.RepositoryActionBootstrap})
	require.NoError(t, err)
	require.Equal(t, output, got)
	require.Equal(t, kindGitRepository, repo.created.Kind)
	require.EqualValues(t, 1, dispatch.calls.Load())
	require.Zero(t, repo.cancelCalls.Load())
}

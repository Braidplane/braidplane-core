package pipelinesvc

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/must"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/datasourcerefs"
	drift "github.com/Braidplane/braidplane-core/postgres/driftimpact"
	repo "github.com/Braidplane/braidplane-core/postgres/pipelines"
	history "github.com/Braidplane/braidplane-core/postgres/pipelinevalidations"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcerefssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	"github.com/stretchr/testify/require"
)

type validationHistoryFaultRepo struct {
	fakeValidationResultsRepository
	row               *history.Result
	readErr, writeErr error
}

func (h *validationHistoryFaultRepo) FindBySlug(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*history.Result, error) {
	return h.row, h.readErr
}

func (h *validationHistoryFaultRepo) List(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, history.ListFilters) ([]*history.Result, error) {
	return []*history.Result{{Source: "validate"}, h.row}, h.readErr
}

func (h *validationHistoryFaultRepo) Create(ctx context.Context, db postgres.DBTX, org, project, env slug.Slug, p history.CreateParams) (*history.Result, error) {
	row, err := h.fakeValidationResultsRepository.Create(ctx, db, org, project, env, p)
	if h.writeErr != nil {
		return nil, h.writeErr
	}
	if h.row != nil {
		return h.row, nil
	}
	return row, err
}

func TestValidationHistoryReadsHandleUnknownSourcesAndCorruptRows(t *testing.T) {
	t.Parallel()
	svc := newCRUDTestService(t, &fakeServicePipelineStore{}).(*service)
	h := &validationHistoryFaultRepo{}
	svc.validationResults = h
	principal := ValidationHistoryPrincipal{UserSlug: "alice"}
	get := func() (*PipelineValidationResultRecord, error) {
		return svc.GetValidationResult(t.Context(), "acme", "default", "dev", principal, "latest")
	}
	_, err := get()
	require.ErrorIs(t, err, ErrPipelineValidationResultNotFound)
	h.row = &history.Result{Slug: "latest", Source: "future", DiagnosticsJSONB: []byte("[]")}
	record, err := get()
	require.NoError(t, err)
	require.Equal(t, PipelineValidationResultSourceUnknown, record.Source)
	require.Equal(t, slug.Slug("latest"), record.Slug)
	for _, tc := range []struct {
		name          string
		readErr, want error
	}{
		{"missing", history.ErrResultNotFound, ErrPipelineValidationResultNotFound},
		{"read failure", context.Canceled, context.Canceled},
		{"invalid diagnostics", nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h.readErr = tc.readErr
			h.row.DiagnosticsJSONB = []byte("{")
			result, err := get()
			require.Nil(t, result)
			page, listErr := svc.ListValidationResults(t.Context(), "acme", "default", "dev", principal, PipelineValidationResultFilters{}, model.ListRequest{})
			require.Empty(t, page.Items)
			if tc.want != nil {
				require.ErrorIs(t, err, tc.want)
				require.ErrorIs(t, listErr, tc.readErr)
			} else {
				require.ErrorContains(t, err, "decode pipeline validation diagnostics")
				require.ErrorContains(t, listErr, "decode pipeline validation diagnostics")
			}
		})
	}
	require.Zero(t, h.createCalls)
}

func TestRecordValidationResultRejectsMissingPipelineSlugOrSource(t *testing.T) {
	t.Parallel()
	p := testPipelineSpec()
	for _, tc := range []struct {
		name     string
		pipeline *pipelinespec.Pipeline
		source   PipelineValidationResultSource
		want     string
	}{
		{"missing pipeline", nil, PipelineValidationResultSourceRevalidate, "requires a pipeline"},
		{"missing slug", &pipelinespec.Pipeline{}, PipelineValidationResultSourceRevalidate, "requires a pipeline slug"},
		{"missing source", p, PipelineValidationResultSourceUnknown, "source is required"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &validationHistoryFaultRepo{}
			svc := newCRUDTestService(t, &fakeServicePipelineStore{}).(*service)
			svc.validationResults = h
			record, err := svc.RecordValidationResult(t.Context(), "acme", "default", "dev", ValidationHistoryPrincipal{UserSlug: "alice"}, tc.source, tc.pipeline, nil)
			require.ErrorContains(t, err, tc.want)
			require.Nil(t, record)
			require.Zero(t, h.createCalls)
		})
	}
}

func TestRevalidatePipelineSnapshotFailuresAvoidDuplicateWrites(t *testing.T) {
	t.Parallel()
	p := testPipelineSpec()
	for _, tc := range []struct {
		name                    string
		lockErr, writeErr       error
		corruptSpec, corruptRow bool
		writes                  int
		want                    string
	}{
		{name: "lock", lockErr: context.Canceled, want: "context canceled"},
		{name: "canonical decode", corruptSpec: true, want: "decode pipeline spec"},
		{name: "insert", writeErr: context.Canceled, writes: 1, want: "context canceled"},
		{name: "readback", corruptRow: true, writes: 1, want: "decode pipeline validation diagnostics"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := must.Fn(json.Marshal(p))
			if tc.corruptSpec {
				raw = []byte("{")
			}
			store := &fakeServicePipelineStore{findSpecForUpdateFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug) (*repo.PipelineSpec, error) {
				return &repo.PipelineSpec{SpecJSONB: raw}, tc.lockErr
			}}
			svc := newCRUDTestService(t, store).(*service)
			h := &validationHistoryFaultRepo{writeErr: tc.writeErr}
			if tc.corruptRow {
				h.row = &history.Result{DiagnosticsJSONB: []byte("{")}
			}
			svc.validationResults = h
			record, err := svc.RevalidatePipeline(t.Context(), "acme", "default", "dev", ValidationHistoryPrincipal{UserSlug: "alice"}, p.Metadata.Slug, "alice")
			require.ErrorContains(t, err, tc.want)
			require.Nil(t, record)
			require.Equal(t, tc.writes, h.createCalls)
			if tc.writes > 0 {
				require.True(t, h.createdParams.Valid)
				require.Equal(t, p.Metadata.Slug, h.createdParams.PipelineSlug)
				require.JSONEq(t, "[]", string(h.createdParams.DiagnosticsJSONB))
			}
		})
	}
}

type driftReportReadFaultRepo struct {
	fakeDriftImpactRepository
	row *drift.Report
	err error
}

func (d *driftReportReadFaultRepo) FindBySlug(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug) (*drift.Report, error) {
	return d.row, d.err
}

func (d *driftReportReadFaultRepo) List(context.Context, postgres.DBTX, slug.Slug, drift.ListFilters) ([]*drift.Report, error) {
	return []*drift.Report{{ChangesJSONB: []byte("[]"), ImpactsJSONB: []byte("[]")}, d.row}, d.err
}

func TestDriftImpactHistoryRejectsPartialResults(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		repo    *driftReportReadFaultRepo
		want    error
		message string
	}{
		{"disabled", nil, drift.ErrReportNotFound, ""},
		{"missing", &driftReportReadFaultRepo{}, drift.ErrReportNotFound, ""},
		{"read failure", &driftReportReadFaultRepo{err: context.Canceled}, context.Canceled, ""},
		{"changes", &driftReportReadFaultRepo{row: &drift.Report{ChangesJSONB: []byte("{")}}, nil, "decode drift impact changes"},
		{"impacts", &driftReportReadFaultRepo{row: &drift.Report{ChangesJSONB: []byte("[]"), ImpactsJSONB: []byte("{")}}, nil, "decode drift impact impacts"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := newCRUDTestService(t, &fakeServicePipelineStore{}).(*service)
			svc.driftReports = nil
			if tc.repo != nil {
				svc.driftReports = tc.repo
			}
			report, err := svc.GetDriftImpactReport(t.Context(), "acme", "default", "latest")
			require.Nil(t, report)
			list, listErr := svc.ListDriftImpactReports(t.Context(), "acme", DriftImpactReportFilters{})
			require.Empty(t, list)
			if tc.repo == nil {
				require.NoError(t, listErr)
				require.ErrorIs(t, err, tc.want)
				return
			}
			for _, failure := range []error{err, listErr} {
				if tc.want != nil {
					require.ErrorIs(t, failure, tc.want)
				} else {
					require.ErrorContains(t, failure, tc.message)
				}
			}
			require.Zero(t, tc.repo.createCalls)
			require.Zero(t, tc.repo.supersedeOpenCalls)
		})
	}
}

func TestValidateStopsOnContractBaselineReadFailure(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                            string
		currentErr, specErr, versionErr error
	}{
		{name: "pipeline read", currentErr: context.Canceled},
		{name: "canonical read", specErr: context.Canceled},
		{name: "pinned version read", versionErr: context.Canceled},
		{name: "corrupt pins"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := testPipelineSpec()
			current := testPipelineSpec()
			current.Steps[0].Query.OutputContractRef = testODCSReference()
			store := &fakeServicePipelineStore{
				getFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug) (*pipelinespec.Pipeline, error) {
					return current, tc.currentErr
				},
				findSpecFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug) (*repo.PipelineSpec, error) {
					return &repo.PipelineSpec{SpecHash: "deployed"}, tc.specErr
				},
				findVersionBySpecHashFn: func(_ context.Context, _, _, _ slug.Slug, hash string) (*repo.PipelineVersion, error) {
					require.Equal(t, "deployed", hash)
					return &repo.PipelineVersion{SpecJSONB: must.Fn(json.Marshal(current)), ResolvedContracts: []byte("{")}, tc.versionErr
				},
			}
			svc := newCRUDTestService(t, store).(*service)
			reports := &fakeDriftImpactRepository{}
			svc.driftReports = reports
			result, err := svc.Validate(t.Context(), "acme", "default", "dev", "alice", p)
			require.Nil(t, result)
			if tc.currentErr == nil && tc.specErr == nil && tc.versionErr == nil {
				require.ErrorContains(t, err, "decode pinned ODCS contracts")
			} else {
				require.ErrorIs(t, err, context.Canceled)
			}
			require.Zero(t, reports.supersedeOpenCalls)
			require.Zero(t, reports.createCalls)
		})
	}
}

func TestValidateKeepsWarningWhenDriftSupersedeFails(t *testing.T) {
	t.Parallel()
	current, p := testPipelineSpec(), testPipelineSpec()
	id := payload.ContractField{Name: "id", Type: model.ContractFieldTypeValueInteger, Required: true}
	current.Steps[0].Query.OutputContract = &payload.Contract{Fields: []payload.ContractField{id}}
	p.Steps[0].Query.OutputContract = &payload.Contract{Fields: []payload.ContractField{id, {Name: "email", Type: model.ContractFieldTypeValueString}}}
	svc := newValidationTestService(t, map[slug.Slug]datasourcessvc.SchemaResult{
		"acme-postgres": datasourcessvc.Schema[datasourcessvc.SQLSchemaPayload]{
			SchemaTypeValue: datasourcessvc.SchemaTypeSQL, Type: "postgres",
			Payload: datasourcessvc.SQLSchemaPayload{Tables: []datasourcessvc.SchemaTable{{Name: "users", Columns: []datasourcessvc.SchemaColumn{{Name: "id", Type: "integer"}, {Name: "email", Type: "text"}}}}},
		},
	}).(*service)
	svc.pipelineStore = &fakeServicePipelineStore{getFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug) (*pipelinespec.Pipeline, error) {
		return current, nil
	}}
	reports := &fakeDriftImpactRepository{supersedeOpenErr: context.DeadlineExceeded}
	svc.driftReports = reports
	result, err := svc.Validate(t.Context(), "acme", "default", "", "alice", p)
	require.NoError(t, err)
	require.True(t, result.Valid)
	require.Len(t, result.Diagnostics, 1)
	require.Equal(t, "warning", result.Diagnostics[0].Severity)
	require.Nil(t, result.ImpactReport)
	require.Equal(t, 1, reports.supersedeOpenCalls)
	require.Zero(t, reports.createCalls)
}

func TestValidateMapsQueryDiagnosticsToStepFields(t *testing.T) {
	t.Parallel()
	for _, detail := range []string{"data source ref missing", "query operation_inline invalid", "incremental contract invalid"} {
		t.Run(detail, func(t *testing.T) {
			resolver := &fakeDataSourceRefResolver{err: xerror.InvalidInput(xerror.RuntimeVariable).Detail("validate steps: step[0] \"fetch-users\": " + detail)}
			svc := newValidationTestServiceWithDataSourceRefResolver(t, &fakeDataSourceService{}, resolver)
			result, err := svc.Validate(t.Context(), "acme", "default", "dev", "alice", testPipelineSpec())
			require.NoError(t, err)
			require.False(t, result.Valid)
			require.Len(t, result.Diagnostics, 1)
			diagnostic := result.Diagnostics[0]
			require.Equal(t, "steps[0].query", diagnostic.Field)
			require.Equal(t, "fetch-users", *diagnostic.StepSlug)
			require.Equal(t, detail, diagnostic.Message)
		})
	}
}

func TestValidateRejectsMalformedSavedWorkspaceStatements(t *testing.T) {
	t.Parallel()
	for _, data := range []string{"{}", `{"statement":"[]"}`} {
		t.Run(data, func(t *testing.T) {
			p := testPipelineSpec()
			p.Steps[0].Query = &pipelinespec.QueryRef{DataSourceSlug: "workspace", OperationType: pipelinespec.OperationTypeGoogleWorkspace, OperationRef: "saved"}
			svc := newValidationTestService(t, nil).(*service)
			svc.queryExecutor = &fakeQueryExecutor{findBySlugFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug) (*queriessvc.Query, error) {
				return &queriessvc.Query{Data: []byte(data)}, nil
			}}
			result, err := svc.Validate(t.Context(), "acme", "default", "dev", "alice", p)
			if data == "{}" {
				require.ErrorIs(t, err, queriessvc.ErrInvalidInput)
				require.Nil(t, result)
			} else {
				require.NoError(t, err)
				require.False(t, result.Valid)
				require.Len(t, result.Diagnostics, 1)
				require.Equal(t, xerror.InvalidInput(xerror.Query).Code(), result.Diagnostics[0].Code)
			}
			require.Equal(t, slug.Slug("saved"), p.Steps[0].Query.OperationRef)
			require.Nil(t, p.Steps[0].Query.OperationInline)
		})
	}
}

type countingDraftProposalProducer struct {
	recordingPipelineGitProducer
	publish, refresh int
}

func (q *countingDraftProposalProducer) EnqueuePublishProposal(ctx context.Context, tx postgres.DBTX, args jobs.PipelineGitPublishProposalArgs) (queue.QueuedJob, error) {
	q.publish++
	return q.recordingPipelineGitProducer.EnqueuePublishProposal(ctx, tx, args)
}

func (q *countingDraftProposalProducer) EnqueueRefreshProposal(ctx context.Context, tx postgres.DBTX, args jobs.PipelineGitRefreshProposalArgs) (queue.QueuedJob, error) {
	q.refresh++
	return q.recordingPipelineGitProducer.EnqueueRefreshProposal(ctx, tx, args)
}

func TestDraftPublicationAndRefreshFailuresAvoidDuplicateJobs(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name             string
		backend          fakeProjectBackendService
		prepareErr, want error
		attempts         int
	}{
		{"lookup", fakeProjectBackendService{err: context.Canceled}, nil, context.Canceled, 0},
		{"no repository", fakeProjectBackendService{project: &model.Project{}}, nil, ErrPipelineGitSourceRequired, 0},
		{"no branch", fakeProjectBackendService{project: &model.Project{PipelineBackend: &model.ProjectPipelineBackend{TrackedBranch: " "}}}, nil, ErrPipelineGitSourceRequired, 0},
		{"missing draft", fakeProjectBackendService{}, ErrPipelineDraftNotFound, ErrPipelineDraftNotFound, 0},
		{"queue unavailable", fakeProjectBackendService{}, nil, context.DeadlineExceeded, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeServicePipelineStore{
				prepareGitDraftPublishFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug, *string, *string, bool) (*GitDraftPublishRequest, error) {
					return &GitDraftPublishRequest{ProjectSlug: "default", PipelineSlug: "orders", MemberSlug: "alice", PublishAttemptID: "publish", Authority: testProposalAuthority()}, tc.prepareErr
				},
				prepareGitProposalRefreshFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*GitProposalRefreshRequest, error) {
					return &GitProposalRefreshRequest{ProjectSlug: "default", PipelineSlug: "orders", MemberSlug: "alice", ProposalID: "42", RefreshAttemptID: "refresh"}, tc.prepareErr
				},
			}
			events := &fakePipelineEventRecorder{}
			svc := newCRUDTestServiceWithEvents(t, store, events).(*service)
			q := &countingDraftProposalProducer{}
			q.err = context.DeadlineExceeded
			svc.pipelineGitProducer = q
			svc.projectBackend = tc.backend
			actor := model.UserEventActor("alice")
			detail, err := svc.PublishDraft(t.Context(), "acme", "default", "orders", "alice", actor, nil, false)
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, detail)
			require.Equal(t, tc.attempts, q.publish)
			require.Zero(t, q.refresh)
			detail, err = svc.RefreshDraftProposal(t.Context(), "acme", "default", "orders", "alice", actor)
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, detail)
			require.Equal(t, tc.attempts, q.refresh)
			require.Equal(t, tc.attempts, q.publish)
			if tc.attempts > 0 {
				require.Equal(t, "publish", q.publishArgs.PublishAttemptID)
				require.Equal(t, "refresh", q.refreshArgs.RefreshAttemptID)
			}
			require.Empty(t, events.calls)
			require.Zero(t, store.findSpecCalls)
		})
	}
}

func TestPipelineAndDraftReadsPropagateDraftFailures(t *testing.T) {
	t.Parallel()
	raw := must.Fn(json.Marshal(testPipelineSpecWithSlug("orders")))
	for _, tc := range []struct {
		name                              string
		draft                             *repo.PipelineDraft
		readErr, backendErr, authorityErr error
		want                              string
	}{
		{"read", nil, context.Canceled, nil, nil, "context canceled"},
		{"decode", &repo.PipelineDraft{SpecJSONB: []byte("{")}, nil, nil, nil, "decode pipeline draft"},
		{"repository", &repo.PipelineDraft{SpecJSONB: raw}, nil, context.Canceled, nil, "context canceled"},
		{"authority", &repo.PipelineDraft{SpecJSONB: raw}, nil, nil, context.Canceled, "context canceled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := newCRUDTestService(t, &fakeServicePipelineStore{
				findSpecFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug) (*repo.PipelineSpec, error) {
					return &repo.PipelineSpec{Slug: "orders", SpecJSONB: raw}, nil
				},
				findDraftFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*repo.PipelineDraft, error) {
					return tc.draft, tc.readErr
				},
				resolveProposalAuthorityFn: func(context.Context, slug.Slug, slug.Slug) (model.PipelineProposalAuthority, error) {
					return model.PipelineProposalAuthority{}, tc.authorityErr
				},
			}).(*service)
			svc.projectBackend = fakeProjectBackendService{err: tc.backendErr}
			detail, err := svc.Get(t.Context(), "acme", "default", "orders", "alice")
			require.ErrorContains(t, err, tc.want)
			require.Nil(t, detail)
			draft, err := svc.GetDraft(t.Context(), "acme", "default", "orders", "alice")
			require.ErrorContains(t, err, tc.want)
			require.Nil(t, draft)
		})
	}
}

func TestAuthorizeProposalPublishRejectsUnavailableDraftOrSource(t *testing.T) {
	t.Parallel()
	raw := must.Fn(json.Marshal(testPipelineSpecWithSlug("orders")))
	denied := ErrPipelineProposalAuthorityDenied
	for _, tc := range []struct {
		name, detail                                         string
		cause                                                error
		authErr, backendErr, authorityErr, draftErr, specErr error
		path                                                 string
		invalid                                              bool
		want                                                 error
	}{
		{name: "permission check", authErr: context.Canceled, want: context.Canceled},
		{name: "backend", backendErr: context.Canceled, want: context.Canceled},
		{name: "authority", authorityErr: context.Canceled, want: context.Canceled},
		{name: "draft removed", draftErr: ErrPipelineDraftNotFound, want: denied},
		{name: "draft read", draftErr: context.Canceled, want: context.Canceled},
		{name: "pipeline removed", specErr: ErrPipelineNotFound, want: denied},
		{name: "pipeline read", specErr: context.Canceled, want: context.Canceled},
		{name: "blank source", path: " ", detail: "proposal source path is unavailable", want: denied},
		{name: "corrupt draft", path: "orders.pipeline.json", invalid: true, detail: "parse orders.pipeline.json: decode pipeline", want: denied},
		{name: "unsupported source", path: "orders.txt", cause: pipelinespec.ErrUnsupportedFormat, want: denied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			draft := &repo.PipelineDraft{SpecJSONB: raw}
			if tc.invalid {
				draft.SpecJSONB = []byte("{")
			}
			store := &fakeServicePipelineStore{
				resolveProposalAuthorityFn: func(context.Context, slug.Slug, slug.Slug) (model.PipelineProposalAuthority, error) {
					return testProposalAuthority(), tc.authorityErr
				},
				findDraftFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*repo.PipelineDraft, error) {
					return draft, tc.draftErr
				},
				findSpecFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug) (*repo.PipelineSpec, error) {
					return &repo.PipelineSpec{SourcePath: &tc.path}, tc.specErr
				},
			}
			svc := newCRUDTestService(t, store).(*service)
			svc.authorizationService = allowAuthorizationService{CanFn: func(context.Context, authorization.Input) (bool, error) { return true, tc.authErr }}
			svc.projectBackend = fakeProjectBackendService{err: tc.backendErr}
			args := jobs.PipelineGitPublishProposalArgs{OrganizationSlug: "acme", ProjectSlug: "default", PipelineSlug: "orders", MemberSlug: "alice", DataSourceSlug: "pipeline-git", Authority: testProposalAuthority().Payload()}
			err := svc.AuthorizeProposalPublish(t.Context(), args)
			require.ErrorIs(t, err, tc.want)
			if tc.detail != "" {
				require.ErrorContains(t, err, tc.detail)
			}
			if tc.cause != nil {
				require.ErrorIs(t, err, tc.cause)
			}
			if tc.draftErr != nil || tc.authErr != nil || tc.backendErr != nil || tc.authorityErr != nil {
				require.Zero(t, store.findSpecCalls)
			} else {
				require.Equal(t, 1, store.findSpecCalls)
			}
		})
	}
}

type incompatibleWorkspaceBindingRepo struct{ datasourcerefs.Repository }

func (incompatibleWorkspaceBindingRepo) ProjectEnvironmentEnabled(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug) (bool, error) {
	return true, nil
}

func (incompatibleWorkspaceBindingRepo) FindDataSourceRefBySlug(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*datasourcerefs.DataSourceRef, error) {
	return &datasourcerefs.DataSourceRef{}, nil
}

func (incompatibleWorkspaceBindingRepo) ResolveEnvironmentBinding(_ context.Context, _ postgres.DBTX, _, _, pipeline, env, ref slug.Slug) (*datasourcerefs.DataSourceBinding, error) {
	return &datasourcerefs.DataSourceBinding{PipelineSlug: pipeline, EnvironmentSlug: env, DataSourceRefSlug: ref, DataSourceSlug: "wrong-source", DataSourceType: model.DataSourceTypeGit, DataSourceActive: true, RequiredCapabilities: []model.DataSourceRefCapability{model.DataSourceRefCapabilityPipelineSource}}, nil
}

func TestRevalidatePipelinePersistsIncompatibleBindingDetails(t *testing.T) {
	t.Parallel()
	p := testPipelineSpec()
	p.Steps[0].Query = &pipelinespec.QueryRef{DataSourceSlug: "workspace", OperationType: pipelinespec.OperationTypeGoogleWorkspace, OperationRef: "saved"}
	svc := newCRUDTestService(t, &fakeServicePipelineStore{findSpecForUpdateFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug) (*repo.PipelineSpec, error) {
		return &repo.PipelineSpec{SpecJSONB: must.Fn(json.Marshal(p))}, nil
	}}).(*service)
	svc.dataSourceRefResolver = datasourcerefssvc.New(testutil.FakeTransactionManager{}, incompatibleWorkspaceBindingRepo{}, nil, nil)
	h := &fakeValidationResultsRepository{}
	svc.validationResults = h
	record, err := svc.RevalidatePipeline(t.Context(), "acme", "default", "dev", ValidationHistoryPrincipal{UserSlug: "alice"}, p.Metadata.Slug, "alice")
	require.NoError(t, err)
	require.Equal(t, 1, h.createCalls)
	require.False(t, record.Valid)
	require.Equal(t, PipelineValidationResultSourceRevalidate, record.Source)
	require.Len(t, record.Diagnostics, 1)
	d := record.Diagnostics[0]
	require.Equal(t, "steps[0].query", d.Field)
	require.Equal(t, "fetch-users", *d.StepSlug)
	require.Equal(t, "workspace", *d.DataSourceRef)
	require.Equal(t, "workspace", *d.DataSourceRefSlug)
	require.Equal(t, "wrong-source", *d.ResolvedDataSourceSlug)
	require.Equal(t, "dev", *d.EnvironmentSlug)
	require.Equal(t, model.DataSourceTypeGit, *d.DataSourceType)
	require.Equal(t, model.DataSourceTypeGoogleWorkspace, *d.ExpectedDataSourceType)
	require.Equal(t, model.DataSourceRefCapabilityPipelineSource, *d.RequiredCapability)
}

func TestRecordValidationResultDoesNotRetryFailedNotification(t *testing.T) {
	t.Parallel()
	svc := newCRUDTestService(t, &fakeServicePipelineStore{}).(*service)
	h := &fakeValidationResultsRepository{createdAt: time.Now().UTC()}
	svc.validationResults = h
	attempts := 0
	svc.notificationProducer = testutil.FakeRunSucceededNotifier{CandidateFn: func(_ context.Context, _ postgres.DBTX, c model.NotificationCandidate) error {
		attempts++
		require.Equal(t, h.createdParams.Slug.String(), c.SourceRefs["validation_result_slug"])
		return context.Canceled
	}}
	result := &PipelineValidationResult{ImpactReport: &DriftImpactReport{Slug: "impact"}, Diagnostics: []PipelineValidationDiagnostic{{Severity: "error", Code: "PIPELINE_CONTRACT_MISMATCH", Field: "steps[0].query.output_contract", StepSlug: new("fetch-users")}}}
	record, err := svc.RecordValidationResult(t.Context(), "acme", "default", "dev", ValidationHistoryPrincipal{UserSlug: "alice"}, PipelineValidationResultSourceAPI, testPipelineSpec(), result)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, record)
	require.Equal(t, 1, h.createCalls)
	require.Equal(t, slug.Slug("impact"), *h.createdParams.ImpactReportSlug)
	require.Equal(t, 1, attempts)
}

func TestUpdateStopsBeforePublicationOnDraftSaveConflict(t *testing.T) {
	t.Parallel()
	p := testPipelineSpecWithSlug("orders")
	saves, reads := 0, 0
	store := &fakeServicePipelineStore{
		findSpecFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug) (*repo.PipelineSpec, error) {
			return &repo.PipelineSpec{SourcePath: new("orders.pipeline.json"), CurrentVersionSpecHash: new("base")}, nil
		},
		saveDraftFn: func(_ context.Context, _, _, member slug.Slug, _ *pipelinespec.Pipeline, base *string) error {
			saves++
			require.Equal(t, slug.Slug("alice"), member)
			require.Equal(t, "base", *base)
			return &PipelineDraftConflictError{PipelineSlug: "orders", ExpectedSpecHash: base, CurrentSpecHash: new("newer"), DraftPreserved: true}
		},
		findDraftFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*repo.PipelineDraft, error) {
			reads++
			return nil, ErrPipelineDraftNotFound
		},
	}
	events := &fakePipelineEventRecorder{}
	svc := newCRUDTestServiceWithEvents(t, store, events).(*service)
	q := &countingDraftProposalProducer{}
	svc.pipelineGitProducer = q
	actor := model.UserEventActor("alice")
	for _, bad := range []*pipelinespec.Pipeline{nil, testPipelineSpecWithSlug("other")} {
		detail, err := svc.Update(t.Context(), "acme", "default", "orders", "alice", actor, bad)
		require.Error(t, err)
		require.Nil(t, detail)
	}
	require.Zero(t, store.findSpecCalls)
	detail, err := svc.Update(t.Context(), "acme", "default", "orders", "alice", actor, p)
	require.ErrorIs(t, err, ErrPipelineDraftConflict)
	require.Nil(t, detail)
	require.Equal(t, 1, saves)
	require.Empty(t, events.calls)
	require.Zero(t, reads)
	require.Zero(t, q.publish)
}

func TestDraftDisablesPublicationWhenOriginalAuthorityChanges(t *testing.T) {
	t.Parallel()
	original := testProposalAuthority()
	store := &fakeServicePipelineStore{
		findDraftFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*repo.PipelineDraft, error) {
			return &repo.PipelineDraft{SpecJSONB: must.Fn(json.Marshal(testPipelineSpecWithSlug("orders"))), PublicationMode: &original.PublicationMode, ProposalAuthorityID: &original.ID}, nil
		},
		resolveProposalAuthorityFn: func(context.Context, slug.Slug, slug.Slug) (model.PipelineProposalAuthority, error) {
			replacement := original
			replacement.ID++
			replacement.PublicationMode = model.PipelineProposalModeRepositoryCredential
			return replacement, nil
		},
	}
	svc := newCRUDTestService(t, store)
	draft, err := svc.GetDraft(t.Context(), "acme", "default", "orders", "alice")
	require.NoError(t, err)
	require.False(t, draft.ProposalSupported)
	require.Equal(t, original.PublicationMode, *draft.PublicationMode)
}

func TestValidatePropagatesPipelineContractAndQueryPermissionErrors(t *testing.T) {
	t.Parallel()
	for _, target := range []string{"pipelines", "contracts", "queries"} {
		t.Run(target, func(t *testing.T) {
			p := testPipelineSpec()
			p.Steps[0].Query = &pipelinespec.QueryRef{DataSourceSlug: "workspace", OperationType: pipelinespec.OperationTypeGoogleWorkspace, OperationRef: "saved"}
			store := &fakeServicePipelineStore{getFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug) (*pipelinespec.Pipeline, error) {
				if target == "contracts" {
					return testODCSQueryPipeline(), nil
				}
				return nil, ErrPipelineNotFound
			}}
			svc := newCRUDTestService(t, store).(*service)
			policy := allowAuthorizationService{CanFn: func(_ context.Context, input authorization.Input) (bool, error) {
				if input.Target.Kind == target {
					return false, context.Canceled
				}
				return true, nil
			}}
			ctx := authorization.WithSessionPipelineInputAuthorization(t.Context(), policy, "validatePipeline", "alice")
			result, err := svc.Validate(ctx, "acme", "default", "dev", "alice", p)
			require.ErrorIs(t, err, context.Canceled)
			require.Nil(t, result)
			require.Zero(t, store.findSpecCalls)
		})
	}
}

func TestValidateRejectsArtifactAndInvalidResolvedContractsBeforeBaseline(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		artifact      bool
		resolutionErr error
	}{
		{name: "artifact", artifact: true},
		{name: "contract reference", resolutionErr: ErrODCSContractReference},
		{name: "invalid resolved pipeline"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := testPipelineSpec()
			p.Steps[0].Query.ArtifactInput = tc.artifact
			resolved := 0
			store := &fakeServicePipelineStore{resolveContractsFn: func(context.Context, slug.Slug, slug.Slug, *pipelinespec.Pipeline) (*pipelinespec.Pipeline, []model.PinnedODCSPort, error) {
				resolved++
				return &pipelinespec.Pipeline{}, nil, tc.resolutionErr
			}}
			result, err := newCRUDTestService(t, store).Validate(t.Context(), "acme", "default", "dev", "alice", p)
			require.NoError(t, err)
			require.False(t, result.Valid)
			require.Len(t, result.Diagnostics, 1)
			require.Equal(t, "error", result.Diagnostics[0].Severity)
			require.Zero(t, store.getCalls)
			if tc.artifact {
				require.Zero(t, resolved)
			} else {
				require.Equal(t, 1, resolved)
			}
		})
	}
}

func TestProposalLifecycleRejectsUnboundDelegatedPublicationAndRefresh(t *testing.T) {
	t.Parallel()
	store := &fakeServicePipelineStore{}
	svc := newCRUDTestService(t, store).(*service)
	_, err := NewProposalLifecycle(svc.txm, store, nil, &CreationService{})
	require.Error(t, err)
	lifecycle, err := NewProposalLifecycle(svc.txm, store, svc, &CreationService{})
	require.NoError(t, err)
	run := func(context.Context) error { t.Fatal("unbound delegated job ran"); return nil }
	err = lifecycle.RunQueuedRefresh(t.Context(), 0, jobs.PipelineGitRefreshProposalArgs{Delegated: true}, "", run)
	require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
	err = lifecycle.RunQueuedProposal(t.Context(), 0, jobs.PipelineGitPublishProposalArgs{Delegated: true}, run)
	require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
}

func TestAuthorizeProposalPublishChecksBindingAndPermissionBeforeDraftRead(t *testing.T) {
	t.Parallel()
	authority := testProposalAuthority()
	authority.AuthoritySource = "github_app_installation"
	reads := 0
	store := &fakeServicePipelineStore{
		resolveProposalAuthorityFn: func(context.Context, slug.Slug, slug.Slug) (model.PipelineProposalAuthority, error) {
			return authority, nil
		},
		findDraftFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*repo.PipelineDraft, error) {
			reads++
			return nil, ErrPipelineDraftNotFound
		},
	}
	svc := newCRUDTestService(t, store).(*service)
	args := jobs.PipelineGitPublishProposalArgs{OrganizationSlug: "acme", ProjectSlug: "default", PipelineSlug: "orders", MemberSlug: "alice", DataSourceSlug: "pipeline-git", Delegated: true, Authority: authority.Payload()}
	err := svc.AuthorizeProposalPublish(t.Context(), args)
	require.ErrorIs(t, err, ErrPipelineProposalAuthorityDenied)
	require.ErrorContains(t, err, "GitHub repository configuration")
	args.DataSourceSlug = "previous-git"
	err = svc.AuthorizeProposalPublish(t.Context(), args)
	require.ErrorIs(t, err, ErrPipelineProposalAuthorityDenied)
	require.ErrorContains(t, err, "repository binding changed")
	svc.authorizationService = allowAuthorizationService{CanFn: func(context.Context, authorization.Input) (bool, error) { return false, nil }}
	err = svc.AuthorizeProposalPublish(t.Context(), args)
	require.ErrorIs(t, err, ErrPipelineProposalAuthorityDenied)
	require.ErrorContains(t, err, "update permission")
	require.Zero(t, reads)
}

func TestRecordValidationResultRequiresCompletePrincipalAndPolicy(t *testing.T) {
	t.Parallel()
	svc := newCRUDTestService(t, &fakeServicePipelineStore{}).(*service)
	h := &fakeValidationResultsRepository{}
	svc.validationResults = h
	record := func(principal ValidationHistoryPrincipal) error {
		result, err := svc.RecordValidationResult(t.Context(), "acme", "default", "dev", principal, PipelineValidationResultSourceAPI, testPipelineSpec(), nil)
		require.Nil(t, result)
		return err
	}
	require.ErrorIs(t, record(ValidationHistoryPrincipal{APIKeySlug: "key", APIKeyOrgSlug: "acme"}), ErrPipelineValidationPrincipalRequired)
	svc.authorizationService = nil
	require.ErrorContains(t, record(ValidationHistoryPrincipal{UserSlug: "alice"}), "authorization service is required")
	require.Zero(t, h.createCalls)
}

package http

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	workspace "github.com/Braidplane/braidplane-core/pkg/connector/googleworkspace"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/drift"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/fakes"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/odcscontractsvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

type unavailableContractCatalog struct{ odcscontractsvc.Service }

var errSourceStorageDiagnostic = xerror.Wrapf("private storage diagnostic")

func (unavailableContractCatalog) GetContract(context.Context, slug.Slug, slug.Slug, slug.Slug) (*model.ODCSContract, error) {
	return nil, errSourceStorageDiagnostic
}

func (unavailableContractCatalog) ListContracts(context.Context, slug.Slug, slug.Slug, model.ListRequest) (model.ListResponse[model.ODCSContract], error) {
	return model.ListResponse[model.ODCSContract]{}, errSourceStorageDiagnostic
}

func (unavailableContractCatalog) ListRevisions(context.Context, slug.Slug, slug.Slug, slug.Slug, model.ListRequest) (model.ListResponse[model.ODCSRevision], error) {
	return model.ListResponse[model.ODCSRevision]{}, errSourceStorageDiagnostic
}

func TestSourceHandlersHideStorageDiagnostics(t *testing.T) {
	t.Parallel()
	cfg := permittedSourceRequestConfig()
	cfg.odcsContractsService = unavailableContractCatalog{}
	cfg.dataSourceRefsService = &fakeDataSourceRefsService{
		GetDataSourceRefFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*model.DataSourceRef, error) {
			return nil, errSourceStorageDiagnostic
		},
		GetEnvironmentBindingFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*model.DataSourceBinding, error) {
			return nil, errSourceStorageDiagnostic
		},
		ListDataSourceRefsFn: func(context.Context, slug.Slug, slug.Slug, model.ListRequest) (model.ListResponse[model.DataSourceRef], error) {
			return model.ListResponse[model.DataSourceRef]{}, errSourceStorageDiagnostic
		},
		ListEnvironmentBindingsFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, model.ListRequest) (model.ListResponse[model.DataSourceBinding], error) {
			return model.ListResponse[model.DataSourceBinding]{}, errSourceStorageDiagnostic
		},
	}
	cfg.queriesService = &fakeQueriesService{GetExecutionSummaryFn: func(context.Context, slug.Slug) (*queriessvc.QueryExecutionIdentity, error) {
		return nil, errSourceStorageDiagnostic
	}}
	cfg.datasourcesService = &fakeDataSourcesService{
		FindBySlugFn: func(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.DataSource, error) {
			return nil, errSourceStorageDiagnostic
		},
		ListGoogleWorkspaceFilesFn: func(context.Context, slug.Slug, slug.Slug, workspace.ListOptions) (*workspace.Discovery, error) {
			return nil, errSourceStorageDiagnostic
		},
		GetSnowflakeOnboardingFn: func(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.SnowflakeOnboarding, error) {
			return nil, errSourceStorageDiagnostic
		},
	}
	cfg.credentialsService = &fakeCredentialsService{}
	app, store := newTestApp(t, cfg)
	for _, path := range []string{
		"/projects/etl/contracts", "/projects/etl/contracts/orders", "/projects/etl/contracts/orders/revisions",
		"/projects/etl/data-source-refs", "/projects/etl/pipelines/load/data-source-refs/feed",
		"/projects/etl/environments/prod/data-source-bindings", "/projects/etl/pipelines/load/environments/prod/data-source-bindings/feed",
		"/query-execution-summary", "/data-sources/feed/google-workspace/files", "/data-sources/feed/snowflake-onboarding",
		"/data-sources/feed/provider-grant/refresh", "/data-sources/feed/provider-grant/rotate", "/data-sources/feed/provider-grant/revoke",
	} {
		t.Run(path, func(t *testing.T) {
			method := http.MethodGet
			if strings.Contains(path, "/provider-grant/") {
				method = http.MethodPost
			}
			resp := authenticatedRequest(t, app, store, "alice", jsonRequest(t, method, "/organizations/acme"+path, nil))
			require.Equal(t, 500, resp.StatusCode)
			defer func() { _ = resp.Body.Close() }()
			assertErrorResponse(t, resp, apierror.InternalServerError())
		})
	}
}

func TestSourceReviewsRequireReadInAdditionToUpdate(t *testing.T) {
	t.Parallel()
	cfg := permittedSourceRequestConfig()
	cfg.authService = fakeAuthService{CanFn: func(_ context.Context, input authorization.Input) (bool, error) {
		return input.Action == model.Update, nil
	}}
	app, store := newTestApp(t, cfg)
	for _, path := range []string{"activate-snowflake", "restore-write-mode", "configuration-edit"} {
		resp := authenticatedRequest(t, app, store, "alice", jsonRequest(t, http.MethodGet, "/organizations/acme/data-sources/feed/"+path, nil))
		require.Equal(t, 403, resp.StatusCode, path)
		require.Equal(t, "no-store", resp.Header.Get("Cache-Control"))
		require.NoError(t, resp.Body.Close())
	}
}

func TestSourceReviewAvailabilityTracksStoredState(t *testing.T) {
	t.Parallel()
	registry, err := connector.NewRegistry([]string{"snowflake", "postgres"}, nil)
	require.NoError(t, err)
	ds := &datasourcessvc.DataSource{Type: model.DataSourceTypePostgres}
	svc := &fakeDataSourcesService{FindBySlugFn: func(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.DataSource, error) { return ds, nil }}
	s := &server{frontendURL: "https://core.example.test", connectorRegistry: registry, admissionService: &fakes.AdmissionService{}, datasourcesService: svc, credentialsService: &fakeCredentialsService{}, snowflakeWIFConfigured: true}
	ctx := t.Context()
	_, err = s.snowflakeActivationReview(ctx, "org", "source")
	require.ErrorIs(t, err, datasourcessvc.ErrDataSourceNotFound)
	_, err = s.dataSourceWriteModeReview(ctx, "org", "source")
	require.ErrorIs(t, err, datasourcessvc.ErrConnectionTestConflict)
	_, tag, err := s.providerGrantRevocationReview(ctx, "org", "source", false)
	require.ErrorContains(t, err, "does not own an active provider grant")
	require.Empty(t, tag)
	ds.ReadOnly = true
	ds.Type = "example/unknown"
	_, err = s.dataSourceWriteModeReview(ctx, "org", "source")
	require.ErrorContains(t, err, "read-only")
	ds.Type = model.DataSourceTypeSnowflake
	svc.GetSnowflakeOnboardingFn = func(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.SnowflakeOnboarding, error) {
		return nil, errSourceStorageDiagnostic
	}
	_, err = s.snowflakeActivationReview(ctx, "org", "source")
	require.ErrorIs(t, err, errSourceStorageDiagnostic)
	ds.IsActive = true
	svc.GetSnowflakeOnboardingFn = func(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.SnowflakeOnboarding, error) {
		return &datasourcessvc.SnowflakeOnboarding{}, nil
	}
	_, err = s.snowflakeActivationReview(ctx, "org", "source")
	require.ErrorIs(t, err, datasourcessvc.ErrConnectionTestConflict)
	svc.FindBySlugFn = func(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.DataSource, error) {
		return nil, errSourceStorageDiagnostic
	}
	_, err = s.dataSourceConfigurationEdit(ctx, "org", "source")
	require.ErrorIs(t, err, errSourceStorageDiagnostic)
	_, err = s.dataSourceWriteModeReview(ctx, "org", "source")
	require.ErrorIs(t, err, errSourceStorageDiagnostic)
	_, err = s.snowflakeActivationReview(ctx, "org", "source")
	require.ErrorIs(t, err, errSourceStorageDiagnostic)
}

func TestContractPreviewDiagnosticsAndInvalidSelections(t *testing.T) {
	t.Parallel()
	s := &server{odcsContractsService: fakeODCSService{impact: func(context.Context, slug.Slug, slug.Slug, slug.Slug, odcscontractsvc.RevisionImpactRequest) (*odcscontractsvc.RevisionImpact, error) {
		return &odcscontractsvc.RevisionImpact{Consumers: []odcscontractsvc.ConsumerImpact{{
			Environment: "prod", Impact: &drift.Report{Severity: drift.ReportSeverityBreaking},
			Diagnostics: []odcscontractsvc.ImpactDiagnostic{{PropertyID: "amount", RevisionSlug: "next"}, {RevisionSlug: "previous"}},
		}}}, nil
	}}}
	impact, err := s.previewODCSRevisionImpact(t.Context(), "org", "project", "orders", odcscontractsvc.RevisionImpactRequest{From: "previous", To: "next"})
	require.NoError(t, err)
	require.Len(t, impact.Consumers, 1)
	consumer := impact.Consumers[0]
	require.Equal(t, new("prod"), consumer.EnvironmentSlug)
	require.NotNil(t, consumer.Impact)
	require.Equal(t, api.DriftImpactReportSeverityBreaking, consumer.Impact.Severity)
	require.Len(t, consumer.Diagnostics, 2)
	require.Equal(t, "next", consumer.Diagnostics[0].RevisionSlug)
	require.Equal(t, new("amount"), consumer.Diagnostics[0].PropertyId)
	require.Nil(t, consumer.Diagnostics[1].PropertyId)
	for _, raw := range []string{`{"extra":true}`, `{"index":128}`, `{"index":0,"byte_offset":-1}`} {
		_, preview, err := s.importODCSArtifacts(t.Context(), "org", "project", odcsArtifactImportRequest{ArtifactPreview: json.RawMessage(raw)})
		require.Error(t, err)
		require.Nil(t, preview)
	}
	_, err = selectedODCSArtifactPreview(&model.ODCSArtifactImport{}, &odcsArtifactPreviewSelection{Index: new(mcpInteger(0))})
	require.ErrorIs(t, err, odcscontractsvc.ErrArtifact)
	for _, field := range []string{"revision", "from", "to"} {
		input := api.ODCSRevisionImpactRequest{FromRevisionSlug: "old", ToRevisionSlug: "next", FromPlan: &api.ODCSImpactPlanSelection{PipelineSlug: "load"}, ToPlan: &api.ODCSImpactPlanSelection{PipelineSlug: "load"}}
		switch field {
		case "revision":
			input.FromRevisionSlug = "bad slug"
		case "from":
			input.FromPlan.PipelineSlug = "bad slug"
		case "to":
			input.ToPlan.PipelineSlug = "bad slug"
		}
		_, err := odcsRevisionImpactRequest(input)
		require.ErrorContains(t, err, "Invalid")
	}
}

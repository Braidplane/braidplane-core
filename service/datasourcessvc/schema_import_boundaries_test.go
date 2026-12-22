package datasourcessvc

import (
	"context"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	"github.com/stretchr/testify/require"
)

func TestSchemaImportBoundaryQueueFailures(t *testing.T) {
	for _, stage := range []string{"disabled", "start", "queue", "audit"} {
		t.Run(stage, func(t *testing.T) {
			f := newSourceCredentialFixture(t)
			producer := &fakeDataSourceSchemaImportProducer{}
			f.svc.schemaImportProducer = producer
			cache := testutil.NewFakeSchemaMetadataRepo()
			f.svc.schemaRepo = cache
			failure := xerror.Unavailable(xerror.DataSource)
			var want error = failure
			switch stage {
			case "disabled":
				disabled, err := connector.NewRegistry([]string{}, nil)
				require.NoError(t, err)
				f.svc.connectorRegistry = disabled
				want = connector.ErrConnectorUnavailable
			case "start":
				cache.StartImportBySlugFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug, string, time.Time) (*repods.SchemaImportState, error) {
					return nil, failure
				}
			case "queue":
				producer.err = failure
			case "audit":
				f.events.err = failure
			}
			result, err := f.svc.RefreshSchema(t.Context(), "acme", f.saved.Slug, model.UserEventActor("alice"))
			require.Nil(t, result)
			require.ErrorIs(t, err, want)
			require.Zero(t, f.factories)
			if stage == "queue" || stage == "audit" {
				require.Len(t, producer.calls, 1)
				require.NotEmpty(t, producer.calls[0].AttemptID)
			} else {
				require.Empty(t, producer.calls)
			}
			if stage == "audit" {
				require.Len(t, f.events.calls, 1)
				require.Equal(t, model.EventActionRefresh, f.events.calls[0].Action)
			} else {
				require.Empty(t, f.events.calls)
			}
		})
	}
}

func TestSchemaImportBoundaryPersistence(t *testing.T) {
	for _, stage := range []string{"removed", "cache", "corrupt history", "lock", "upsert", "ready", "superseded", "failure diagnostic"} {
		t.Run(stage, func(t *testing.T) {
			f := newSourceCredentialFixture(t)
			cache := testutil.NewFakeSchemaMetadataRepo()
			f.svc.schemaRepo = cache
			failure := xerror.Unavailable(xerror.DataSource)
			args := jobs.DataSourceSchemaImportArgs{OrganizationSlug: "acme", DataSourceSlug: f.saved.Slug, AttemptID: "current"}
			if stage == "removed" {
				f.repo.FindBySlugFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*repods.DataSource, error) {
					return nil, repods.ErrDataSourceNotFound
				}
			}
			cache.FindByDataSourceSlugFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*repods.SchemaMetadata, error) {
				if stage == "cache" {
					return nil, failure
				}
				if stage == "corrupt history" {
					return &repods.SchemaMetadata{SchemaData: []byte("{")}, nil
				}
				return nil, repods.ErrSchemaMetadataNotFound
			}
			if stage == "failure diagnostic" {
				f.svc.schemaIntrospector = schemaIntrospectionExecutorFunc(func(context.Context, SchemaIntrospectionRequest) ([]byte, error) { return nil, ErrSchemaFetchFailed })
				cache.MarkImportFailedBySlugFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug, *repods.MarkSchemaImportFailedParams) (*repods.SchemaImportState, error) {
					return nil, failure
				}
			}
			if stage == "lock" {
				cache.FindCurrentAttemptFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug, string) (*repods.SchemaImportState, error) {
					return nil, failure
				}
			}
			wrote := false
			cache.UpsertByDataSourceSlugFn = func(_ context.Context, _ postgres.DBTX, org, source slug.Slug, p *repods.UpsertSchemaMetadataParams) (*repods.SchemaMetadata, error) {
				require.Equal(t, args.OrganizationSlug, org)
				require.Equal(t, args.DataSourceSlug, source)
				require.NotEmpty(t, p.SchemaData)
				if stage == "upsert" {
					return nil, failure
				}
				wrote = true
				return &repods.SchemaMetadata{SchemaData: p.SchemaData}, nil
			}
			cache.MarkImportReadyBySlugFn = func(_ context.Context, _ postgres.DBTX, _, _ slug.Slug, id string, _ time.Time) (*repods.SchemaImportState, error) {
				require.True(t, wrote)
				require.Equal(t, args.AttemptID, id)
				if stage == "ready" {
					return nil, failure
				}
				if stage == "superseded" {
					return nil, repods.ErrSchemaImportAttemptNotCurrent
				}
				return &repods.SchemaImportState{Status: model.DataSourceSchemaImportStatusReady}, nil
			}
			result, err := f.svc.ExecuteQueuedSchemaImport(t.Context(), args)
			require.Equal(t, stage == "corrupt history" || stage == "ready" || stage == "superseded", wrote)
			switch stage {
			case "removed", "superseded":
				require.NoError(t, err)
				require.Equal(t, &SchemaImportResult{Skipped: true}, result)
			case "corrupt history":
				require.NoError(t, err)
				require.Equal(t, model.DataSourceSchemaImportStatusReady, result.Status)
			default:
				require.ErrorIs(t, err, failure)
				require.Nil(t, result)
			}
			if stage == "removed" || stage == "cache" {
				require.Zero(t, f.factories)
			}
		})
	}
}

func TestSchemaImportBoundaryWorkerAdmission(t *testing.T) {
	worker := authorization.StandingPreflightWorker{}
	logged := ServiceWithLogging{_base: &service{}}
	result, err := logged.RefreshStandingPreflightSchema(t.Context(), worker, "source")
	require.Nil(t, result)
	require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
	logged._base = noopService{}
	_, err = logged.RefreshStandingPreflightSchema(t.Context(), worker, "source")
	require.ErrorIs(t, err, ErrDelegatedSchemaUnavailable)
}

func TestSchemaImportBoundaryExecutor(t *testing.T) {
	req := SchemaIntrospectionRequest{DataSourceType: model.DataSourceTypePostgres, MaxResultBytes: 512, MaxResultItems: 2}
	reject := func(ctx context.Context, want error) {
		t.Helper()
		got, err := ExecuteSchemaIntrospection(ctx, nil, req)
		require.Nil(t, got)
		require.ErrorIs(t, err, want)
	}
	req.MaxResultBytes = 0
	reject(t.Context(), xerror.ExecutionUnavailable())
	req.MaxResultBytes = 512
	req.MaxResultItems = 0
	reject(t.Context(), xerror.ExecutionUnavailable())
	req.MaxResultItems = 2
	req.GitHubToken = &GitHubFileReadToken{}
	reject(t.Context(), authorization.ErrQueuedAuthorityLost)
	req.GitHubToken = nil
	req.DelegatedJobID = 1
	reject(t.Context(), authorization.ErrQueuedAuthorityLost)
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return authorization.ErrQueuedAuthorityLost })
	req.DelegatedJobID = 0
	reject(ctx, authorization.ErrQueuedAuthorityLost)
	req.DataSourceType = "example-co/feed"
	reject(t.Context(), ErrInvalidDataSourceType)
	req.DataSourceType = model.DataSourceTypePostgres
	checks := 0
	ctx = providercall.WithCheck(t.Context(), func(context.Context) error {
		checks++
		if checks > 1 {
			return authorization.ErrQueuedAuthorityLost
		}
		return nil
	})
	closed := false
	factory := func(context.Context, model.DataSourceType, []byte, []byte) (connector.Connector, error) {
		c := testutil.NewFakeSQLConnector()
		c.CloseFn = func() error { closed = true; return nil }
		return c, nil
	}
	_, err := ExecuteSchemaIntrospection(ctx, factory, req)
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	require.True(t, closed)
}

func TestSchemaImportBoundaryReadFailure(t *testing.T) {
	f := newSourceCredentialFixture(t)
	cache := testutil.NewFakeSchemaMetadataRepo()
	f.svc.schemaRepo = cache
	cache.FindByDataSourceSlugFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*repods.SchemaMetadata, error) {
		return nil, context.Canceled
	}
	schema, err := f.svc.IntrospectSchema(t.Context(), "acme", f.saved.Slug)
	require.Nil(t, schema)
	require.ErrorIs(t, err, context.Canceled)
	source, err := f.svc.FindBySlug(t.Context(), "acme", f.saved.Slug)
	require.Nil(t, source)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, f.factories)
}

func TestSchemaImportBoundaryDelegatedRepositoryBinding(t *testing.T) {
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
	for _, req := range []SchemaIntrospectionRequest{
		{DataSourceType: model.DataSourceTypeGithub, ConfigJSON: []byte(providerAccessGitHubConfig), GitHubToken: &GitHubFileReadToken{ExpiresAt: time.Unix(1, 0)}},
		{DataSourceType: model.DataSourceTypeGitlab, ConfigJSON: []byte(`{"repository":{"id":"0","full_name":"team/flows","web_url":"https://gitlab.com/team/flows"}}`), GitLabRead: &GitLabFileRead{}},
	} {
		t.Run(req.DataSourceType.String(), func(t *testing.T) {
			req.DelegatedJobID = 1
			req.MaxResultBytes = 1024
			req.MaxResultItems = 4
			result, err := ExecuteSchemaIntrospection(ctx, func(context.Context, model.DataSourceType, []byte, []byte) (connector.Connector, error) {
				t.Fatal("invalid binding reached connector construction")
				return nil, context.Canceled
			}, req)
			require.Nil(t, result)
			require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
		})
	}
}

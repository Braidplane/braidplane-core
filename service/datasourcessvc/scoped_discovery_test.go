package datasourcessvc

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	bq "github.com/Braidplane/braidplane-core/pkg/connector/bigquery"
	workspace "github.com/Braidplane/braidplane-core/pkg/connector/googleworkspace"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func TestScopedDiscoveryWorkspaceRejectsPartialResults(t *testing.T) {
	s, ds, c := newProviderAccessFixture(t)
	ds.Type = model.DataSourceTypeGoogleWorkspace
	s.schemaMaxItems, s.schemaMaxBytes = 10, 1024
	ds.Config = []byte(`{"access_mode":"selected_files"}`)
	ds.Credential.Provider = "google_workspace"
	ds.Credential.Scopes = []string{"openid", "email", workspace.FileScope}
	c.resolveRuntimeFn = func(_ context.Context, p credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
		require.Equal(t, ds.Slug, p.Owner.DataSourceSlug)
		return credentialssvc.RuntimeCredential{
			Version:       p.ExpectedVersion,
			PlaintextJSON: []byte(`{"access_token":"synthetic","granted_scopes":["https://www.googleapis.com/auth/drive.file"]}`),
		}, nil
	}
	original := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = original })
	var paths []string
	var afterRead func()
	http.DefaultTransport = workspaceTransport(func(r *http.Request) (*http.Response, error) {
		require.Equal(t, "Bearer synthetic", r.Header.Get("Authorization"))
		paths = append(paths, r.URL.Path)
		if afterRead != nil {
			afterRead()
		}
		body := `{"id":"book","name":"Budget"}`
		if !strings.HasSuffix(r.URL.Path, "/book") {
			body = "invalid"
		}
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	ctx := t.Context()
	verify := func(ids ...string) (*workspace.Discovery, error) {
		return s.VerifyGoogleWorkspaceFiles(ctx, "acme", ds.Slug, model.SystemEventActor(), WorkspaceVerificationParams{FileIDs: ids, ExpectedRevision: ds.ConnectionTestRevision})
	}
	result, err := verify("book", "book")
	require.ErrorIs(t, err, ErrInvalidInput)
	require.Nil(t, result)
	require.Empty(t, paths)
	result, err = verify("book", "other")
	require.ErrorIs(t, err, xerror.ExecutionFailed())
	require.Nil(t, result)
	require.Equal(t, []string{"/drive/v3/files/book", "/drive/v3/files/other"}, paths)
	file, err := s.GetGoogleWorkspaceFile(ctx, "acme", ds.Slug, "other")
	require.ErrorIs(t, err, xerror.ExecutionFailed())
	require.Nil(t, file)
	result, err = s.ListGoogleWorkspaceFiles(ctx, "acme", ds.Slug, workspace.ListOptions{})
	require.ErrorIs(t, err, xerror.ExecutionFailed())
	require.Nil(t, result)
	// The Drive response fits, but its normalized metadata exceeds the byte limit.
	s.schemaMaxBytes = 32
	result, err = verify("book")
	require.ErrorIs(t, err, xerror.ExecutionUnavailable())
	require.Nil(t, result)
	s.schemaMaxBytes = 1024
	afterRead = func() { ds.ConnectionTestRevision++ }
	result, err = verify("book")
	require.ErrorIs(t, err, ErrConnectionTestConflict)
	require.Nil(t, result)
	afterRead = nil
	ctx = delegatedProviderAccessContext(t)
	result, err = verify("book")
	require.NoError(t, err)
	require.Len(t, result.Files, 1)
	require.Equal(t, "book", result.Files[0].FileID)
	ctx = t.Context()
	afterRead = func() {
		s.repo.(*testutil.FakeDataSourceRepo).FindBySlugFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*repods.DataSource, error) {
			return nil, ErrDataSourceNotFound
		}
	}
	result, err = verify("book")
	require.ErrorIs(t, err, ErrDataSourceNotFound)
	require.Nil(t, result)
}

type discoveryStateDB struct {
	postgres.DBTX
	err   error
	state string
}

func (db *discoveryStateDB) QueryRow(context.Context, string, ...any) pgx.Row {
	return sourceGrantRow(func(dst []any) error {
		if db.err != nil {
			return db.err
		}
		*dst[0].(*string) = db.state
		return nil
	})
}

func TestScopedDiscoveryMissingPreflightCannotReadSource(t *testing.T) {
	db := &discoveryStateDB{err: pgx.ErrNoRows}
	s := &service{txm: testutil.FakeTransactionManager{Tx: db}}
	worker := authorization.StandingPreflightWorker{JobID: 5}
	worker.Target.Org = "acme"
	ctx := authorization.WithQueuedJobID(t.Context(), worker.JobID)
	got, err := s.ReadStandingPreflightSchema(ctx, worker, "flows")
	require.ErrorIs(t, err, ErrDataSourceNotFound)
	require.Nil(t, got)
	db.err = context.Canceled
	got, err = s.ReadStandingPreflightSchema(ctx, worker, "flows")
	require.ErrorIs(t, err, xerror.Unexpected())
	require.Nil(t, got)
}

func TestScopedDiscoverySnowflakeRequiresActivationState(t *testing.T) {
	s, ds, c := newProviderAccessFixture(t)
	db := &discoveryStateDB{err: context.Canceled}
	s.txm = testutil.FakeTransactionManager{Tx: db}
	s.snowflakeWIFIssuer = "https://issuer.example.test"
	ds.Type = model.DataSourceTypeSnowflake
	ds.Config = []byte(`{"account":"example","warehouse":"COMPUTE","database":"DATA","schema":"PUBLIC","role":"READER"}`)
	creds := []byte(`{"auth_type":"workload_identity"}`)
	c.credentials["flows"] = creds
	ctx := t.Context()
	require.ErrorIs(t, s.checkSnowflakeActivationState(ctx, db, "acme", ds, creds), context.Canceled)
	require.ErrorIs(t, s.syncSnowflakeWIF(ctx, db, "acme", ds, creds, true), context.Canceled)
	read := func(want error) {
		t.Helper()
		got, err := s.GetSnowflakeOnboarding(ctx, "acme", ds.Slug)
		require.ErrorIs(t, err, want)
		require.Nil(t, got)
	}
	read(xerror.InvalidInput(xerror.DataSource))
	ds.Config = []byte(`{"account":"example","warehouse":"COMPUTE","database":"DATA","schema":"PUBLIC","role":"READER","wif_objects":[{"name":"EVENTS","privilege":"SELECT"}]}`)
	read(context.Canceled)
	s.snowflakeWIFIssuer = "http://issuer.example.test"
	read(xerror.Unavailable(xerror.DataSource))
	s.snowflakeWIFIssuer = "https://issuer.example.test"
	db.err = nil
	db.state = "ready"
	require.ErrorIs(t, s.checkSnowflakeActivationState(ctx, db, "acme", ds, creds), ErrConnectionTestConflict)
	db.state = "disabled"
	require.NoError(t, s.checkSnowflakeActivationState(ctx, db, "acme", ds, creds))
}

func TestScopedDiscoveryImportStopsWhenSourceDisappears(t *testing.T) {
	s, ds, c := newProviderAccessFixture(t)
	s.schemaRepo = testutil.NewFakeSchemaMetadataRepo()
	args := jobs.DataSourceSchemaImportArgs{
		OrganizationSlug: "acme", DataSourceSlug: ds.Slug, AttemptID: "attempt-a",
		Provider: &jobs.SchemaImportProvider{CredentialVersion: "grant/original"},
	}
	s.repo.(*testutil.FakeDataSourceRepo).FindBySlugFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*repods.DataSource, error) {
		return nil, ErrDataSourceNotFound
	}
	payload := []byte("synthetic")
	c.resolveRuntimeFn = func(_ context.Context, p credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
		require.Equal(t, args.Provider.CredentialVersion, p.ExpectedVersion)
		return credentialssvc.RuntimeCredential{PlaintextJSON: payload, Version: "grant/renewed"}, nil
	}
	schema, version, err := s.introspectPinnedSchema(t.Context(), 0, args, ds)
	require.ErrorIs(t, err, ErrDataSourceNotFound)
	require.Nil(t, schema)
	require.Equal(t, "grant/renewed", version)
	require.Equal(t, make([]byte, len("synthetic")), payload)
}

func TestScopedDiscoveryBigQueryConsentRejectsStaleRevision(t *testing.T) {
	s, ds, _ := newProviderAccessFixture(t)
	ds.Type = model.DataSourceTypeBigQuery
	ds.Credential.Provider = "bigquery"
	ds.Credential.Scopes = []string{"openid", "email", bq.ReadOnlyScope}
	source, err := toDataSourceFromRepo(ds)
	require.NoError(t, err)
	require.True(t, source.CanRequestBigQueryWrites())
	install := credentialssvc.CredentialInstall{
		Owner:                  credentialssvc.CredentialOwner{OrgSlug: "acme", DataSourceSlug: ds.Slug},
		ExpectedCredentialSlug: ds.Credential.Slug, ExpectedSourceRevision: new(int64),
	}
	ds.ConnectionTestRevision++
	require.ErrorIs(t, s.validateBigQueryWrites(t.Context(), install, credentialssvc.RuntimeCredential{}), ErrConnectionTestConflict)
	repo := s.repo.(*testutil.FakeDataSourceRepo)
	repo.SetReadOnlyFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug, bool) error { return nil }
	repo.MarkTestSuccessFn = func(_ context.Context, _ postgres.DBTX, org, source slug.Slug, p *repods.MarkTestSuccessParams) (*repods.DataSource, error) {
		require.Equal(t, ds.ConnectionTestRevision, p.ExpectedRevision)
		return nil, ErrConnectionTestConflict
	}
	require.ErrorIs(t, s.finalizeBigQueryWrites(t.Context(), install), ErrConnectionTestConflict)
}

package datasourcessvc

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/connector/filedata"
	httpconnector "github.com/Braidplane/braidplane-core/connector/http"
	"github.com/Braidplane/braidplane-core/connector/hubspot"
	"github.com/Braidplane/braidplane-core/connector/stripe"
	workspace "github.com/Braidplane/braidplane-core/pkg/connector/googleworkspace"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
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

func TestProviderAccessSchemaRoundTripAndInvalidPayloads(t *testing.T) {
	for _, kind := range []model.DataSourceType{"postgres", "mongodb", "http", "git", "hubspot", "example-co/feed"} {
		empty, err := emptySchemaForType(kind)
		require.NoError(t, err)
		raw, err := json.Marshal(empty)
		require.NoError(t, err)
		got, err := decodeSchemaJSON(raw)
		require.NoError(t, err)
		require.Equal(t, empty, got)
	}
	for _, family := range []SchemaType{SchemaTypeSpreadsheet, SchemaTypeSQL, SchemaTypeHTTP, SchemaTypeDocument, SchemaTypeFile, SchemaTypeObjectAPI} {
		raw, err := json.Marshal(schemaEnvelope{SchemaType: family, Payload: json.RawMessage("[]")})
		require.NoError(t, err)
		got, err := decodeSchemaJSON(raw)
		require.ErrorIs(t, err, xerror.Unexpected())
		require.Nil(t, got)
	}
	got, err := decodeSchemaJSON([]byte(`{"schema_type":"spreadsheet","type":"google_workspace","payload":{"worksheets":[]}}`))
	require.NoError(t, err)
	require.Equal(t, SchemaTypeSpreadsheet, got.SchemaType())
	require.Equal(t, "google_workspace", got.VendorType())
	unknown := model.DataSourceType("missing")
	_, err = adapterForType(unknown)
	require.ErrorIs(t, err, ErrInvalidDataSourceType)
	_, err = schemaFromSQL(unknown, nil)
	require.ErrorIs(t, err, ErrInvalidDataSourceType)
	_, err = schemaFromDocument(unknown, nil)
	require.ErrorIs(t, err, ErrInvalidDataSourceType)
	_, err = schemaFromHTTP(unknown, &httpconnector.HTTPSchema{})
	require.ErrorIs(t, err, ErrInvalidDataSourceType)
	_, err = schemaFromFileConnector(unknown, &filedata.Schema{})
	require.ErrorIs(t, err, ErrInvalidDataSourceType)
	_, err = schemaFromHubSpot(unknown, &hubspot.Schema{})
	require.ErrorIs(t, err, ErrInvalidDataSourceType)
	_, err = schemaFromHubSpot(model.DataSourceTypeUnknown, nil)
	require.ErrorIs(t, err, ErrInvalidDataSourceType)
	for _, kind := range []model.DataSourceType{"bigquery", "s3", "stripe"} {
		adapter, err := adapterForType(kind)
		require.NoError(t, err)
		_, err = adapter.introspect(t.Context(), nil, kind)
		require.ErrorIs(t, err, ErrSchemaIntrospectionUnsupported)
	}
	_, err = schemaFromStripe("stripe", nil)
	require.ErrorIs(t, err, ErrSchemaIntrospectionUnsupported)
}

func TestProviderAccessRegisteredOperationsPreserveColumnMetadata(t *testing.T) {
	got := registeredSchema("example-co/feed", []connector.ReadOperation{{Key: "orders", Label: "Orders", Columns: []connector.Field{{Key: "id", Label: "Identifier", Type: "string"}}}})
	require.Equal(t, Schema[ObjectAPISchemaPayload]{SchemaTypeValue: SchemaTypeObjectAPI, Type: "example-co/feed", Payload: ObjectAPISchemaPayload{Objects: []SchemaObjectAPIObject{{
		Name: "orders", Label: "Orders", Fields: []SchemaObjectAPIField{{Name: "id", Label: "Identifier", Type: "string"}}, Operations: []SchemaObjectAPIOperation{{Name: "orders", Label: "Orders"}},
	}}}}, got)
}

func TestProviderAccessWorkspaceRenewalPinsRevisionAndAccount(t *testing.T) {
	s, ds, c := newProviderAccessFixture(t)
	ctx := delegatedProviderAccessContext(t)
	ds.Type = model.DataSourceTypeGoogleWorkspace
	ds.Config = []byte(`{"access_mode":"selected_files"}`)
	ds.Credential.Provider = "google_workspace"
	ds.Credential.Scopes = []string{"openid", "email", workspace.FileScope}
	version := schemaProviderVersion(ds)
	require.NotEmpty(t, version)
	pin := &jobs.SchemaImportProvider{WorkspaceAccountID: "other", ConfigDigest: schemaProviderConfig(ds), CredentialVersion: version}
	require.False(t, schemaProviderMatches(ds, pin, version, true))
	pin.WorkspaceAccountID = ds.Credential.Account.ID
	require.True(t, schemaProviderMatches(ds, pin, version, true))
	admitted := *ds
	oldCredential := *ds.Credential
	admitted.Credential = &oldCredential
	ds.Credential.UpdatedAt = ds.Credential.UpdatedAt.Add(time.Minute)
	renewed := schemaProviderVersion(ds)
	require.False(t, schemaProviderMatches(ds, pin, renewed, true))
	ds.ConnectionTestRevision++
	require.True(t, schemaProviderMatches(ds, pin, renewed, true))
	pin.CredentialVersion = "other/version"
	require.False(t, schemaProviderMatches(ds, pin, renewed, true))
	var payload []byte
	c.resolveRuntimeFn = func(_ context.Context, p credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
		require.Equal(t, version, p.ExpectedVersion)
		require.Equal(t, slug.Slug("acme"), p.Owner.OrgSlug)
		payload = []byte("renewed")
		return credentialssvc.RuntimeCredential{PlaintextJSON: payload, Version: renewed}, nil
	}
	guarded, raw, err := s.workspaceCredential(ctx, "acme", &admitted)
	require.NoError(t, err)
	require.Equal(t, []byte("renewed"), raw)
	ds.Credential.Account.ID = "changed"
	require.ErrorIs(t, providercall.Check(guarded), authorization.ErrDelegatedAuthorizationChanged)
	_, raw, err = s.workspaceCredential(ctx, "acme", &admitted)
	require.ErrorIs(t, err, authorization.ErrDelegatedAuthorizationChanged)
	require.Nil(t, raw)
	require.Equal(t, make([]byte, len(payload)), payload)
	ds.Credential.Scopes = []string{workspace.FileScope}
	_, _, err = s.workspaceCredential(ctx, "acme", ds)
	require.ErrorIs(t, err, authorization.ErrDelegatedAuthorizationChanged)
}

func TestProviderAccessWorkspaceDiscoveryAndConsentFailures(t *testing.T) {
	s, ds, c := newProviderAccessFixture(t)
	ctx := t.Context()
	_, err := s.GetGoogleWorkspaceFile(ctx, "acme", "flows", "file")
	require.ErrorIs(t, err, ErrInvalidInput)
	ds.Type = model.DataSourceTypeGoogleWorkspace
	_, err = s.GetGoogleWorkspaceWorksheets(ctx, "acme", "flows", "file")
	require.ErrorIs(t, err, xerror.ValidationFailed())
	ds.Config = []byte(`{"access_mode":"selected_files"}`)
	_, err = s.ListGoogleWorkspaceFiles(ctx, "acme", "flows", workspace.ListOptions{DriveID: "bad/id"})
	require.ErrorIs(t, err, xerror.ValidationFailed())
	c.credentials["flows"] = []byte("{")
	_, err = s.ListGoogleWorkspaceFiles(ctx, "acme", "flows", workspace.ListOptions{})
	require.ErrorIs(t, err, xerror.InvalidCredentials())
	_, err = s.VerifyGoogleWorkspaceFiles(ctx, "acme", "flows", model.SystemEventActor(), WorkspaceVerificationParams{FileIDs: []string{"bad/id"}})
	require.ErrorIs(t, err, xerror.ValidationFailed())
	require.ErrorIs(t, decodeWorkspacePending([]byte("{} {}")), ErrInvalidInput)
	install := credentialssvc.CredentialInstall{Owner: credentialssvc.CredentialOwner{OrgSlug: "acme", DataSourceSlug: "flows"}, ExpectedSourceRevision: new(int64)}
	tokens := credentialssvc.OAuthTokenSet{}
	require.ErrorIs(t, s.validateWorkspaceConsent(ctx, install, tokens), ErrInvalidInput)
	require.ErrorIs(t, s.finalizeWorkspaceConsent(ctx, install, tokens), ErrInvalidInput)
	install.RequestedScopes = []string{workspace.FileScope}
	repo := s.repo.(*testutil.FakeDataSourceRepo)
	repo.UpdateFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug, *repods.UpdateParams) (*repods.DataSource, error) {
		return nil, context.Canceled
	}
	require.ErrorIs(t, s.finalizeWorkspaceConsent(ctx, install, tokens), context.Canceled)
	repo.FindBySlugFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*repods.DataSource, error) {
		return nil, ErrDataSourceNotFound
	}
	require.ErrorIs(t, s.validateWorkspaceConsent(ctx, install, tokens), ErrDataSourceNotFound)
	require.ErrorIs(t, s.finalizeWorkspaceConsent(ctx, install, tokens), ErrDataSourceNotFound)
	_, err = s.GetGoogleWorkspacePicker(ctx, "acme", "flows")
	require.ErrorIs(t, err, ErrDataSourceNotFound)
	_, err = s.GetGoogleWorkspaceFile(ctx, "acme", "flows", "file")
	require.ErrorIs(t, err, ErrDataSourceNotFound)
}

func TestProviderAccessSchemaImportRejectsExpiredAndMismatchedGrants(t *testing.T) {
	s, ds, c := newProviderAccessFixture(t)
	s.schemaRepo = testutil.NewFakeSchemaMetadataRepo()
	ctx := t.Context()
	version := schemaProviderVersion(ds)
	pin := &jobs.SchemaImportProvider{GitLabAccountID: "other", ConfigDigest: schemaProviderConfig(ds), CredentialVersion: version}
	args := jobs.DataSourceSchemaImportArgs{OrganizationSlug: "acme", DataSourceSlug: "flows", Provider: pin, Delegated: true}
	require.ErrorIs(t, s.verifySchemaProvider(ctx, args, version, true), authorization.ErrQueuedAuthorityLost)
	pin.GitLabAccountID = ds.Credential.Account.ID
	require.NoError(t, s.verifySchemaProvider(ctx, args, version, true))
	ds.Credential.AccessTokenExpiresAt = new(time.Now().Add(-time.Hour))
	require.ErrorIs(t, s.verifySchemaProvider(ctx, args, version, true), authorization.ErrQueuedAuthorityLost)
	for _, kind := range []model.DataSourceType{"hubspot", "stripe", "git", "mongodb", "snowflake", "google_workspace", "bigquery"} {
		ds.Type = kind
		require.Empty(t, schemaProviderVersion(ds), kind)
	}
	require.Empty(t, importProviderVersion(ds, false))
	require.False(t, supportsDelegatedSchema("example-co/feed"))
	ds.Credential.Kind = "static_secret"
	version = importProviderVersion(ds, false)
	require.NotEmpty(t, version)
	pin = &jobs.SchemaImportProvider{BigQuery: true, BigQueryAccountID: "other", ConfigDigest: schemaProviderConfig(ds), CredentialVersion: version}
	require.False(t, schemaProviderMatches(ds, pin, version, false))
	args.Provider = pin
	args.Delegated = false
	c.resolveRuntimeFn = func(context.Context, credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
		return credentialssvc.RuntimeCredential{}, credentialssvc.ErrRuntimeCredentialChanged
	}
	_, _, err := s.introspectPinnedSchema(ctx, 0, args, ds)
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	args.StandingPreflight = true
	require.ErrorIs(t, s.runAuthorizedSchemaImport(ctx, args, func(context.Context) error { return nil }), authorization.ErrQueuedDelegationDenied)
	_, err = (ServiceWithLogging{_base: s}).ReadStandingPreflightSchema(ctx, authorization.StandingPreflightWorker{JobID: 1}, "flows")
	require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
}

func TestProviderAccessConnectionFailuresPreserveTypedErrors(t *testing.T) {
	s, ds, c := newProviderAccessFixture(t)
	ctx := t.Context()
	_, err := StripeOAuthProvider([]byte(`{"mode":"invalid"}`))
	require.ErrorIs(t, err, ErrInvalidInput)
	require.ErrorIs(t, s.validateStaticConfigAndCredentials("stripe", []byte("{}"), []byte(`{"api_key":"synthetic"}`)), ErrInvalidInput)
	require.ErrorIs(t, s.validateStaticConfigAndCredentials("stripe", []byte(`{"mode":"test"}`), []byte(`{"api_key":7}`)), xerror.InvalidCredentials())
	require.ErrorIs(t, checkSnowflakeActivationReview("acme", ds, "", ""), ErrDataSourceNotFound)
	ds.Type = model.DataSourceTypeSnowflake
	_, err = s.GetSnowflakeOnboarding(ctx, "acme", "flows")
	require.ErrorIs(t, err, ErrDataSourceNotFound)
	s.snowflakeWIFIssuer = "https://issuer.example"
	require.ErrorIs(t, s.syncSnowflakeWIF(ctx, nil, "acme", ds, nil, false), ErrInvalidInput)
	_, err = s.testAfterSave(ctx, "acme", ds, nil)
	require.ErrorIs(t, err, ErrInvalidInput)
	require.ErrorIs(t, s.checkSnowflakeActivationState(ctx, nil, "acme", ds, nil), ErrInvalidInput)
	require.ErrorIs(t, s.checkSnowflakeActivationState(ctx, nil, "acme", ds, []byte("{}")), ErrDataSourceNotFound)
	c.credentials["flows"] = []byte("{}")
	_, err = s.GetSnowflakeOnboarding(ctx, "acme", "flows")
	require.ErrorIs(t, err, ErrDataSourceNotFound)
	ds.Type = model.DataSourceTypeBigQuery
	install := credentialssvc.CredentialInstall{Owner: credentialssvc.CredentialOwner{OrgSlug: "acme", DataSourceSlug: "flows"}}
	validate := func() error { return s.validateBigQueryWrites(ctx, install, credentialssvc.RuntimeCredential{}) }
	finalize := func() error { return s.finalizeBigQueryWrites(ctx, install) }
	ds.IsActive = false
	require.ErrorIs(t, finalize(), ErrConnectionTestConflict)
	ds.IsActive = true
	repo := s.repo.(*testutil.FakeDataSourceRepo)
	repo.SetReadOnlyFn = func(_ context.Context, _ postgres.DBTX, org, source slug.Slug, readOnly bool) error {
		require.False(t, readOnly)
		require.Equal(t, install.Owner.OrgSlug, org)
		require.Equal(t, install.Owner.DataSourceSlug, source)
		return context.Canceled
	}
	require.ErrorIs(t, finalize(), context.Canceled)
	ds.Credential.Kind = "unknown"
	require.ErrorIs(t, validate(), xerror.Unexpected())
	require.ErrorIs(t, checkWriteModeReview("acme", ds, "old"), xerror.Unexpected())
	ds.Type = model.DataSourceTypeSnowflake
	require.ErrorIs(t, checkSnowflakeActivationReview("acme", ds, "old", "issuer"), xerror.Unexpected())
	repo.FindBySlugFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*repods.DataSource, error) {
		return nil, ErrDataSourceNotFound
	}
	require.ErrorIs(t, validate(), ErrDataSourceNotFound)
	require.ErrorIs(t, finalize(), ErrDataSourceNotFound)
}

// The test service allows fixture lookups and setup hooks, but cannot supply real provider results.
func TestProviderAccessNoopServiceAllowsSetupButWithholdsResults(t *testing.T) {
	s := NewNoopService()
	ctx := t.Context()
	org, source := slug.Slug("acme"), slug.Slug("flows")
	actor := model.SystemEventActor()
	ds, err := s.FindBySlug(ctx, org, source)
	require.NoError(t, err)
	require.Equal(t, &DataSource{Slug: source}, ds)
	require.NoError(t, s.AttachOrganizationGitLabConnection(ctx, org, source, actor))
	require.NoError(t, s.EnsureProofWebhook(ctx, org, source))
	require.NoError(t, NewNoopGitLabWebhookManager().Ensure(ctx, org, source, nil, nil))
	unavailable := xerror.Unavailable(xerror.DataSource)
	require.ErrorIs(t, s.TestConnection(ctx, org, nil), unavailable)
	require.ErrorIs(t, s.TestExistingConnection(ctx, org, source), unavailable)
	require.ErrorIs(t, s.RecordCredentialLifecycleEvent(ctx, org, source, actor, model.EventActionUpdate), unavailable)
	require.ErrorIs(t, s.Delete(ctx, org, source, actor), unavailable)
	require.ErrorIs(t, s.Restore(ctx, org, source, actor), unavailable)
	unavailableResult := func(value any, err error) {
		t.Helper()
		require.ErrorIs(t, err, unavailable)
		require.Empty(t, value)
	}
	unavailableResult(s.Create(ctx, org, actor, nil))
	unavailableResult(s.StartProviderDataSourceInstall(ctx, org, actor, "gitlab", nil))
	unavailableResult(s.ListProviderRepositories(ctx, org, source))
	unavailableResult(s.SelectProviderRepository(ctx, org, source, actor, SelectProviderRepositoryParams{}))
	unavailableResult(s.ListByOrg(ctx, org, model.ListRequest{}))
	unavailableResult(s.Update(ctx, org, source, actor, nil))
	unavailableResult(s.UpdateCredentials(ctx, org, source, actor, nil))
	unavailableResult(s.CompleteProviderOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{}))
	unavailableResult(s.ValidateCredentialLifecycle(ctx, org, source, actor, model.EventActionUpdate))
	unavailableResult(s.ListBranches(ctx, org, source))
	unavailableResult(s.IntrospectSchema(ctx, org, source))
	unavailableResult(s.RefreshSchema(ctx, org, source, actor))
	unavailableResult(s.ExecuteQueuedSchemaImport(ctx, jobs.DataSourceSchemaImportArgs{}))
	unavailableResult(s.ResolveGitAuth(ctx, org, source))
	unavailableResult(s.ResolveGitExecutionAuth(ctx, org, source))
	unavailableResult(s.GetSnowflakeOnboarding(ctx, org, source))
	unavailableResult(s.ListGoogleWorkspaceFiles(ctx, org, source, workspace.ListOptions{}))
	unavailableResult(s.GetGoogleWorkspacePicker(ctx, org, source))
	unavailableResult(s.VerifyGoogleWorkspaceFiles(ctx, org, source, actor, WorkspaceVerificationParams{}))
	unavailableResult(s.ConnectHTTPOAuth(ctx, org, source, actor, false))
	unavailableResult(s.CreateProvisioned(ctx, org, actor, nil, nil))
	file, err := s.GetGoogleWorkspaceFile(ctx, org, source, "file")
	require.ErrorIs(t, err, ErrInvalidInput)
	require.Empty(t, file)
	sheets, err := s.GetGoogleWorkspaceWorksheets(ctx, org, source, "file")
	require.ErrorIs(t, err, ErrInvalidInput)
	require.Empty(t, sheets)
	logged := ServiceWithLogging{_base: s}
	require.False(t, logged.SupportsDelegatedGitBranchListing())
	require.ErrorIs(t, logged.EnsureDelegatedProofWebhook(ctx, org, source, "42"), unavailable)
	_, _, _, err = logged.PrepareDelegatedProjectSource(ctx, org, DelegatedGitProjectSource{})
	require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
	_, err = logged.ReadStandingPreflightSchema(ctx, authorization.StandingPreflightWorker{}, source)
	require.ErrorIs(t, err, ErrDelegatedSchemaUnavailable)
}

func TestProviderAccessSchemaDiscoveryHonorsCancellationAndRecordIdentity(t *testing.T) {
	s, ds, _ := newProviderAccessFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := s.projectStripeSchema(ctx)
	require.ErrorIs(t, err, context.Canceled)
	_, err = (stripeAdapter{}).introspect(ctx, &stripe.Connector{}, "stripe")
	require.ErrorIs(t, err, context.Canceled)
	ds.Type = "stripe"
	ds.Config = []byte(`{"mode":"test"}`)
	require.Empty(t, schemaProviderVersion(ds))
	args := jobs.DataSourceSchemaImportArgs{Delegated: true, StandingPreflight: true, Provider: &jobs.SchemaImportProvider{Stripe: true}}
	_, _, err = s.introspectPinnedSchema(t.Context(), 0, args, ds)
	require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
	catalog, err := schemaFromHubSpot("hubspot", &hubspot.Schema{Objects: []hubspot.ObjectSchema{{Name: "contacts", Properties: []hubspot.PropertySchema{{Name: hubspot.RecordIDFieldName}}}}})
	require.NoError(t, err)
	object := catalog.(Schema[ObjectAPISchemaPayload]).Payload.Objects[0]
	require.Equal(t, []SchemaObjectAPIField{hubSpotRecordIDObjectAPIField()}, object.Fields)
	empty, err := emptySchemaForType("hubspot")
	require.NoError(t, err)
	require.Nil(t, sourceSchemaDriftReport("flows", nil, catalog))
	report := sourceSchemaDriftReport("flows", empty, catalog)
	require.NotNil(t, report)
	require.Len(t, report.Changes, 1)
	require.Equal(t, "addition", report.Changes[0].Kind)
	require.Empty(t, flattenSourceSchema(Schema[SpreadsheetSchemaPayload]{SchemaTypeValue: SchemaTypeSpreadsheet}))
}

func TestProviderAccessConnectionPolicyRejectsInvalidSettings(t *testing.T) {
	s, ds, c := newProviderAccessFixture(t)
	ctx := t.Context()
	_, err := s.CreateProvisioned(ctx, "acme", model.SystemEventActor(), &CreateParams{}, nil)
	require.ErrorIs(t, err, ErrInvalidInput)
	require.Equal(t, credentialssvc.ErrProviderRefreshUnavailable.Message(), ConnectionTestDiagnostic(credentialssvc.ErrProviderRefreshUnavailable.Detail("private provider details")))
	require.Equal(t, "This connection configuration is not supported. Check the connector settings.", ConnectionTestDiagnostic(xerror.Unsupported(xerror.DataSource)))
	ds.Type = "http"
	ds.Config = []byte("null")
	_, err = s.connectionTimeoutConfig(ds, 30)
	require.ErrorIs(t, err, ErrInvalidInput)
	_, err = s.connectionTimeoutConfig(ds, 301)
	require.ErrorIs(t, err, ErrInvalidInput)
	disabled, err := connector.NewRegistry([]string{}, nil)
	require.NoError(t, err)
	s.connectorRegistry = disabled
	_, err = s.connectionTimeoutConfig(ds, 30)
	require.ErrorIs(t, err, connector.ErrConnectorUnavailable)
	ds.Type = "google_workspace"
	_, _, err = s.workspaceCredential(delegatedProviderAccessContext(t), "acme", ds)
	require.ErrorIs(t, err, connector.ErrConnectorUnavailable)
	s.connectorRegistry = nil
	ds.Config = []byte(`{"access_mode":"selected_files"}`)
	ds.Credential.Provider = "google_workspace"
	ds.Credential.Scopes = []string{"openid", "email", workspace.FileScope}
	c.resolveRuntimeFn = func(context.Context, credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
		return credentialssvc.RuntimeCredential{}, context.Canceled
	}
	_, _, err = s.workspaceCredential(delegatedProviderAccessContext(t), "acme", ds)
	require.ErrorIs(t, err, context.Canceled)
	ds.Type = "snowflake"
	s.snowflakeWIFIssuer = "https://issuer.example"
	ds.Config = []byte(`{"account":"example","warehouse":42}`)
	creds := []byte(`{"auth_type":"workload_identity"}`)
	require.ErrorIs(t, s.syncSnowflakeWIF(ctx, nil, "acme", ds, creds, false), ErrInvalidInput)
	c.resolveRuntimeFn = nil
	c.credentials["flows"] = creds
	_, err = s.GetSnowflakeOnboarding(ctx, "acme", "flows")
	require.ErrorIs(t, err, ErrInvalidInput)
	ds.Config = []byte("{")
	_, err = s.GetSnowflakeOnboarding(ctx, "acme", "flows")
	require.ErrorIs(t, err, ErrInvalidInput)
}

func TestProviderAccessSchemaImportChecksAttemptBeforeCredential(t *testing.T) {
	s, ds, _ := newProviderAccessFixture(t)
	ctx := t.Context()
	schemaRepo := testutil.NewFakeSchemaMetadataRepo()
	s.schemaRepo = schemaRepo
	args := jobs.DataSourceSchemaImportArgs{OrganizationSlug: "acme", DataSourceSlug: "flows", AttemptID: "attempt-a", Delegated: true}
	schemaRepo.FindCurrentAttemptFn = func(_ context.Context, _ postgres.DBTX, org, source slug.Slug, attempt string) (*repods.SchemaImportState, error) {
		require.Equal(t, args.OrganizationSlug, org)
		require.Equal(t, args.DataSourceSlug, source)
		require.Equal(t, args.AttemptID, attempt)
		return nil, ErrConnectionTestConflict
	}
	require.ErrorIs(t, s.verifySchemaProvider(ctx, args, "stale", false), ErrConnectionTestConflict)
	schemaRepo.FindCurrentAttemptFn = nil
	ds.Type = "github"
	ds.Config = []byte(providerAccessGitHubConfig)
	ds.Credential.Kind = "static_secret"
	version := schemaProviderVersion(ds)
	args.Provider = &jobs.SchemaImportProvider{GitHub: &model.GitHubFileReadBinding{InstallationID: 4, AccountID: 5}, ConfigDigest: schemaProviderConfig(ds), CredentialVersion: version}
	s.githubApps = &fakeGitHubAppManager{getErr: context.Canceled}
	require.ErrorIs(t, s.verifySchemaProvider(ctx, args, version, false), context.Canceled)
	ds.Type = "bigquery"
	ds.IsActive = false
	require.Empty(t, importProviderVersion(ds, false))
}

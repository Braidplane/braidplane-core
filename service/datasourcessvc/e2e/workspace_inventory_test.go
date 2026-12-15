package e2e

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/connector/filedata"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

type inventoryConnector struct {
	connector.Connector
	marker     string
	duringRead func()
}

func (c inventoryConnector) IntrospectSchema(context.Context) (*filedata.Schema, error) {
	if c.duringRead != nil {
		c.duringRead()
	}
	return &filedata.Schema{Files: []filedata.File{{Name: "Marker", ResourceID: c.marker, MIMEType: "text/plain"}}}, nil
}

type inventoryCredentials struct {
	credentialssvc.Service
	credentialssvc.ProviderRepositoryService
	beforeResolve func()
}

func (c *inventoryCredentials) ResolveRuntimeCredential(ctx context.Context, p credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
	if c.beforeResolve != nil {
		c.beforeResolve()
	}
	return c.Service.ResolveRuntimeCredential(ctx, p)
}

type workspaceInventoryProvider struct {
	workspaceOAuthStub
	onRefresh func() error
}

func (p *workspaceInventoryProvider) Refresh(_ context.Context, _ credentialssvc.RefreshParams) (credentialssvc.OAuthTokenSet, error) {
	if p.onRefresh != nil {
		return credentialssvc.OAuthTokenSet{}, p.onRefresh()
	}
	return p.exchange, nil
}

type failingInventoryDelete struct {
	repods.SchemaMetadataRepository
	failure error
}

func (r failingInventoryDelete) DeleteByDataSourceSlug(ctx context.Context, tx postgres.DBTX, org, source slug.Slug) error {
	if err := r.SchemaMetadataRepository.DeleteByDataSourceSlug(ctx, tx, org, source); err != nil {
		return err
	}
	return r.failure
}

func TestWorkspaceInventoryLifecycle(t *testing.T) {
	if testing.Short() {
		t.Skip("requires local PostgreSQL")
	}
	pool := e2edb.OpenPostgresPool(t, "Workspace file inventory")
	var actor model.EventActor
	const provider = "google_workspace"
	for _, action := range []string{"Reconnect", "SameAccount", "DuringResolution", "InFlight", "Revoke", "InvalidGrant", "LateInvalidGrant", "Delete", "LegacyRestore"} {
		t.Run(action, func(t *testing.T) {
			ctx := t.Context()
			stub := &workspaceInventoryProvider{}
			stub.authorizationURL = "https://google.test/consent"
			stub.exchange = credentialssvc.OAuthTokenSet{
				AccessToken: "first", RefreshToken: "refresh", ExpiresAt: time.Now().Add(time.Hour),
				Scopes:  []string{"openid", "email", "https://www.googleapis.com/auth/drive.file"},
				Account: credentialssvc.ProviderAccount{ID: "first-account"},
			}
			stack := datasourcee2e.NewStack(t, pool, credentialssvc.ProviderRegistry{provider: stub})
			credentials := &inventoryCredentials{
				Service:                   stack.Credentials,
				ProviderRepositoryService: stack.Credentials.(credentialssvc.ProviderRepositoryService),
			}
			stack.Credentials = credentials
			reject := false
			tester := datasourcee2e.ConnectionTestExecutorFunc(func(context.Context, datasourcessvc.ConnectionTestRequest) error {
				if reject {
					return datasourcessvc.ErrConnectionFailed
				}
				return nil
			})
			source := datasourcee2e.UniqueSlug(t, "workspace-files")
			producer := &capturingSchemaImportProducer{}
			dispatches := 0
			var marker string
			var duringRead func()
			svc := stack.ServiceWithConfig(t, datasourcee2e.ServiceConfig{
				ConnectionTester:     tester,
				SchemaImportProducer: producer,
				ConnectorFactory: func(context.Context, model.DataSourceType, []byte, []byte) (connector.Connector, error) {
					dispatches++
					return inventoryConnector{Connector: testutil.NewFakeSQLConnector(), marker: marker, duringRead: duringRead}, nil
				},
			})
			attempts := make(map[slug.Slug]jobs.DataSourceSchemaImportArgs)
			queue := func(org slug.Slug) jobs.DataSourceSchemaImportArgs {
				t.Helper()
				before := len(producer.calls)
				queued, err := svc.RefreshSchema(ctx, org, source, actor)
				require.NoError(t, err)
				require.True(t, queued.Enqueued)
				require.Len(t, producer.calls, before+1)
				return producer.calls[before]
			}
			saveInventory := func(org slug.Slug, id string) {
				t.Helper()
				marker = id
				ready, err := svc.ExecuteQueuedSchemaImport(ctx, queue(org))
				require.NoError(t, err)
				require.Equal(t, model.DataSourceSchemaImportStatusReady, ready.Status)
				attempts[org] = queue(org)
			}
			org, neighbor := datasourcee2e.UniqueSlug(t, "workspace-owner"), datasourcee2e.UniqueSlug(t, "workspace-neighbor")
			for _, tenant := range []slug.Slug{org, neighbor} {
				datasourcee2e.SeedOrganization(t, pool, tenant)
				member := datasourcee2e.SeedConsentMember(t, pool, tenant)
				if tenant == org {
					actor = member
				}
				pending, err := svc.StartProviderDataSourceInstall(ctx, tenant, member, provider, &datasourcessvc.StartProviderDataSourceInstallParams{
					Name: "Workspace", Slug: source, Type: model.DataSourceTypeGoogleWorkspace, ConfigJSON: []byte(`{"access_mode":"selected_files"}`),
				})
				require.NoError(t, err)
				pending.Install = datasourcee2e.AcceptWorkspaceReview(ctx, t, pool, credentials.Service, credentialssvc.CredentialOwner{OrgSlug: tenant, DataSourceSlug: source}, member, pending.Install)
				_, err = svc.CompleteProviderOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{Actor: member, Provider: provider, State: pending.Install.State, Code: "fixture"})
				require.NoError(t, err)
				saveInventory(tenant, tenant.String())
			}
			checkSaved := func(org slug.Slug, id string) {
				t.Helper()
				schema, err := svc.IntrospectSchema(ctx, org, source)
				require.NoError(t, err)
				files := schema.(datasourcessvc.Schema[datasourcessvc.FileSchemaPayload]).Payload.Files
				require.Len(t, files, 1)
				require.Equal(t, id, files[0].ResourceID)
				_, err = stack.SchemaRepo.FindCurrentImportAttemptByDataSourceSlug(ctx, pool, org, source, attempts[org].AttemptID)
				require.NoError(t, err)
			}
			checkSaved(org, org.String())
			pending := attempts[org]
			owner := credentialssvc.CredentialOwner{Kind: credentialssvc.CredentialOwnerKindDataSource, OrgSlug: org, DataSourceSlug: source}
			rotate := func() credentialssvc.CompleteOAuthCallbackParams {
				t.Helper()
				install, err := stack.Credentials.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{
					Actor: actor, Owner: owner, Provider: provider, Intent: credentialssvc.OAuthInstallIntentRotate, AccessMode: "selected_files",
				})
				require.NoError(t, err)
				install = datasourcee2e.AcceptWorkspaceReview(ctx, t, pool, credentials.Service, owner, actor, install)
				return credentialssvc.CompleteOAuthCallbackParams{Actor: actor, Provider: provider, State: install.State, Code: "fixture"}
			}
			switch action {
			case "Reconnect", "SameAccount", "DuringResolution", "InFlight":
				callback := rotate()
				if action == "Reconnect" {
					before := stack.FindDataSource(t, org, source)
					stub.exchange.Account.ID = "second-account"
					reject = true
					_, err := svc.CompleteProviderOAuthCallback(ctx, callback)
					require.ErrorIs(t, err, datasourcessvc.ErrConnectionFailed)
					checkSaved(org, org.String())
					reject = false
					// Fail after the delete to verify the entire callback rolls back.
					failure := xerror.Unexpected().Detail("injected inventory deletion failure")
					faulty := *stack
					faulty.SchemaRepo = failingInventoryDelete{stack.SchemaRepo, failure}
					_, err = faulty.Service(t, tester).CompleteProviderOAuthCallback(ctx, callback)
					require.ErrorIs(t, err, failure)
					checkSaved(org, org.String())
					after := stack.FindDataSource(t, org, source)
					require.Equal(t, before.Credential.Slug, after.Credential.Slug)
					require.Equal(t, before.ConnectionTestRevision, after.ConnectionTestRevision)
				}
				replace := func() {
					t.Helper()
					_, err := svc.CompleteProviderOAuthCallback(ctx, callback)
					require.NoError(t, err)
				}
				switch action {
				case "DuringResolution":
					// Swap grants after the worker's initial check, before runtime credential release.
					stub.exchange.Account.ID = "second-account"
					credentials.beforeResolve = replace
				case "InFlight":
					// The old response arrives after the new account is connected.
					stub.exchange.Account.ID = "second-account"
					duringRead = replace
				default:
					replace()
					credentials.beforeResolve = func() { t.Fatal("stale import requested a credential") }
				}
				beforeDispatch := dispatches
				skipped, err := svc.ExecuteQueuedSchemaImport(ctx, pending)
				require.NoError(t, err)
				require.True(t, skipped.Skipped)
				if action == "InFlight" {
					require.Equal(t, beforeDispatch+1, dispatches)
				} else {
					require.Equal(t, beforeDispatch, dispatches, "a stale import must not contact the replacement account")
				}
			case "Revoke":
				saved, err := svc.FindBySlug(ctx, org, source)
				require.NoError(t, err)
				tag := saved.Credential.GrantETag(owner)
				_, err = stack.Credentials.Revoke(ctx, credentialssvc.RevokeParams{Owner: owner, Actor: actor, ExpectedETag: &tag})
				require.NoError(t, err)
			case "InvalidGrant", "LateInvalidGrant":
				refresh := credentialssvc.RefreshGrantParams{Owner: owner, Actor: actor}
				_, err := stack.Credentials.Refresh(ctx, refresh)
				require.NoError(t, err)
				checkSaved(org, org.String())
				stub.onRefresh = func() error {
					if action == "LateInvalidGrant" {
						stub.exchange.Account.ID = "second-account"
						_, err := svc.CompleteProviderOAuthCallback(ctx, rotate())
						require.NoError(t, err)
						saveInventory(org, "replacement-import")
					}
					return credentialssvc.ErrProviderInvalidGrant
				}
				_, err = stack.Credentials.Refresh(ctx, refresh)
				if action == "LateInvalidGrant" {
					require.ErrorIs(t, err, credentialssvc.ErrOAuthGrantConflict)
					checkSaved(org, "replacement-import")
					require.True(t, stack.FindDataSource(t, org, source).IsActive)
					checkSaved(neighbor, neighbor.String())
					return
				}
				require.ErrorIs(t, err, credentialssvc.ErrProviderGrantRevoked)
			case "Delete":
				require.NoError(t, svc.Delete(ctx, org, source, actor))
				var remains bool
				require.NoError(t, pool.QueryRow(ctx, `SELECT EXISTS (
					SELECT 1 FROM schema_metadata sm
					JOIN data_sources ds ON sm.data_source_id = ds.id
					JOIN organizations o ON o.id = ds.organization_id
					WHERE o.slug = $1 AND ds.slug = $2
				)`, org, source).Scan(&remains))
				require.False(t, remains)
				require.NoError(t, svc.Restore(ctx, org, source, actor))
			case "LegacyRestore":
				// Old tombstones can retain inventory and an unfinished import.
				require.NoError(t, stack.Repo.Delete(ctx, pool, org, source))
				require.NoError(t, svc.Restore(ctx, org, source, actor))
			}
			checkSaved(neighbor, neighbor.String())
			_, err := stack.SchemaRepo.FindByDataSourceSlug(ctx, pool, org, source)
			require.ErrorIs(t, err, repods.ErrSchemaMetadataNotFound)
			ds, err := svc.FindBySlug(ctx, org, source)
			require.NoError(t, err)
			require.False(t, ds.SchemaCached)
			require.Equal(t, model.DataSourceSchemaImportStatusNotImported, ds.SchemaImportStatus)
			schema, err := svc.IntrospectSchema(ctx, org, source)
			require.NoError(t, err)
			require.Empty(t, schema.(datasourcessvc.Schema[datasourcessvc.FileSchemaPayload]).Payload.Files)
			_, err = stack.SchemaRepo.FindCurrentImportAttemptByDataSourceSlug(ctx, pool, org, source, pending.AttemptID)
			require.ErrorIs(t, err, repods.ErrSchemaImportAttemptNotCurrent)
			_, err = stack.SchemaRepo.MarkImportReadyByDataSourceSlug(ctx, pool, org, source, pending.AttemptID, time.Now())
			require.ErrorIs(t, err, repods.ErrSchemaImportAttemptNotCurrent)
		})
	}
}

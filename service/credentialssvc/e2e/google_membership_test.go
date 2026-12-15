package e2e

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/accountclosures"
	"github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/postgres/events"
	"github.com/Braidplane/braidplane-core/postgres/members"
	"github.com/Braidplane/braidplane-core/postgres/organizations"
	"github.com/Braidplane/braidplane-core/service/accountclosuresvc"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/eventssvc"
	"github.com/Braidplane/braidplane-core/service/memberssvc"
	"github.com/stretchr/testify/require"
)

func googleMemberScopes(provider string) []string {
	scope := "https://www.googleapis.com/auth/drive.file"
	if provider == "bigquery" {
		scope = "https://www.googleapis.com/auth/bigquery.readonly"
	}
	return []string{"openid", "email", scope}
}

func TestGoogleMembershipLifecycle(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL")
	}
	for _, provider := range []string{"google_workspace", "bigquery"} {
		for _, departure := range []string{"remove", "close", "delete-source"} {
			t.Run(provider+"/"+departure, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				pool := e2edb.OpenIsolatedPostgresPool(t, "Google consent lifecycle")
				org, source := slug.Slug("team"), slug.Slug("primary")
				placeholder := seedCredentialLifecycleDataSource(t, pool, org, source)
				seedDataSourceUsingCredential(t, pool, org, "sibling", placeholder)
				seedCredentialLifecycleDataSource(t, pool, "other", source)
				seedDataSourceUsingCredential(t, pool, org, "service-account", placeholder)
				alice := datasourcee2e.SeedConsentMember(t, pool, org)
				bob := datasourcee2e.SeedConsentMember(t, pool, org)
				other := datasourcee2e.SeedConsentMember(t, pool, "other")
				_, err := pool.Exec(ctx, `UPDATE data_sources SET type=$1`, provider)
				require.NoError(t, err)
				_, err = pool.Exec(ctx, `UPDATE credentials SET credential_type='bigquery' WHERE slug=$1 AND organization_id=(SELECT id FROM organizations WHERE slug=$2)`, placeholder, org)
				require.NoError(t, err)
				_, err = pool.Exec(ctx, `UPDATE data_sources SET type='bigquery' WHERE slug='service-account'`)
				require.NoError(t, err)
				tokens := credentialssvc.OAuthTokenSet{Scopes: googleMemberScopes(provider), AccessToken: "access", RefreshToken: "refresh", ExpiresAt: time.Now().Add(time.Hour), Account: credentialssvc.ProviderAccount{ID: "subject"}}
				stub := &fakeProviderAdapter{authURL: "https://fixture.test", exchange: tokens, refresh: tokens}
				stack := datasourcee2e.NewStack(t, pool, credentialssvc.ProviderRegistry{provider: stub})
				svc := stack.Credentials
				owner := credentialOwner(org, source)
				sibling := credentialOwner(org, "sibling")
				separate := credentialOwner("other", source)
				start := func(o credentialssvc.CredentialOwner, actor model.EventActor) credentialssvc.CompleteOAuthCallbackParams {
					install, err := svc.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{Owner: o, Actor: actor, Provider: provider, RequestedScopes: tokens.Scopes, Intent: credentialssvc.OAuthInstallIntentRotate})
					require.NoError(t, err)
					install = datasourcee2e.AcceptWorkspaceReview(ctx, t, pool, svc, o, actor, install)
					verify := func(context.Context, credentialssvc.CredentialInstall, credentialssvc.OAuthTokenSet) error {
						return nil
					}
					return credentialssvc.CompleteOAuthCallbackParams{Actor: actor, State: install.State, Provider: provider, Code: "code", ValidateWorkspace: verify, FinalizeWorkspace: verify}
				}
				connect := func(o credentialssvc.CredentialOwner, actor model.EventActor) {
					_, err := svc.CompleteOAuthCallback(ctx, start(o, actor))
					require.NoError(t, err)
				}
				resolve := func(o credentialssvc.CredentialOwner) error {
					_, err := svc.ResolveRuntimeCredential(ctx, credentialssvc.ResolveRuntimeCredentialParams{Owner: o})
					return err
				}
				_, err = svc.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{Owner: owner, Actor: other, Provider: provider, RequestedScopes: tokens.Scopes, Intent: credentialssvc.OAuthInstallIntentRotate})
				require.Error(t, err)
				connect(owner, alice)
				connect(sibling, bob)
				if departure == "remove" {
					_, err = members.NewRepository().Create(ctx, pool, &members.CreateParams{OrganizationSlug: "other", UserSlug: alice.UserSlugValue(), RoleSlug: "admin"})
					require.NoError(t, err)
					t.Cleanup(func() {
						require.NoError(t, members.NewRepository().DisconnectMemberGrants(context.Background(), pool, "other", alice.UserSlugValue()))
					})
					connect(separate, alice)
				} else {
					connect(separate, other)
				}
				pending := start(owner, alice)
				grant := storedDataSourceCredentialSlug(t, pool, org, source)
				txm := postgres.NewTransactionManager(pool)
				audit := eventtest.NewProducer(eventssvc.New(txm, events.New(), nil))
				memberService := memberssvc.New(txm, members.NewRepository(), nil, organizations.NewRepository(), nil, nil, nil, audit, "", nil)
				unrelated := datasourcee2e.SeedConsentMember(t, pool, org)
				require.NoError(t, memberService.RemoveMember(ctx, org, unrelated.UserSlugValue(), bob))
				before, err := svc.ResolveRuntimeCredential(ctx, credentialssvc.ResolveRuntimeCredentialParams{Owner: owner})
				require.NoError(t, err)
				_, err = pool.Exec(ctx, `DELETE FROM organization_members WHERE id=(SELECT member_id FROM credentials WHERE slug=$1)`, grant)
				require.ErrorContains(t, err, "credentials_organization_id_member_id_fkey")
				stub.firstRefreshStarted = make(chan struct{})
				stub.releaseFirstRefresh = make(chan struct{})
				release := sync.OnceFunc(func() { close(stub.releaseFirstRefresh) })
				defer release()
				done := make(chan error, 1)
				go func() { _, err := svc.Refresh(ctx, credentialssvc.RefreshGrantParams{Owner: owner}); done <- err }()
				select {
				case <-stub.firstRefreshStarted:
				case err := <-done:
					t.Fatalf("unexpected refresh completion: %v", err)
				case <-time.After(5 * time.Second):
					t.Fatal("refresh did not start")
				}
				switch departure {
				case "remove":
					require.NoError(t, memberService.RemoveMember(ctx, org, alice.UserSlugValue(), bob))
					_, err = members.NewRepository().Create(ctx, pool, &members.CreateParams{OrganizationSlug: org, UserSlug: alice.UserSlugValue(), RoleSlug: "admin"})
					require.NoError(t, err)
				case "close":
					client, err := queue.NewEnqueueOnly(pool)
					require.NoError(t, err)
					called := false
					hook := func(ctx context.Context, tx postgres.DBTX, id int32) error {
						called = true
						var ready bool
						err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM users WHERE id=$1) AND NOT EXISTS(SELECT 1 FROM organization_members WHERE user_id=$1) AND EXISTS(SELECT 1 FROM credentials WHERE slug=$2 AND status='revoked')`, id, grant).Scan(&ready)
						require.True(t, ready)
						return err
					}
					closure, err := accountclosuresvc.New(txm, accountclosures.Repository{}, audit, client, accountclosuresvc.WithBeforeDelete(hook))
					require.NoError(t, err)
					result, err := closure.Request(ctx, alice.UserSlugValue())
					require.NoError(t, err)
					require.Equal(t, accountclosuresvc.StateCompleted, result.State)
					require.True(t, called)
					replacement := datasourcee2e.SeedConsentMember(t, pool, org)
					_, err = pool.Exec(ctx, `UPDATE users SET email=$1 WHERE slug=$2`, alice.UserSlugValue().String()+"@example.test", replacement.UserSlugValue())
					require.NoError(t, err)
				case "delete-source":
					repo := datasources.New()
					require.NoError(t, repo.Delete(ctx, pool, org, source))
					require.NoError(t, repo.Restore(ctx, pool, org, source))
				}
				release()
				select {
				case err := <-done:
					require.Error(t, err)
				case <-ctx.Done():
					t.Fatal("refresh did not finish after departure")
				}
				require.Zero(t, storedOAuthGrantTokenPayloadLenByCredentialSlug(t, pool, org, grant))
				require.ErrorIs(t, resolve(owner), credentialssvc.ErrProviderGrantRevoked)
				_, err = svc.Refresh(ctx, credentialssvc.RefreshGrantParams{Owner: owner})
				require.ErrorIs(t, err, credentialssvc.ErrProviderGrantRevoked)
				_, err = svc.CompleteOAuthCallback(ctx, pending)
				require.Error(t, err)
				require.Equal(t, 3, stub.exchangeCalls)
				require.Empty(t, stub.revokedRefreshToken)
				require.Equal(t, 1, stub.refreshCalls)
				status, size := storedCredentialStatusAndPayloadLen(t, pool, org, placeholder)
				require.Equal(t, "active", status)
				require.Positive(t, size)
				current := stack.FindDataSource(t, org, source)
				require.Equal(t, "revoked", current.Credential.Status)
				require.False(t, current.IsActive)
				require.NoError(t, resolve(sibling))
				require.NoError(t, resolve(separate))
				connect(owner, bob)
				require.NoError(t, resolve(owner))
				_, err = svc.ResolveRuntimeCredential(ctx, credentialssvc.ResolveRuntimeCredentialParams{Owner: owner, ExpectedVersion: before.Version})
				require.ErrorIs(t, err, credentialssvc.ErrRuntimeCredentialChanged)
			})
		}
	}
}

func TestConcurrentGoogleSourceDeletesWaitForRefreshAndDisconnectLastAttachment(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	pool := e2edb.OpenPostgresPool(t, "shared Google credential")
	org := uniqueCredentialE2ESlug("shared-google")
	seedCredentialLifecycleDataSource(t, pool, org, "first")
	actor := datasourcee2e.SeedConsentMember(t, pool, org)
	_, err := pool.Exec(ctx, `UPDATE data_sources SET type='bigquery' WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1)`, org)
	require.NoError(t, err)
	tokens := credentialssvc.OAuthTokenSet{Scopes: googleMemberScopes("bigquery"), AccessToken: "fixture", RefreshToken: "refresh", ExpiresAt: time.Now().Add(time.Hour), Account: credentialssvc.ProviderAccount{ID: "subject"}}
	stack := datasourcee2e.NewStack(t, pool, credentialssvc.ProviderRegistry{"bigquery": &fakeProviderAdapter{authURL: "https://fixture.test", exchange: tokens}})
	install, err := stack.Credentials.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{
		Owner: credentialOwner(org, "first"), Actor: actor, Provider: "bigquery", RequestedScopes: googleMemberScopes("bigquery"), Intent: credentialssvc.OAuthInstallIntentRotate,
	})
	require.NoError(t, err)
	_, err = stack.Credentials.CompleteOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{
		Actor: actor, State: install.State, Provider: "bigquery", Code: "code",
	})
	require.NoError(t, err)
	grant := storedDataSourceCredentialSlug(t, pool, org, "first")
	seedDataSourceUsingCredential(t, pool, org, "second", grant)
	_, err = pool.Exec(ctx, `UPDATE data_sources SET type='bigquery' WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1)`, org)
	require.NoError(t, err)

	// Hold the same first lock as refresh finalization, then overlap both deletions.
	refresh, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = refresh.Rollback(context.Background()) }()
	_, err = refresh.Exec(ctx, `SELECT id FROM credentials WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1) AND slug=$2 FOR UPDATE`, org, grant)
	require.NoError(t, err)
	done := make(chan error, 2)
	for _, source := range []slug.Slug{"first", "second"} {
		name := org.String() + "-" + source.String()
		svc := datasourcee2e.NewStack(t, openNamedCredentialE2EPool(t, name)).Service(t, nil)
		go func() { done <- svc.Delete(ctx, org, source, actor) }()
		waitForCredentialSQLLock(t, ctx, pool, name, "LockDataSourceForUpdate")
	}
	_, err = refresh.Exec(ctx, `SELECT id FROM data_sources WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1) FOR UPDATE NOWAIT`, org)
	require.NoError(t, err)
	require.NoError(t, refresh.Commit(ctx))
	require.NoError(t, <-done)
	require.NoError(t, <-done)
	status, _ := storedCredentialStatusAndPayloadLen(t, pool, org, grant)
	require.Equal(t, "revoked", status)
	require.Zero(t, storedOAuthGrantTokenPayloadLenByCredentialSlug(t, pool, org, grant))
}

func TestGoogleCallbackWaitingForDepartureCannotExchange(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	pool := e2edb.OpenPostgresPool(t, "Google callback during removal")
	org := uniqueCredentialE2ESlug("pending-google")
	seedCredentialLifecycleDataSource(t, pool, org, "source")
	_, err := pool.Exec(ctx, `UPDATE data_sources SET type='bigquery' WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1)`, org)
	require.NoError(t, err)
	alice := datasourcee2e.SeedConsentMember(t, pool, org)
	bob := datasourcee2e.SeedConsentMember(t, pool, org)
	stub := &fakeProviderAdapter{authURL: "https://fixture.test"}
	svc := datasourcee2e.NewStack(t, openNamedCredentialE2EPool(t, org.String()), credentialssvc.ProviderRegistry{"bigquery": stub}).Credentials
	install, err := svc.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{
		Owner: credentialOwner(org, "source"), Actor: alice, Provider: "bigquery", RequestedScopes: googleMemberScopes("bigquery"), Intent: credentialssvc.OAuthInstallIntentRotate,
	})
	require.NoError(t, err)
	txm := postgres.NewTransactionManager(pool)
	audit := eventtest.NewProducer(eventssvc.New(txm, events.New(), nil))
	memberService := memberssvc.New(txm, members.NewRepository(), nil, organizations.NewRepository(), nil, nil, nil, audit, "", nil)
	done := make(chan error, 1)
	err = txm.RunInTx(ctx, func(removing context.Context, _ postgres.DBTX) error {
		if err := memberService.RemoveMember(removing, org, alice.UserSlugValue(), bob); err != nil {
			return err
		}
		go func() {
			_, err := svc.CompleteOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{
				Actor: alice, State: install.State, Provider: "bigquery", Code: "code",
			})
			done <- err
		}()
		waitForCredentialSQLLock(t, ctx, pool, org.String(), "LockMemberInstallOrganization")
		return nil
	})
	require.NoError(t, err)
	require.ErrorIs(t, <-done, credentialssvc.ErrOAuthStateInvalid)
	require.Zero(t, stub.exchangeCalls)
}

func TestWorkspaceDepartureDuringExchangeStopsVerification(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	pool := e2edb.OpenPostgresPool(t, "Workspace departure during exchange")
	org := uniqueCredentialE2ESlug("workspace-exchange")
	seedCredentialLifecycleDataSource(t, pool, org, "source")
	_, err := pool.Exec(ctx, `UPDATE data_sources SET type='google_workspace' WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1)`, org)
	require.NoError(t, err)
	alice := datasourcee2e.SeedConsentMember(t, pool, org)
	bob := datasourcee2e.SeedConsentMember(t, pool, org)
	stub := &fakeProviderAdapter{
		authURL: "https://fixture.test", firstExchangeStarted: make(chan struct{}), releaseFirstExchange: make(chan struct{}),
		exchange: credentialssvc.OAuthTokenSet{AccessToken: "fixture", RefreshToken: "refresh", ExpiresAt: time.Now().Add(time.Hour), Account: credentialssvc.ProviderAccount{ID: "subject"}},
	}
	stack := datasourcee2e.NewStack(t, pool, credentialssvc.ProviderRegistry{"google_workspace": stub})
	install, err := stack.Credentials.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{
		Owner: credentialOwner(org, "source"), Actor: alice, Provider: "google_workspace", Intent: credentialssvc.OAuthInstallIntentRotate,
	})
	require.NoError(t, err)
	install = datasourcee2e.AcceptWorkspaceReview(ctx, t, pool, stack.Credentials, credentialOwner(org, "source"), alice, install)
	done := make(chan error, 1)
	verify := func(context.Context, credentialssvc.CredentialInstall, credentialssvc.OAuthTokenSet) error {
		t.Error("workspace verification after membership removal")
		return nil
	}
	go func() {
		_, err := stack.Credentials.CompleteOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{
			Actor: alice, State: install.State, Provider: "google_workspace", Code: "code", ValidateWorkspace: verify, FinalizeWorkspace: verify,
		})
		done <- err
	}()
	select {
	case <-stub.firstExchangeStarted:
	case <-ctx.Done():
		close(stub.releaseFirstExchange)
		t.Fatal(ctx.Err())
	}
	audit := eventtest.NewProducer(eventssvc.New(stack.Txm, events.New(), nil))
	memberService := memberssvc.New(stack.Txm, members.NewRepository(), nil, organizations.NewRepository(), nil, nil, nil, audit, "", nil)
	err = memberService.RemoveMember(ctx, org, alice.UserSlugValue(), bob)
	close(stub.releaseFirstExchange)
	require.NoError(t, err)
	require.ErrorIs(t, <-done, credentialssvc.ErrOAuthStateInvalid)
}

func TestSourceDeletionWaitsForPendingGoogleConsent(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	pool := e2edb.OpenPostgresPool(t, "pending consent during deletion")
	org := uniqueCredentialE2ESlug("google-delete")
	seedCredentialLifecycleDataSource(t, pool, org, "source")
	_, err := pool.Exec(ctx, `UPDATE data_sources SET type='bigquery' WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1)`, org)
	require.NoError(t, err)
	actor := datasourcee2e.SeedConsentMember(t, pool, org)
	stack := datasourcee2e.NewStack(t, pool, credentialssvc.ProviderRegistry{"bigquery": &fakeProviderAdapter{authURL: "https://fixture.test"}})
	deleting := datasourcee2e.NewStack(t, openNamedCredentialE2EPool(t, org.String())).Service(t, nil)
	done := make(chan error, 1)
	var install credentialssvc.ProviderConnectorInstall
	err = stack.Txm.RunInTx(ctx, func(starting context.Context, _ postgres.DBTX) error {
		var startErr error
		install, startErr = stack.Credentials.StartOAuthInstall(starting, credentialssvc.StartOAuthInstallParams{
			Owner: credentialOwner(org, "source"), Actor: actor, Provider: "bigquery", RequestedScopes: googleMemberScopes("bigquery"), Intent: credentialssvc.OAuthInstallIntentRotate,
		})
		if startErr != nil {
			return startErr
		}
		go func() { done <- deleting.Delete(ctx, org, "source", actor) }()
		waitForCredentialSQLLock(t, ctx, pool, org.String(), "LockDataSourceForUpdate")
		return nil
	})
	require.NoError(t, err)
	require.NoError(t, <-done)
	require.NoError(t, stack.Repo.Restore(ctx, pool, org, "source"))
	_, err = stack.Credentials.FindOAuthInstall(ctx, credentialssvc.FindOAuthInstallParams{Provider: "bigquery", State: install.State})
	require.ErrorIs(t, err, credentialssvc.ErrOAuthStateInvalid)
}

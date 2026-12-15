package e2e

import (
	"context"
	"testing"
	"time"

	bq "github.com/Braidplane/braidplane-core/pkg/connector/bigquery"
	workspace "github.com/Braidplane/braidplane-core/pkg/connector/googleworkspace"
	"github.com/Braidplane/braidplane-core/service/credentialssvc/provider"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/stretchr/testify/require"
)

type googleRevokeFixture struct {
	*fakeProviderAdapter
	revoke func() error
}

func (f *googleRevokeFixture) Revoke(context.Context, credentialssvc.RevokeProviderGrantParams) error {
	return f.revoke()
}

func TestGoogleSourceDisconnection(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL")
	}
	pool := e2edb.OpenIsolatedPostgresPool(t, "Google source disconnection")
	for _, mode := range []struct {
		provider string
		write    bool
	}{{"google_workspace", false}, {"bigquery", false}, {"bigquery", true}} {
		name := mode.provider
		if mode.write {
			name += "-write"
		}
		for _, scenario := range []string{"delete", "legacy", "shared", "confirmed", "already_invalid", "unconfirmed", "replacement"} {
			t.Run(name+"/"+scenario, func(t *testing.T) {
				ctx := t.Context()
				org, source := uniqueCredentialE2ESlug("google"), slug.Slug("source")
				seedCredentialLifecycleDataSource(t, pool, org, source)
				actor := datasourcee2e.SeedConsentMember(t, pool, org)
				_, err := pool.Exec(ctx, `UPDATE data_sources SET type=$2, read_only=$3 WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1)`, org, mode.provider, !mode.write)
				require.NoError(t, err)
				scope := workspace.FileScope
				if mode.provider == "bigquery" {
					scope = bq.ReadOnlyScope
					if mode.write {
						scope = bq.FullScope
					}
				}
				tokens := credentialssvc.OAuthTokenSet{Scopes: []string{"openid", "email", scope}, AccessToken: "fixture", RefreshToken: "refresh", ExpiresAt: time.Now().Add(time.Hour), Account: credentialssvc.ProviderAccount{ID: "subject"}}
				stub := &googleRevokeFixture{fakeProviderAdapter: &fakeProviderAdapter{authURL: "https://fixture.test", exchange: tokens}}
				stack := datasourcee2e.NewStack(t, pool, credentialssvc.ProviderRegistry{mode.provider: stub})
				svc := stack.Credentials
				owner := credentialOwner(org, source)
				start := func() credentialssvc.CompleteOAuthCallbackParams {
					install, err := svc.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{Owner: owner, Actor: actor, Provider: mode.provider, Intent: credentialssvc.OAuthInstallIntentRotate, IncludeWriteScopes: mode.write, RequestedScopes: tokens.Scopes})
					require.NoError(t, err)
					install = datasourcee2e.AcceptWorkspaceReview(ctx, t, pool, svc, owner, actor, install)
					verify := func(context.Context, credentialssvc.CredentialInstall, credentialssvc.OAuthTokenSet) error {
						return nil
					}
					return credentialssvc.CompleteOAuthCallbackParams{Actor: actor, State: install.State, Provider: mode.provider, Code: "code", ValidateWorkspace: verify, FinalizeWorkspace: verify}
				}
				grant, err := svc.CompleteOAuthCallback(ctx, start())
				require.NoError(t, err)
				pending := start()
				_, err = pool.Exec(ctx, `UPDATE data_sources SET schema_import_status='importing',schema_import_attempt_id='old' WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1)`, org)
				require.NoError(t, err)
				calls := 0
				stub.revoke = func() error {
					calls++
					var size int
					err := pool.QueryRow(ctx, `SELECT octet_length(g.encrypted_token_set)
                        FROM credential_oauth_grants g JOIN credentials c ON c.id=g.credential_id
                        JOIN organizations o ON o.id=c.organization_id WHERE o.slug=$1 AND c.slug=$2`,
						org, grant.Credential.Slug).Scan(&size)
					require.NoError(t, err)
					require.Zero(t, size)
					interim, err := svc.Revoke(ctx, credentialssvc.RevokeParams{Owner: owner})
					require.ErrorIs(t, err, provider.ErrGoogleRevokeUnconfirmed)
					require.Equal(t, "unconfirmed", interim.OAuth.RevocationOutcome)
					switch scenario {
					case "already_invalid":
						return credentialssvc.ErrProviderInvalidGrant
					case "unconfirmed":
						return context.Canceled
					case "replacement":
						_, err := svc.CompleteOAuthCallback(ctx, start())
						require.NoError(t, err)
					}
					return nil
				}
				switch scenario {
				case "delete", "legacy", "shared":
					if scenario == "shared" {
						seedDataSourceUsingCredential(t, pool, org, "sibling", grant.Credential.Slug)
					}
					ds := stack.Service(t, nil)
					if scenario == "delete" {
						require.NoError(t, ds.Delete(ctx, org, source, actor))
					} else {
						softDeleteDataSource(t, pool, org, source)
					}
					require.NoError(t, ds.Restore(ctx, org, source, actor))
					require.Zero(t, calls)
					if scenario == "shared" {
						require.NotEqual(t, grant.Credential.Slug, storedDataSourceCredentialSlug(t, pool, org, source))
						require.Positive(t, storedGrantTokenPayloadLen(t, pool, org, "sibling"))
					} else {
						require.Zero(t, storedGrantTokenPayloadLen(t, pool, org, source))
						again, err := svc.Revoke(ctx, credentialssvc.RevokeParams{Owner: owner})
						require.NoError(t, err)
						require.Equal(t, "local_only", again.OAuth.RevocationOutcome)
					}
				default:
					params := credentialssvc.RevokeParams{Owner: owner, Actor: actor}
					_, err = svc.Revoke(ctx, params)
					require.ErrorIs(t, err, credentialssvc.ErrGrantReviewRequired)
					stale := "stale"
					params.ExpectedETag = &stale
					_, err = svc.Revoke(ctx, params)
					require.ErrorIs(t, err, credentialssvc.ErrOAuthGrantConflict)
					require.Positive(t, storedGrantTokenPayloadLen(t, pool, org, source))
					tag := grant.Credential.GrantETag(owner)
					params.ExpectedETag = &tag
					_, err = svc.Revoke(ctx, params)
					if scenario == "unconfirmed" || scenario == "replacement" {
						require.ErrorIs(t, err, provider.ErrGoogleRevokeUnconfirmed)
					} else {
						require.NoError(t, err)
					}
					if scenario == "replacement" {
						require.Positive(t, storedGrantTokenPayloadLen(t, pool, org, source))
						_, err = svc.Revoke(ctx, params)
						require.ErrorIs(t, err, credentialssvc.ErrOAuthGrantConflict)
						require.Equal(t, 1, calls)
						return
					}
					again, err := svc.Revoke(ctx, credentialssvc.RevokeParams{Owner: owner})
					if scenario == "unconfirmed" {
						require.ErrorIs(t, err, provider.ErrGoogleRevokeUnconfirmed)
					} else {
						require.NoError(t, err)
					}
					require.Equal(t, scenario, again.OAuth.RevocationOutcome)
					require.Equal(t, 1, calls)
				}
				ds := stack.FindDataSource(t, org, source)
				require.False(t, ds.IsActive)
				require.Equal(t, "not_imported", ds.SchemaImportStatus.String())
				_, err = svc.CompleteOAuthCallback(ctx, pending)
				require.Error(t, err)
				_, err = svc.Refresh(ctx, credentialssvc.RefreshGrantParams{Owner: owner})
				require.Error(t, err)
				require.Zero(t, stub.refreshCalls)
			})
		}
	}
}

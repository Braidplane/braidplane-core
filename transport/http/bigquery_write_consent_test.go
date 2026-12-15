package http

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/gofiber/fiber/v3"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/connector"
	bq "github.com/Braidplane/braidplane-core/pkg/connector/bigquery"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	testfakes "github.com/Braidplane/braidplane-core/pkg/testutil/fakes"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

func readOnlyBigQuerySource() *datasourcessvc.DataSource {
	return &datasourcessvc.DataSource{
		Slug: "warehouse", Type: model.DataSourceTypeBigQuery, ReadOnly: true, IsActive: true, ConnectionRevision: 9,
		Credential: &credentialssvc.CredentialMetadata{
			Slug: "original", Kind: credentialssvc.CredentialKindOAuth2Grant, Status: credentialssvc.CredentialStatusActive,
			OAuth: credentialssvc.CredentialOAuthMetadata{Provider: "bigquery", Account: credentialssvc.ProviderAccount{ID: "subject"}, Scopes: []string{"openid", "email", bq.ReadOnlyScope}},
		},
	}
}

func TestBigQueryWriteReviewPreparesBrowserConsentOnly(t *testing.T) {
	ds := readOnlyBigQuerySource()
	registry, err := connector.NewRegistry([]string{"bigquery"}, map[model.DataSourceType][]connector.ConnectionMethod{
		model.DataSourceTypeBigQuery: {{ID: connector.MethodOAuth, Availability: connector.Availability{Code: connector.Available}}},
	})
	require.NoError(t, err)
	server := &server{
		frontendURL: "https://core.example.test", connectorRegistry: registry, admissionService: &testfakes.AdmissionService{},
		datasourcesService: &fakeDataSourcesService{FindBySlugFn: func(_ context.Context, org, source slug.Slug) (*datasourcessvc.DataSource, error) {
			require.Equal(t, slug.Slug("acme"), org)
			require.Equal(t, ds.Slug, source)
			return ds, nil
		}},
	}
	for _, scope := range []string{bq.ReadOnlyScope, bq.FullScope} {
		ds.Credential.OAuth.Scopes[2] = scope
		review, err := server.dataSourceWriteModeReview(t.Context(), "acme", ds.Slug)
		require.NoError(t, err)
		require.Equal(t, new(true), review.RequiresGoogleConsent)
		require.Equal(t, ds.WriteModeReviewDigest("acme"), review.ReviewDigest)
		require.Contains(t, review.ReviewUrl, "https://core.example.test/orgs/acme/data-sources/warehouse/restore-write-mode/review?review=")
	}
	ds.Credential.Status = credentialssvc.CredentialStatusRevoked
	_, err = server.dataSourceWriteModeReview(t.Context(), "acme", ds.Slug)
	require.ErrorIs(t, err, datasourcessvc.ErrDataSourceReadOnly)
}

func TestBigQueryWriteInstallRequiresReviewedSession(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
	}{
		{"reviewed", 201},
		{"ordinary reconnect", 201},
		{"legacy full", 201},
		{"missing review", 400},
		{"changed revision", 409},
		{"changed grant", 409},
		{"already writable", 409},
		{"inactive", 409},
		{"static", 409},
		{"revoked", 409},
		{"unverified account", 409},
		{"wrong provider", 400},
		{"wrong mode", 400},
		{"digest on rotation", 400},
		{"no update", 403},
		{"personal token", 403},
		{"API key", 403},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ds := readOnlyBigQuerySource()
			digest := ds.WriteModeReviewDigest("acme")
			body := map[string]any{"intent": api.EnableBigqueryWrites, "data_source_slug": "warehouse", "write_mode_review_digest": digest}
			provider := "bigquery"
			var middleware []fiber.Handler
			switch tc.name {
			case "ordinary reconnect":
				body["intent"] = api.RotateGrant
				delete(body, "write_mode_review_digest")
			case "legacy full":
				ds.Credential.OAuth.Scopes[2] = bq.FullScope
			case "missing review":
				delete(body, "write_mode_review_digest")
			case "changed revision":
				ds.ConnectionRevision++
			case "changed grant":
				ds.Credential.Slug = "different"
			case "already writable":
				ds.ReadOnly = false
			case "inactive":
				ds.IsActive = false
			case "static":
				ds.Credential.Kind = credentialssvc.CredentialKindStaticSecret
			case "revoked":
				ds.Credential.Status = credentialssvc.CredentialStatusRevoked
			case "unverified account":
				ds.Credential.OAuth.Account.ID = ""
			case "wrong provider":
				provider = "google_workspace"
			case "wrong mode":
				body["access_mode"] = "selected_files"
			case "digest on rotation":
				body["intent"] = api.RotateGrant
			case "personal token":
				middleware = []fiber.Handler{patPrincipalMiddleware(false)}
			case "API key":
				middleware = []fiber.Handler{apiKeyPrincipalMiddleware(reqctx.APIKeyPrincipal{Slug: "key", OrgSlug: "acme", Role: "admin"})}
			}
			var starts int
			app, store := newTestApp(t, testServerConfig{
				middleware: middleware,
				authService: fakeAuthService{CanFn: func(_ context.Context, in authorization.Input) (bool, error) {
					return tc.name != "no update" && in.Resource == model.ResourceDataSources && in.Action == model.Update && in.Target.Slug == ds.Slug, nil
				}},
				datasourcesService: &fakeDataSourcesService{FindBySlugFn: func(_ context.Context, org, source slug.Slug) (*datasourcessvc.DataSource, error) {
					require.NotEqual(t, "no update", tc.name)
					require.Equal(t, slug.Slug("acme"), org)
					require.Equal(t, ds.Slug, source)
					return ds, nil
				}},
				credentialsService: &fakeCredentialsService{StartOAuthInstallFn: func(_ context.Context, p credentialssvc.StartOAuthInstallParams) (credentialssvc.ProviderConnectorInstall, error) {
					starts++
					require.Equal(t, model.UserEventActor("alice"), p.Actor)
					require.Equal(t, "bigquery", p.Provider)
					if tc.name == "ordinary reconnect" {
						require.False(t, p.IncludeWriteScopes)
						require.Equal(t, credentialssvc.OAuthInstallIntentRotate, p.Intent)
					} else {
						require.True(t, p.IncludeWriteScopes)
						require.Equal(t, credentialssvc.OAuthInstallIntentEnableBigQueryWrites, p.Intent)
						require.Equal(t, ds.Credential.Slug, p.ExpectedCredentialSlug)
						require.Equal(t, &ds.ConnectionRevision, p.ExpectedSourceRevision)
					}
					return credentialssvc.ProviderConnectorInstall{Provider: p.Provider, Intent: p.Intent}, nil
				}},
			})
			req := jsonRequest(t, http.MethodPost, "/organizations/acme/provider-connectors/"+provider+"/installs", body)
			var res *http.Response
			if middleware == nil {
				res = authenticatedRequest(t, app, store, "alice", req)
			} else {
				var err error
				res, err = app.Test(req)
				require.NoError(t, err)
			}
			defer func() { _ = res.Body.Close() }()
			require.Equal(t, tc.status, res.StatusCode)
			if tc.status != http.StatusCreated {
				require.Zero(t, starts)
				return
			}
			require.Equal(t, 1, starts)
			var result api.ProviderConnectorInstall
			require.NoError(t, json.NewDecoder(res.Body).Decode(&result))
			require.Equal(t, body["intent"], result.Intent)
		})
	}
}

func TestBigQueryWriteCallbackRequiresSameUserAndUpdate(t *testing.T) {
	for _, scenario := range []string{"success", "denied", "missing code", "expired", "failed", "wrong user", "permission lost"} {
		t.Run(scenario, func(t *testing.T) {
			user := slug.Slug("alice")
			if scenario == "wrong user" {
				user = "other"
			}
			install := credentialssvc.CredentialInstall{
				Actor: model.UserEventActor("alice"), Owner: dataSourceCredentialOwner("acme", "warehouse"),
				Provider: "bigquery", Intent: credentialssvc.OAuthInstallIntentEnableBigQueryWrites,
			}
			var consumed, completed bool
			app, store := newTestApp(t, testServerConfig{
				authService: fakeAuthService{CanFn: func(_ context.Context, in authorization.Input) (bool, error) {
					return scenario != "permission lost" && in.Action == model.Update && in.Resource == model.ResourceDataSources && in.Target.Slug == "warehouse", nil
				}},
				credentialsService: &fakeCredentialsService{
					FindOAuthInstallFn: func(context.Context, credentialssvc.FindOAuthInstallParams) (credentialssvc.CredentialInstall, error) {
						if scenario == "expired" {
							return install, credentialssvc.ErrOAuthStateExpired
						}
						return install, nil
					},
					ConsumeOAuthInstallFn: func(_ context.Context, p credentialssvc.ConsumeOAuthInstallParams) (credentialssvc.CredentialInstall, error) {
						consumed = true
						require.Equal(t, install.Actor, p.Actor)
						return install, nil
					},
				},
				datasourcesService: &fakeDataSourcesService{CompleteProviderOAuthCallbackFn: func(_ context.Context, p credentialssvc.CompleteOAuthCallbackParams) (credentialssvc.CompleteOAuthCallbackResult, error) {
					completed = true
					require.Equal(t, install.Actor, p.Actor)
					if scenario == "failed" {
						return credentialssvc.CompleteOAuthCallbackResult{}, datasourcessvc.ErrConnectionFailed
					}
					return credentialssvc.CompleteOAuthCallbackResult{Owner: install.Owner, Intent: install.Intent}, nil
				}},
			})
			callback := "/provider-connectors/bigquery/callback?state=synthetic-state"
			switch scenario {
			case "denied":
				callback += "&error=access_denied&error_description=private-detail"
			case "missing code":
			default:
				callback += "&code=synthetic-code"
			}
			res := authenticatedRequest(t, app, store, user, jsonRequest(t, http.MethodGet, callback, nil))
			defer func() { _ = res.Body.Close() }()
			require.Equal(t, scenario == "denied" || scenario == "missing code", consumed)
			require.Equal(t, scenario == "success" || scenario == "failed", completed)
			if scenario == "permission lost" {
				require.Equal(t, http.StatusForbidden, res.StatusCode)
				return
			}
			require.Equal(t, http.StatusFound, res.StatusCode)
			location := res.Header.Get("Location")
			if scenario == "wrong user" {
				require.NotContains(t, location, "warehouse")
				return
			}
			status := scenario
			if scenario == "missing code" || scenario == "failed" {
				status = "error"
			}
			require.Equal(t, "http://localhost:3000/orgs/acme/data-sources?provider_oauth=bigquery_writes_"+status+"&selected=warehouse", location)
		})
	}
}

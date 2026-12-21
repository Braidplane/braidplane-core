package frontend

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/middleware/session"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/Braidplane/braidplane-core/frontend/views"
)

func newDataSourceConnectorTestRouter(t *testing.T, backend http.HandlerFunc) *Router {
	t.Helper()
	srv := httptest.NewServer(backend)
	t.Cleanup(srv.Close)
	r, err := newHandlerTestRouter(srv.URL, slog.New(slog.DiscardHandler), session.NewStore())
	require.NoError(t, err)
	return r
}

const demoFeedConnectorDescriptorsJSON = `{"connectors":[{"id":"demo/feed","name":"Demo feed","availability":{"code":"available"},
"config":[{"key":"region","label":"Region","required":true,"type":"string"},{"key":"limit","label":"Limit","type":"integer"},{"key":"sync","label":"Sync","type":"boolean"}],
"methods":[{"id":"token","availability":{"code":"available"},"secrets":[{"key":"key","label":"Key","required":true,"type":"string"}]}],
"operations":[{"key":"list"},{"key":"find","fields":[{"key":"id"}]}]}]}`

func TestDataSourceConnectorHandler_RegisteredSourceLifecycle(t *testing.T) {
	r := newDataSourceConnectorTestRouter(t, func(w http.ResponseWriter, req *http.Request) {
		assert.Equal(t, "/api/organizations/acme/connector-descriptors", req.URL.Path)
		writeJSON(w, demoFeedConnectorDescriptorsJSON)
	})
	v := url.Values{"name": {"Feed"}, "slug": {"events"}, "type": {"demo/feed"}, "connector_id": {"demo/feed"}, "registered_config_region": {"west"}, "registered_config_limit": {"15"}, "registered_config_sync": {"false"}, "registered_secret_key": {"fixture-secret"}, "registered_config_extra": {"ignored"}}
	withDatasourceFormContext(t, v, func(c fiber.Ctx) {
		form := dataSourceCreateFormDataFromRequest(c)
		body, msg := r.createDataSourceFormPayload(c, "acme", &form)
		assert.Empty(t, msg)
		assert.Equal(t, map[string]string{"region": "west", "limit": "15", "sync": "false"}, form.RegisteredValues)
		created, err := body.AsCreateRegisteredDataSourceRequest()
		if err != nil {
			t.Error(err)
			return
		}
		assert.Equal(t, new("events"), created.Slug)
		assert.Equal(t, map[string]any{"region": "west", "limit": float64(15), "sync": false}, created.Config.RegisteredFields)
		assert.Equal(t, new(map[string]any{"key": "fixture-secret"}), created.Credentials.RegisteredSecrets)
		draft, err := toTestDataSourceConnectionBody(body)
		if err != nil {
			t.Error(err)
			return
		}
		test, err := draft.AsTestRegisteredDataSourceConnectionRequest()
		if err != nil {
			t.Error(err)
			return
		}
		assert.Equal(t, created.Config, test.Config)
		assert.Equal(t, created.Credentials, test.Credentials)
	})
	v.Set("type", "registered")
	v.Set("registered_operation", "find")
	v.Set("registered_operation_find_id", "42")
	ds := &api.DataSource{ConnectorId: new("demo/feed"), Type: api.DataSourceTypeRegistered}
	withDatasourceFormContext(t, v, func(c fiber.Ctx) {
		update, msg := r.updateDataSourceFormPayload(c, "acme")
		if !assert.Empty(t, msg) || !assert.NotNil(t, update.Config) {
			return
		}
		ds.Config = api.DataSource_Config(*update.Config)
		var edit views.DataSourceUpdateFormData
		r.loadSourceConnectorContext(c, "acme", ds, &edit)
		assert.Equal(t, "15", edit.RegisteredValues["limit"])
		assert.Equal(t, "false", edit.RegisteredValues["sync"])
		assert.NotNil(t, edit.RegisteredSecrets)
		rotated, msg := r.updateDataSourceCredentialFormPayload(c, "acme", ds)
		assert.Empty(t, msg)
		creds, err := rotated.Credentials.AsRegisteredConnectorCredentials()
		if err != nil {
			t.Error(err)
			return
		}
		assert.Equal(t, new(map[string]any{"key": "fixture-secret"}), creds.RegisteredSecrets)
		var query views.QueryEditorFormData
		prepareRegisteredQueryForm(c, &query, r.queryConnectorDescriptor(c, "acme", ds))
		assert.Equal(t, "find", query.RegisteredOperation)
		assert.Equal(t, map[string]string{"id": "42"}, query.RegisteredValues)
	})
	for _, tc := range []struct{ key, val, want string }{
		{"name", "", "name"}, {"connector_id", "demo/missing", "unavailable"}, {"registered_config_region", "", "Region"}, {"registered_config_limit", "1.5", "whole number"}, {"registered_config_sync", "maybe", "Yes or No"}, {"registered_secret_key", "", "Key"},
	} {
		t.Run(tc.key, func(t *testing.T) {
			prev := v.Get(tc.key)
			v.Set(tc.key, tc.val)
			defer v.Set(tc.key, prev)
			withDatasourceFormContext(t, v, func(c fiber.Ctx) {
				form := dataSourceCreateFormDataFromRequest(c)
				form.Type = v.Get("connector_id")
				_, msg := r.createDataSourceFormPayload(c, "acme", &form)
				assert.Contains(t, msg, tc.want)
				if tc.key == "registered_secret_key" || tc.key == "connector_id" {
					source := &api.DataSource{ConnectorId: new(v.Get("connector_id"))}
					_, msg = r.updateDataSourceCredentialFormPayload(c, "acme", source)
					assert.Contains(t, msg, tc.want)
				}
				if tc.key != "registered_secret_key" {
					_, msg = r.updateDataSourceFormPayload(c, "acme")
					assert.Contains(t, msg, tc.want)
				}
			})
		})
	}
}

func TestDataSourceConnectorHandler_UnavailableConnectorPipelineImpact(t *testing.T) {
	r := newDataSourceConnectorTestRouter(t, func(w http.ResponseWriter, req *http.Request) {
		switch strings.TrimPrefix(req.URL.Path, "/api/organizations/acme/projects") {
		case "":
			writeJSON(w, `{"projects":[{"slug":"billing"},{"slug":"other"}]}`)
		case "/billing/environments":
			writeJSON(w, `{"project_environments":[{"environment_slug":"dev"},{"environment_slug":"prod"}]}`)
		case "/billing/environments/dev/data-source-bindings":
			writeJSON(w, `{"data_source_bindings":[{"data_source_slug":"feed","pipeline_slug":"load"},{"data_source_slug":"other","pipeline_slug":"skip"}]}`)
		case "/billing/pipelines":
			writeJSON(w, `{"pipelines":[{"slug":"skip"},{"slug":"load","name":"Load"}]}`)
		default:
			w.WriteHeader(403)
		}
	})
	withDatasourceFormContext(t, nil, func(c fiber.Ctx) {
		var form views.DataSourceUpdateFormData
		r.loadSourceConnectorContext(c, "acme", &api.DataSource{Slug: "feed", Availability: &api.ConnectorAvailability{Code: "unavailable"}}, &form)
		assert.True(t, form.AffectedPipelinesIncomplete)
		assert.Equal(t, []views.ConnectorAffectedPipeline{{Name: "Load", Href: "/orgs/acme/projects/billing/pipelines/load?environment_slug=dev"}}, form.AffectedPipelines)
	})
}

func requestWarehouseDataSource(t *testing.T, h fiber.Handler, method, suffix, form string, status int) (http.Header, string) {
	t.Helper()
	return requestDataSourceHandlerAtPath(t, h, method, "/orgs/acme/data-sources/warehouse"+suffix, form, status)
}

func requestDataSourceHandlerAtPath(t *testing.T, h fiber.Handler, method, path, form string, status int) (http.Header, string) {
	t.Helper()
	app := fiber.New()
	app.All("/orgs/:slug/data-sources/:dsSlug", h)
	req := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(form))
	req.Header.Set("Content-Type", fiber.MIMEApplicationForm)
	if strings.HasSuffix(path, "?section=settings") {
		req.Header.Set("HX-Request", "true")
	}
	resp, err := app.Test(req)
	require.NoError(t, err)
	defer func() { require.NoError(t, resp.Body.Close()) }()
	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	assert.Equal(t, status, resp.StatusCode)
	assert.NotContains(t, string(raw), "fixture-secret")
	return resp.Header, string(raw)
}

func TestDataSourceConnectorHandler_RejectedSettingsAndCredentialSaves(t *testing.T) {
	for _, tc := range []struct {
		section, form, message string
		load                   int
	}{
		{"settings", "name=Reports&type=mysql", "Failed to update data source settings", 200},
		{"credentials", "username=test&password=fixture-secret", "Failed to update credentials", 200},
		{"credentials", "username=test&password=fixture-secret", "Failed to load data source", 403},
	} {
		t.Run(tc.message, func(t *testing.T) {
			r := newDataSourceConnectorTestRouter(t, func(w http.ResponseWriter, req *http.Request) {
				if req.Method == "GET" && tc.load == 200 {
					writeJSON(w, `{"type":"postgres","slug":"warehouse"}`)
					return
				}
				w.WriteHeader(403)
			})
			handler := r.handleUpdateDataSourceCredentialsSubmit
			if tc.section == "settings" {
				handler = r.handleUpdateDataSourceSubmit
			}
			headers, body := requestWarehouseDataSource(t, handler, "POST", "?section=settings", tc.form+"&host=db.test&database=sales", 200)
			target := "#data-source-" + tc.section + "-feedback"
			assert.Equal(t, target, headers.Get("HX-Retarget"))
			assert.Equal(t, target, headers.Get("HX-Reselect"))
			assert.Equal(t, "outerHTML", headers.Get("HX-Reswap"))
			assert.Contains(t, body, tc.message)
		})
	}
}

func TestDataSourceConnectorHandler_WriteModeReviewOutcomes(t *testing.T) {
	digest := "sha256:" + strings.Repeat("a", 64)
	for _, tc := range []struct {
		method        string
		status        int
		json, message string
	}{
		{"GET", 403, "", "Write access is unavailable"},
		{"POST", 409, "", "Request a new write-mode review"},
		{"POST", 200, `{"read_only":true}`, "could not verify"},
		{"POST", 200, `{"read_only":false,"is_active":false}`, "Verify the connection"},
		{"POST", 200, `{"read_only":false,"is_active":true}`, "source is writable"},
	} {
		t.Run(tc.message, func(t *testing.T) {
			r := newDataSourceConnectorTestRouter(t, func(w http.ResponseWriter, req *http.Request) {
				if tc.method == "POST" {
					var payload map[string]any
					assert.NoError(t, json.NewDecoder(req.Body).Decode(&payload))
					assert.Equal(t, map[string]any{"read_only": false, "write_mode_review_digest": digest}, payload)
				}
				if tc.json != "" {
					writeJSON(w, tc.json)
					return
				}
				w.WriteHeader(tc.status)
			})
			_, body := requestWarehouseDataSource(t, r.handleDataSourceWriteModeReview, tc.method, "?review="+url.QueryEscape(digest), "", tc.status)
			assert.Contains(t, body, tc.message)
		})
	}
}

func TestDataSourceConnectorHandler_ExpiredSessionRedirect(t *testing.T) {
	r := newDataSourceConnectorTestRouter(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(401) })
	review := "?review=sha256:" + strings.Repeat("b", 64)
	for _, tc := range []struct {
		name, method, suffix, form string
		h                          fiber.Handler
	}{
		{"settings", "POST", "", "name=Demo&type=stripe", r.handleUpdateDataSourceSubmit},
		{"rotation", "POST", "", "", r.handleUpdateDataSourceCredentialsSubmit},
		{"create", "POST", "", "name=Demo&type=stripe&stripe_mode=test&stripe_api_key=fixture-secret", r.handleCreateDataSourceSubmit},
		{"test draft", "POST", "", "name=Demo&type=stripe&stripe_mode=test&stripe_api_key=fixture-secret", r.handleTestDataSourceConnectionSubmit},
		{"test saved", "POST", "", "", r.handleTestExistingDataSourceConnectionSubmit},
		{"delete", "POST", "", "", r.handleDeleteDataSourceSubmit},
		{"detail", "GET", "", "", r.handleDataSourceDetailPage},
		{"schema", "POST", "", "", r.handleRefreshDataSourceSchemaSubmit},
		{"repository", "POST", "", "repository_id=42", r.handleSelectDataSourceProviderRepositorySubmit},
		{"http", "POST", "", "more_time=true", r.handleConnectHTTPOAuthSubmit},
		{"hubspot", "POST", "", "name=Demo&type=hubspot", r.handleStartHubSpotDataSourceOAuthSubmit},
		{"reconnect", "POST", "", "", r.handleStartExistingHubSpotOAuthSubmit},
		{"identity", "POST", "", "enabled=true", r.handleSnowflakeIdentity},
		{"onboarding", "GET", "", "", r.handleSnowflakeOnboarding},
		{"activation", "GET", review, "", r.handleSnowflakeActivationReview},
		{"confirm activation", "POST", review, "", r.handleSnowflakeActivationReview},
		{"review", "GET", review, "", r.handleDataSourceWriteModeReview},
		{"confirm write", "POST", review, "", r.handleDataSourceWriteModeReview},
	} {
		t.Run(tc.name, func(t *testing.T) {
			headers, _ := requestWarehouseDataSource(t, tc.h, tc.method, tc.suffix, tc.form, 303)
			location, err := url.Parse(headers.Get("Location"))
			require.NoError(t, err)
			assert.Equal(t, "/auth/login", location.Path)
			assert.Contains(t, location.RawQuery, "warehouse")
			assert.NotContains(t, location.RawQuery, "fixture-secret")
		})
	}
}

func TestDataSourceConnectorHandler_SnowflakeIdentityChanges(t *testing.T) {
	for _, tc := range []struct {
		enabled   string
		status    int
		key, want string
	}{
		{"true", 200, "notice", "provisioning requested"},
		{"false", 200, "notice", "revocation requested"},
		{"true", 403, "error", "Could not enable"},
		{"false", 403, "error", "Could not disable"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			r := newDataSourceConnectorTestRouter(t, func(w http.ResponseWriter, req *http.Request) {
				var patch map[string]bool
				assert.NoError(t, json.NewDecoder(req.Body).Decode(&patch))
				assert.Equal(t, map[string]bool{"is_active": tc.enabled == "true"}, patch)
				if tc.status == 200 {
					writeJSON(w, `{}`)
					return
				}
				w.WriteHeader(tc.status)
			})
			headers, _ := requestWarehouseDataSource(t, r.handleSnowflakeIdentity, "POST", "", "enabled="+tc.enabled, 303)
			location, err := url.Parse(headers.Get("Location"))
			require.NoError(t, err)
			assert.Contains(t, location.Query().Get(tc.key), tc.want)
		})
	}
}

func TestDataSourceConnectorHandler_StaleSnowflakeReview(t *testing.T) {
	r := newDataSourceConnectorTestRouter(t, func(w http.ResponseWriter, req *http.Request) {
		if req.Method == "POST" {
			w.WriteHeader(409)
			return
		}
		writeJSON(w, `{"review_digest":"stale"}`)
	})
	for _, method := range []string{"GET", "POST"} {
		_, body := requestWarehouseDataSource(t, r.handleSnowflakeActivationReview, method, "?review=sha256:"+strings.Repeat("a", 64), "", 409)
		assert.Contains(t, body, "changed")
		assert.NotContains(t, body, "<form")
	}
}

func TestDataSourceConnectorHandler_RepositorySelection(t *testing.T) {
	for _, status := range []int{200, 403} {
		r := newDataSourceConnectorTestRouter(t, func(w http.ResponseWriter, req *http.Request) {
			if req.Method != "GET" {
				var body map[string]string
				assert.NoError(t, json.NewDecoder(req.Body).Decode(&body))
				assert.Equal(t, map[string]string{"repository_id": "42"}, body)
			}
			if status != 200 {
				w.WriteHeader(status)
				return
			}
			writeJSON(w, `{"repositories":[{"id":"42","full_name":"demo/repo"}]}`)
		})
		withDatasourceFormContext(t, nil, func(c fiber.Ctx) {
			form := views.DataSourceUpdateFormData{ProviderSelectionPending: true}
			r.loadPendingProviderRepositories(c, "acme", "warehouse", &form)
			if status == 200 {
				assert.Len(t, form.ProviderRepositories, 1)
			} else {
				assert.Contains(t, form.ProviderRepositoryLoadError, "Retry")
			}
		})
		headers, _ := requestWarehouseDataSource(t, r.handleSelectDataSourceProviderRepositorySubmit, "POST", "", "repository_id=+42+", 303)
		u, err := url.Parse(headers.Get("Location"))
		require.NoError(t, err)
		if status == 200 {
			assert.Equal(t, "Repository selected.", u.Query().Get("notice"))
		} else {
			assert.Contains(t, u.Query().Get("error"), "selection failed")
		}
	}
}

func TestDataSourceConnectorHandler_FailedSetupRetainsPublicValues(t *testing.T) {
	for _, tc := range []struct{ kind, fields, want string }{
		{"hubspot", "hubspot_auth_type=private_app&private_app_token=fixture-secret&timeout_seconds=23", "23"},
		{"demo/feed", "registered_config_region=us-central&registered_secret_key=fixture-secret", "us-central"},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			posted := make(chan string, 1)
			r := newDataSourceConnectorTestRouter(t, func(w http.ResponseWriter, req *http.Request) {
				switch {
				case req.Method == "POST":
					raw, err := io.ReadAll(req.Body)
					if err != nil {
						t.Error(err)
						return
					}
					select {
					case posted <- string(raw):
					default:
						t.Error("duplicate save")
					}
					w.WriteHeader(409)
				case strings.HasSuffix(req.URL.Path, "/permissions"):
					writeJSON(w, `{"permissions":[{"resource":"datasources","action":"create"}]}`)
				case strings.HasSuffix(req.URL.Path, "/connector-descriptors"):
					if tc.kind == "hubspot" {
						w.WriteHeader(404)
						return
					}
					writeJSON(w, demoFeedConnectorDescriptorsJSON)
				default:
					w.WriteHeader(403)
				}
			})
			_, body := requestWarehouseDataSource(t, r.handleCreateDataSourceSubmit, "POST", "", "setup_only=true&name=RetainedName&type="+tc.kind+"&"+tc.fields, 409)
			select {
			case payload := <-posted:
				assert.Contains(t, payload, "fixture-secret")
			default:
				t.Fatal("missing save request")
			}
			assert.Contains(t, body, "RetainedName")
			assert.Contains(t, body, `value="`+tc.want+`"`)
		})
	}
}

func TestDataSourceConnectorHandler_InvalidActions(t *testing.T) {
	r := newDataSourceConnectorTestRouter(t, func(w http.ResponseWriter, _ *http.Request) {
		t.Error("invalid action reached backend")
		w.WriteHeader(500)
	})
	for _, h := range []fiber.Handler{r.handleDataSourceWriteModeReview, r.handleSnowflakeActivationReview} {
		for _, digest := range []string{"bad", "sha256:" + strings.Repeat("g", 64)} {
			requestWarehouseDataSource(t, h, "POST", "?review="+digest, "", 400)
		}
	}
	requestWarehouseDataSource(t, r.handleSnowflakeIdentity, "POST", "", "enabled=yes", 400)
	requestWarehouseDataSource(t, r.handleDataSourceWriteModeReview, "POST", "?review=sha256:"+strings.Repeat("b", 64), "intent=unknown", 400)
	headers, _ := requestWarehouseDataSource(t, r.handleSelectDataSourceProviderRepositorySubmit, "POST", "", "repository_id=+", 303)
	assert.Contains(t, headers.Get("Location"), "Choose+a+repository")
}

func TestDataSourceConnectorHandler_InvalidRouteParameters(t *testing.T) {
	r := newDataSourceConnectorTestRouter(t, func(w http.ResponseWriter, _ *http.Request) {
		t.Error("invalid route reached backend")
		w.WriteHeader(500)
	})
	for _, tc := range []struct {
		name           string
		handler        fiber.Handler
		requiresSource bool
	}{
		{"list", r.handleDataSourcesPage, false},
		{"new", r.handleDataSourceNewPage, false},
		{"create", r.handleCreateDataSourceSubmit, false},
		{"test draft", r.handleTestDataSourceConnectionSubmit, false},
		{"start", r.handleStartHubSpotDataSourceOAuthSubmit, false},
		{"detail", r.handleDataSourceDetailPage, true},
		{"reconnect", r.handleStartExistingHubSpotOAuthSubmit, true},
		{"connect HTTP", r.handleConnectHTTPOAuthSubmit, true},
		{"test saved", r.handleTestExistingDataSourceConnectionSubmit, true},
		{"delete", r.handleDeleteDataSourceSubmit, true},
		{"refresh", r.handleRefreshDataSourceSchemaSubmit, true},
		{"settings", r.handleUpdateDataSourceSubmit, true},
		{"credentials", r.handleUpdateDataSourceCredentialsSubmit, true},
		{"repository", r.handleSelectDataSourceProviderRepositorySubmit, true},
		{"onboarding", r.handleSnowflakeOnboarding, true},
		{"identity", r.handleSnowflakeIdentity, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requestDataSourceHandlerAtPath(t, tc.handler, "POST", "/orgs/bad_org/data-sources/warehouse", "", 400)
			if tc.requiresSource {
				requestDataSourceHandlerAtPath(t, tc.handler, "POST", "/orgs/acme/data-sources/bad_source", "", 400)
			}
		})
	}
}

func TestDataSourceConnectorHandler_URIInference(t *testing.T) {
	r := new(Router)
	for _, tc := range []struct {
		selected, uri, kind, port string
		status                    int
	}{
		{"postgres", "mysql://db.test/orders", "mysql", "3306", 200},
		{"", "mongodb://mongo.test/logs", "mongodb", "27017", 200},
		{"", "mysql://db.test:70000/orders", "mysql", "", 400},
		{"postgres", "mongodb://db.test:0/orders", "postgres", "", 400},
		{"http", "https://%zz", "http", "", 400},
		{"", "%zz", "", "", 400},
		{"", "unknown://db.test", "", "", 400},
		{"postgres", "", "postgres", "", 400},
	} {
		t.Run(tc.selected+"/"+tc.uri, func(t *testing.T) {
			_, body := requestWarehouseDataSource(t, r.handleCreateDataSourceParseURI, "POST", "", url.Values{"type": {tc.selected}, "uri": {tc.uri}}.Encode(), tc.status)
			var parsed dataSourceURIParseJSONResponse
			require.NoError(t, json.Unmarshal([]byte(body), &parsed))
			assert.Equal(t, tc.kind, parsed.Type)
			assert.Equal(t, tc.status == 200, parsed.Success)
			assert.Equal(t, tc.port, parsed.Fields["port"])
			if !parsed.Success {
				assert.Empty(t, parsed.Fields)
				assert.NotEmpty(t, parsed.Message)
			}
		})
	}
}

func TestDataSourceConnectorHandler_ProviderInstall(t *testing.T) {
	for _, kind := range []string{"google_workspace", "stripe"} {
		t.Run(kind, func(t *testing.T) {
			r := newDataSourceConnectorTestRouter(t, func(w http.ResponseWriter, req *http.Request) {
				var payload api.StartProviderDataSourceInstallJSONRequestBody
				assert.NoError(t, json.NewDecoder(req.Body).Decode(&payload))
				assert.Equal(t, kind, string(payload.Type))
				assert.Equal(t, new(true), payload.MoreTime)
				assert.Equal(t, new(kind == "stripe"), payload.ReadOnly)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(201)
				_, _ = io.WriteString(w, `{"install":{"authorization_url":"https://provider.test/start"}}`)
			})
			h := func(c fiber.Ctx) error { return r.handleStartProviderDataSourceOAuthSubmit(c, kind, kind) }
			headers, _ := requestWarehouseDataSource(t, h, "POST", "", "name=Reports&more_time=true&workspace_write=true&stripe_mode=test&type="+kind, 303)
			assert.Equal(t, "https://provider.test/start", headers.Get("Location"))
		})
	}
}

func TestDataSourceConnectorHandler_ProviderReconnectFailure(t *testing.T) {
	for _, status := range []int{401, 403} {
		r := newDataSourceConnectorTestRouter(t, func(w http.ResponseWriter, req *http.Request) {
			if req.Method == "GET" {
				writeJSON(w, `{"type":"google_workspace","config":{"access_mode":"selected_files"}}`)
				return
			}
			var payload api.StartProviderConnectorInstallJSONRequestBody
			assert.NoError(t, json.NewDecoder(req.Body).Decode(&payload))
			assert.Equal(t, new(api.GoogleWorkspaceAccessModeSelectedFiles), payload.AccessMode)
			assert.Equal(t, new(true), payload.MoreTime)
			w.WriteHeader(status)
		})
		requestWarehouseDataSource(t, r.handleStartExistingWorkspaceOAuthSubmit, "POST", "", "workspace_access_mode=all", 400)
		headers, _ := requestWarehouseDataSource(t, r.handleStartExistingWorkspaceOAuthSubmit, "POST", "", "more_time=true", 303)
		location, err := url.Parse(headers.Get("Location"))
		require.NoError(t, err)
		if status == 401 {
			assert.Equal(t, "/auth/login", location.Path)
		} else {
			assert.Equal(t, "true", location.Query().Get("more_time"))
			assert.Contains(t, location.Query().Get("error"), "Failed to start")
		}
	}
}

func TestDataSourceConnectorHandler_TruncatedReviewResponse(t *testing.T) {
	r := newDataSourceConnectorTestRouter(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "10")
		writeJSON(w, `{`)
	})
	for _, h := range []fiber.Handler{r.handleDataSourceWriteModeReview, r.handleSnowflakeActivationReview} {
		for _, method := range []string{"GET", "POST"} {
			requestWarehouseDataSource(t, h, method, "?review=sha256:"+strings.Repeat("c", 64), "", 502)
		}
	}
}

func TestDataSourceConnectorHandler_BackendUnavailable(t *testing.T) {
	r := newDataSourceConnectorTestRouter(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "10")
		writeJSON(w, `{`)
	})
	for _, tc := range []struct {
		name       string
		handler    fiber.Handler
		form, want string
	}{
		{"repository", r.handleSelectDataSourceProviderRepositorySubmit, "repository_id=42", "selection failed"},
		{"settings", r.handleUpdateDataSourceSubmit, "name=Demo&type=stripe", "Failed to update"},
		{"credentials", r.handleUpdateDataSourceCredentialsSubmit, "password=fixture-secret", "Failed to load"},
		{"connection test", r.handleTestExistingDataSourceConnectionSubmit, "", "Connection test failed"},
		{"provider", r.handleStartExistingHubSpotOAuthSubmit, "", "Failed to load"},
		{"HTTP", r.handleConnectHTTPOAuthSubmit, "", "Could not connect"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			headers, _ := requestWarehouseDataSource(t, tc.handler, "POST", "", tc.form, 303)
			location, err := url.Parse(headers.Get("Location"))
			require.NoError(t, err)
			assert.Contains(t, location.Query().Get("error"), tc.want)
			assert.NotContains(t, location.RawQuery, "fixture-secret")
		})
	}
	withDatasourceFormContext(t, nil, func(c fiber.Ctx) {
		form := views.DataSourceCreateFormData{Type: "demo/feed"}
		r.loadConnectorChoices(c, "acme", &form)
		assert.Contains(t, form.ConnectorError, "Reload")
		assert.Empty(t, form.Connectors)
		var edit views.DataSourceUpdateFormData
		source := &api.DataSource{ConnectorId: new("demo/feed")}
		r.loadSourceConnectorContext(c, "acme", source, &edit)
		assert.Nil(t, edit.Registered)
		assert.Nil(t, edit.RegisteredSecrets)
		_, incomplete := r.affectedConnectorPipelines(c, "acme", "warehouse")
		assert.True(t, incomplete)
	})
}

func TestDataSourceConnectorHandler_AccessFilter(t *testing.T) {
	r := new(Router)
	sources := []api.DataSource{{Slug: "inactive"}, {Slug: "reader", IsActive: true, ReadOnly: true}, {Slug: "writer", IsActive: true}}
	for filter, want := range map[string][]api.DataSource{"": sources, views.DataSourceListFilterReadWrite: sources[2:], views.DataSourceListFilterReadOnly: sources[1:2]} {
		got, status, _, err := r.filterDataSourcesForList(t.Context(), "", "acme", sources, filter)
		require.NoError(t, err)
		assert.Equal(t, 200, status)
		assert.Equal(t, want, got)
	}
}

func TestDataSourceConnectorHandler_SettingsValidation(t *testing.T) {
	for _, tc := range []struct{ fields, want string }{
		{"type=mysql", "name"},
		{"name=Demo", "type"},
		{"name=Demo&type=bigquery", "project ID"},
		{"name=Demo&type=bigquery&project_id=demo&timeout_seconds=0", "timeout"},
		{"name=Demo&type=bigquery&project_id=demo&maximum_bytes_billed=invalid", "maximum bytes"},
	} {
		v, err := url.ParseQuery(tc.fields)
		require.NoError(t, err)
		withDatasourceFormContext(t, v, func(c fiber.Ctx) {
			_, msg := buildUpdateDataSourcePayloadWithPrivateHosts(c, false)
			assert.Contains(t, msg, tc.want)
		})
	}
	for _, repo := range []string{"", "https://user:pass@git.test/repo", "https://git.test/repo"} {
		withDatasourceFormContext(t, url.Values{"git_auth_type": {"unknown"}}, func(c fiber.Ctx) {
			_, msg := buildUpdateDataSourceCredentialsPayloadForType(c, api.DataSourceTypeGit, repo)
			assert.NotEmpty(t, msg)
		})
	}
}

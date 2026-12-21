package http

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/middleware/requestid"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/apierror"
)

func TestOpenAPIRequestValidatorOmitsSubmittedCredentialData(t *testing.T) {
	t.Parallel()
	data, err := os.ReadFile("../../api-schema/schema.yml")
	require.NoError(t, err)
	schema, err := openapi3.NewLoader().LoadFromData(data)
	require.NoError(t, err)
	validator, err := NewOpenAPIRequestValidator(schema)
	require.NoError(t, err)
	app := fiber.New()
	app.Use(requestid.New(), validator)
	app.Post("/api/organizations/:slug/data-sources", func(c fiber.Ctx) error {
		t.Error("invalid credentials reached the handler")
		return c.SendStatus(http.StatusCreated)
	})
	for _, credentials := range []string{
		`{"auth_type":"workload_identity","username":"must-not-echo"}`,
		`{"auth_type":"must-not-echo","username":"must-not-echo","password":"must-not-echo"}`,
		`{"auth_type":"workload_identity","must-not-echo":"must-not-echo"}`,
	} {
		body := `{"name":"invalid","slug":"invalid","type":"snowflake","config":{"account":"acme","warehouse":"wh","database":"db","schema":"public"},"credentials":` + credentials + `}`
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/organizations/acme/data-sources", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", "credential-validation")
		response, err := app.Test(req)
		require.NoError(t, err)
		require.Equal(t, http.StatusBadRequest, response.StatusCode)
		var result apierror.ErrorResponse
		require.NoError(t, json.NewDecoder(response.Body).Decode(&result))
		require.NoError(t, response.Body.Close())
		require.Equal(t, apierror.CodeValidationFailed, result.Error.Code)
		require.Equal(t, "credential-validation", result.Error.RequestID)
		require.Equal(t, "Request validation failed", result.Error.Message)
		require.Empty(t, result.Error.ValidationErrors)
		require.NotContains(t, result.Error.Message, "must-not-echo")
		require.NotContains(t, result.Error.Message, "\nSchema:")
		require.NotContains(t, result.Error.Message, "\nValue:")
	}
}

func TestHTTPPaginationSchema(t *testing.T) {
	data, err := os.ReadFile("../../api-schema/schema.yml")
	require.NoError(t, err)
	schema, err := openapi3.NewLoader().LoadFromData(data)
	require.NoError(t, err)
	for _, tc := range []struct {
		name, pagination string
		valid            bool
	}{
		{"page number", `{"page_param":"page","page_size_param":"pageSize","page_size":10,"total_pages_path":"totalPages","page_number_path":"page","records_path":"items","max_pages":3,"timeout_seconds":2}`, true},
		{"mixed", `{"cursor_param":"after","next_cursor_path":"next","page_param":"page","page_size_param":"pageSize","page_size":10,"total_pages_path":"totalPages","page_number_path":"page","records_path":"items","max_pages":3,"timeout_seconds":2}`, false},
		{"no explicit termination", `{"page_param":"page","page_size_param":"pageSize","page_size":10,"records_path":"items","max_pages":3,"timeout_seconds":2}`, false},
		{"invalid page size", `{"page_param":"page","page_size_param":"pageSize","page_size":0,"total_pages_path":"totalPages","page_number_path":"page","records_path":"items","max_pages":3,"timeout_seconds":2}`, false},
		{"supported", `{"cursor_param":"after","records_path":"data.items","next_cursor_path":"paging.next","max_pages":3,"timeout_seconds":2}`, true},
		{"array index", `{"cursor_param":"after","records_path":"data[0]","next_cursor_path":"paging.next","max_pages":3,"timeout_seconds":2}`, false},
		{"wildcard", `{"cursor_param":"after","records_path":"data.items","next_cursor_path":"paging.*","max_pages":3,"timeout_seconds":2}`, false},
		{"missing limits", `{"cursor_param":"after","records_path":"data.items","next_cursor_path":"paging.next"}`, false},
		{"invalid page limit", `{"cursor_param":"after","records_path":"data.items","next_cursor_path":"paging.next","max_pages":0,"timeout_seconds":2}`, false},
		{"invalid deadline", `{"cursor_param":"after","records_path":"data.items","next_cursor_path":"paging.next","max_pages":3,"timeout_seconds":301}`, false},
		{"unsupported option", `{"cursor_param":"after","records_path":"data.items","next_cursor_path":"paging.next","max_pages":3,"timeout_seconds":2,"next_url":true}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var value any
			require.NoError(t, json.Unmarshal([]byte(tc.pagination), &value))
			err := schema.Components.Schemas["HTTPPagination"].Value.VisitJSON(value)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestDeploymentResolutionRequestSchema(t *testing.T) {
	t.Parallel()
	data, err := os.ReadFile("../../api-schema/schema.yml")
	require.NoError(t, err)
	schema, err := openapi3.NewLoader().LoadFromData(data)
	require.NoError(t, err)
	digest := "sha256:" + strings.Repeat("a", 64)
	for _, tc := range []struct {
		name   string
		fields map[string]any
		valid  bool
	}{
		{"new resolution", map[string]any{"compiled_plan_digest": digest, "resolution_inputs": map[string]any{"KIND": map[string]any{"value": "string", "revision": "v1"}}}, true},
		{"rollback", map[string]any{"resolution_digest": digest}, true},
		{"malformed compiled digest", map[string]any{"compiled_plan_digest": "sha256:bad"}, false},
		{"malformed resolution digest", map[string]any{"resolution_digest": "sha256:bad"}, false},
		{"rollback with inputs", map[string]any{"resolution_digest": digest, "resolution_inputs": map[string]any{}}, false},
		{"rollback with compiled plan", map[string]any{"resolution_digest": digest, "compiled_plan_digest": digest}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.fields["spec_hash"] = "version"
			err := schema.Components.Schemas["PipelineDeploymentRequest"].Value.VisitJSON(tc.fields)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestRoleGrantRequestRejectsUnknownSelectors(t *testing.T) {
	t.Parallel()
	schema, err := openapi3.NewLoader().LoadFromFile("../../api-schema/schema.yml")
	require.NoError(t, err)
	validator, err := NewOpenAPIRequestValidator(schema)
	require.NoError(t, err)
	app := fiber.New()
	app.Use(validator)
	app.Post("/api/organizations/:slug/authorization/grants", func(c fiber.Ctx) error {
		return c.SendStatus(http.StatusCreated)
	})

	grant := map[string]any{
		"subject_kind": "member", "subject_slug": "alice", "role_slug": "reader",
		"scope": "resource", "target_kind": "pipeline_triggers", "target_slug": "nightly",
		"project_slug": "billing", "environment_slug": "prod",
	}
	check := func(want int) {
		t.Helper()
		resp, err := app.Test(jsonRequest(t, http.MethodPost, "/api/organizations/acme/authorization/grants", grant))
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		require.Equal(t, want, resp.StatusCode)
	}
	check(http.StatusCreated)
	delete(grant, "environment_slug")
	grant["environmentSlug"] = "prod"
	check(http.StatusBadRequest)
	delete(grant, "environmentSlug")
	grant["environment_slug"] = "prod"
	grant["slug"] = "grant-a"
	check(http.StatusBadRequest)
	require.NoError(t, schema.Components.Schemas["RoleGrant"].Value.VisitJSON(grant))
}

func TestResourceUpdatesExcludeSlugs(t *testing.T) {
	t.Parallel()
	schema, err := openapi3.NewLoader().LoadFromFile("../../api-schema/schema.yml")
	require.NoError(t, err)
	for _, name := range []string{
		"UpdateUserProfile", "UpdateOrganization", "UpdateProject", "UpdateEnvironment", "UpdateOrgRole",
		"UpdateAPIKey", "UpdatePersonalAccessToken", "UpdateDataSourceRequest", "UpdateDataSourceRef",
		"UpdateQuery", "UpdateODCSContract", "UpdatePipeline", "SavePipelineDraftRequest",
		"PipelineMetadataUpdate", "UpdatePipelineTrigger", "UpdateAlertDestination", "UpdateAlertPolicy",
	} {
		t.Run(name, func(t *testing.T) {
			definition := schema.Components.Schemas[name].Value
			require.NotContains(t, definition.Properties, "slug")
			require.NotNil(t, definition.AdditionalProperties.Has)
			require.False(t, *definition.AdditionalProperties.Has)
		})
	}
	validator, err := NewOpenAPIRequestValidator(schema)
	require.NoError(t, err)
	app := fiber.New()
	app.Use(validator)
	app.Put("/*", func(c fiber.Ctx) error { return c.SendStatus(http.StatusOK) })
	const path = "/api/organizations/acme/projects/ops/pipelines/daily"
	for _, route := range []string{path, path + "/draft"} {
		metadata := map[string]any{"name": "New label"}
		body := map[string]any{"spec": map[string]any{
			"metadata": metadata,
			"steps": []any{map[string]any{
				"kind": "query", "slug": "read",
				"query": map[string]any{"data_source_ref": "pricing", "operation_type": "sql", "operation_ref": "orders"},
			}},
		}}
		check := func(status int) {
			t.Helper()
			resp, err := app.Test(jsonRequest(t, http.MethodPut, route, body))
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
			require.Equal(t, status, resp.StatusCode, route)
		}
		check(http.StatusOK)
		metadata["slug"] = "tomorrow"
		check(http.StatusBadRequest)
	}
}

func TestPipelineUpdateUsesOnlyTheRouteSlug(t *testing.T) {
	t.Parallel()
	const body = `{"spec":{"metadata":{"name":"New label"},"steps":[]}}`
	got, err := pipelineFromUpdateBodyPermissive([]byte(body), "daily")
	require.NoError(t, err)
	require.Equal(t, "daily", got.Metadata.Slug.String())
	require.Equal(t, "New label", got.Metadata.Name)
	for _, metadata := range []string{`{"slug":"daily"}`, `{"slug":"different"}`, `{"Slug":null}`, `null`} {
		_, err := rawUpdatePipelineSpecFromBody([]byte(`{"spec":{"metadata":`+metadata+`}}`), "daily")
		require.Error(t, err, metadata)
	}
}

func TestPipelineValidationRequestRejectsEmptySteps(t *testing.T) {
	t.Parallel()
	schema, err := openapi3.NewLoader().LoadFromFile("../../api-schema/schema.yml")
	require.NoError(t, err)
	validator, err := NewOpenAPIRequestValidator(schema)
	require.NoError(t, err)
	app := fiber.New()
	app.Use(validator)
	app.Post("/api/organizations/:slug/projects/:project/environments/:environment/pipeline-validation", func(c fiber.Ctx) error {
		t.Error("empty pipeline steps reached the validation handler")
		return c.SendStatus(http.StatusOK)
	})
	const path = "/api/organizations/acme/projects/ops/environments/qa/pipeline-validation"
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(`{"spec":{"metadata":{"slug":"catalog","name":"Synthetic validation"},"steps":[]}}`))
	req.Header.Set("Content-Type", "application/json")
	resp, err := app.Test(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

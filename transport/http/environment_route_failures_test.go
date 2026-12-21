package http

import (
	"context"
	"io"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/must"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/environmentssvc"
)

func checkEnvironmentRepositoryProofResponse(t *testing.T, cfg testServerConfig, method, path string, body any, status int) []byte {
	t.Helper()
	app, store := newTestApp(t, cfg)
	resp := authenticatedRequest(t, app, store, must.Slug("johndoe"), jsonRequest(t, method, "/organizations/acme/"+path, body))
	defer func() { require.NoError(t, resp.Body.Close()) }()
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, status, resp.StatusCode, "%s", data)
	require.NotContains(t, string(data), "synthetic-private-value")
	return data
}

func environmentRepositoryProofAuth(allowed bool) fakeAuthService {
	return fakeAuthService{CanFn: func(context.Context, authorization.Input) (bool, error) { return allowed, nil }}
}

func TestEnvironmentRoutesDistinguishDeniedAndMissingResources(t *testing.T) {
	const env = "environments/prod"
	const project = "projects/ops/environments"
	const variables = env + "/runtime-variables"
	const secrets = env + "/secrets"
	for _, tc := range []struct {
		method, path string
		body         any
	}{
		{"GET", "environments", nil},
		{"GET", env, nil},
		{"GET", project, nil},
		{"PUT", project + "/prod", api.EnableProjectEnvironmentRequest{}},
		{"GET", variables, nil},
		{"GET", variables + "/prefix", nil},
		{"GET", secrets, nil},
		{"GET", secrets + "/API_TOKEN", nil},
		{"PUT", secrets + "/API_TOKEN", map[string]string{"value": "synthetic-private-value"}},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			calls := 0
			missing := func(org, environment slug.Slug) error {
				calls++
				assert.Equal(t, slug.Slug("acme"), org)
				assert.Equal(t, slug.Slug("prod"), environment)
				return environmentssvc.ErrEnvironmentNotFound
			}
			service := &fakeEnvironmentsService{
				ListEnvironmentsFn: func(_ context.Context, org slug.Slug, _ model.ListEnvironmentsRequest) (model.ListResponse[model.Environment], error) {
					calls++
					assert.Equal(t, slug.Slug("acme"), org)
					return model.ListResponse[model.Environment]{}, environmentssvc.ErrEnvironmentNotFound
				},
				GetEnvironmentFn: func(_ context.Context, o, e slug.Slug) (*model.Environment, error) { return nil, missing(o, e) },
				ListProjectEnvironmentsFn: func(_ context.Context, o, p slug.Slug, _ model.ListRequest) (model.ListResponse[model.ProjectEnvironment], error) {
					calls++
					assert.Equal(t, slug.Slug("acme"), o)
					assert.Equal(t, slug.Slug("ops"), p)
					return model.ListResponse[model.ProjectEnvironment]{}, environmentssvc.ErrProjectEnvironmentNotFound
				},
				EnableProjectEnvironmentFn: func(_ context.Context, o, p, e slug.Slug, _ model.EnableProjectEnvironment, _ model.EventActor) (*model.ProjectEnvironment, error) {
					assert.Equal(t, slug.Slug("ops"), p)
					return nil, missing(o, e)
				},
				ListRuntimeVariablesFn: func(_ context.Context, o, e slug.Slug, _ model.ListRequest) (model.ListResponse[model.RuntimeVariable], error) {
					return model.ListResponse[model.RuntimeVariable]{}, missing(o, e)
				},
				GetRuntimeVariableFn: func(_ context.Context, o, e slug.Slug, key string) (*model.RuntimeVariable, error) {
					assert.Equal(t, "prefix", key)
					return nil, missing(o, e)
				},
				ListEnvironmentSecretsFn: func(_ context.Context, o, e slug.Slug, _ model.ListRequest) (model.ListResponse[model.EnvironmentSecret], error) {
					return model.ListResponse[model.EnvironmentSecret]{}, missing(o, e)
				},
				GetEnvironmentSecretFn: func(_ context.Context, o, e slug.Slug, key string) (*model.EnvironmentSecret, error) {
					assert.Equal(t, "API_TOKEN", key)
					return nil, missing(o, e)
				},
				UpsertEnvironmentSecretFn: func(_ context.Context, o, e slug.Slug, input model.UpsertEnvironmentSecret, _ model.EventActor) (*model.EnvironmentSecret, error) {
					assert.Equal(t, "API_TOKEN", input.Key)
					assert.Equal(t, "synthetic-private-value", input.Value)
					return nil, missing(o, e)
				},
			}
			cfg := testServerConfig{authService: environmentRepositoryProofAuth(false), environmentsService: service}
			checkEnvironmentRepositoryProofResponse(t, cfg, tc.method, tc.path, tc.body, http.StatusForbidden)
			require.Zero(t, calls)
			cfg.authService = environmentRepositoryProofAuth(true)
			checkEnvironmentRepositoryProofResponse(t, cfg, tc.method, tc.path, tc.body, http.StatusNotFound)
			require.Equal(t, 1, calls)
		})
	}
}

func TestEnvironmentChangesRejectInvalidConfirmationAndEmptySecret(t *testing.T) {
	const env = "environments/prod"
	const project = "projects/ops/environments/prod"
	const variable = env + "/runtime-variables/prefix"
	const secret = env + "/secrets/API_TOKEN"
	const invalid = "?protected_environment_confirmation=bad!"
	for _, tc := range []struct {
		method, path string
		body         any
	}{
		{"DELETE", env + invalid, nil},
		{"DELETE", project + invalid, nil},
		{"DELETE", variable + invalid, nil},
		{"DELETE", secret + invalid, nil},
		{"PUT", secret, map[string]string{"value": "synthetic-private-value", "protected_environment_confirmation": "bad!"}},
		{"PUT", secret, map[string]string{"value": ""}},
		{"PUT", variable, map[string]string{"value": "test", "value_type": "text", "protected_environment_confirmation": "bad!"}},
		{"PUT", project, map[string]string{"protected_environment_confirmation": "bad!"}},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			checkEnvironmentRepositoryProofResponse(t, testServerConfig{authService: environmentRepositoryProofAuth(true), environmentsService: &fakeEnvironmentsService{}}, tc.method, tc.path, tc.body, http.StatusBadRequest)
		})
	}
}

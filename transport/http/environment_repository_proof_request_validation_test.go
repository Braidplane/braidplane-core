package http

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/service/proofreceiptsvc"
)

func TestEnvironmentRepositoryAndProofRejectInvalidPaths(t *testing.T) {
	const org = "bad!"
	const env = "acme/environments/bad!"
	const project = "acme/projects/bad!"
	const setup = "acme/projects/ops/repository-setups/bad!"
	const scope = "acme/projects/ops/environments/bad!"
	for _, tc := range []struct{ method, path string }{
		{"GET", org + "/environments"},
		{"POST", org + "/environments"},
		{"GET", env},
		{"PUT", env},
		{"DELETE", env},
		{"GET", project + "/environments"},
		{"PUT", project + "/environments/prod"},
		{"DELETE", "acme/projects/ops/environments/bad!"},
		{"GET", env + "/runtime-variables"},
		{"GET", env + "/runtime-variables/prefix"},
		{"PUT", env + "/runtime-variables/prefix"},
		{"DELETE", env + "/runtime-variables/prefix"},
		{"GET", env + "/secrets"},
		{"GET", env + "/secrets/API_TOKEN"},
		{"PUT", env + "/secrets/API_TOKEN"},
		{"DELETE", env + "/secrets/API_TOKEN"},
		{"GET", org + "/environments/prod/secrets/API_TOKEN/review"},
		{"GET", env + "/secrets/API_TOKEN/review"},
		{"GET", org + "/projects"},
		{"POST", org + "/projects"},
		{"GET", org + "/projects/ops"},
		{"GET", project},
		{"PUT", org + "/projects/ops"},
		{"PUT", project},
		{"DELETE", org + "/projects/ops"},
		{"PUT", org + "/projects/ops/pipeline-backend"},
		{"POST", project + "/pipeline-backend/template-review"},
		{"GET", project + "/repository-setup"},
		{"POST", project + "/repository-setup"},
		{"POST", project + "/repository-setup/abandon"},
		{"POST", project + "/repository-setup/github-authorization"},
		{"GET", project + "/repository-setups/setup"},
		{"GET", setup},
		{"POST", setup + "/provision-gitlab"},
		{"POST", project + "/repository-setups/setup/bind-gitlab-source"},
		{"GET", org + "/proof-configurations"},
		{"POST", org + "/data-sources/repository/proof/activation"},
		{"POST", "acme/data-sources/bad!/proof/activation"},
		{"GET", org + "/environments/prod"},
		{"GET", org + "/data-sources/repository/proof"},
		{"GET", "acme/data-sources/bad!/proof"},
		{"GET", scope + "/proof-receipts"},
		{"GET", scope + "/proof-receipts/proof-one"},
		{"GET", "acme/projects/ops/environments/prod/proof-receipts/bad!"},
		{"POST", scope + "/proof-operational-receipts"},
		{"POST", scope + "/proof-observation-previews"},
		{"GET", scope + "/proof-observation-reviews/review"},
		{"GET", "acme/projects/ops/environments/prod/proof-observation-reviews/bad!"},
		{"GET", org + "/gitlab-connection"},
		{"POST", org + "/gitlab-connection/refresh"},
		{"POST", "acme/data-sources/bad!/gitlab-connection"},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			app, store := newTestApp(t, testServerConfig{proofReceiptService: &fakeOperationalReceiptService{}, proofObservationService: &proofreceiptsvc.LiveCompiler{}, repositorySetupService: repositorySetupFake{}, authService: environmentRepositoryProofAuth(false)})
			req := jsonRequest(t, tc.method, "/organizations/"+tc.path, nil)
			resp := authenticatedRequest(t, app, store, "johndoe", req)
			defer func() { require.NoError(t, resp.Body.Close()) }()
			require.Equal(t, http.StatusBadRequest, resp.StatusCode)
		})
	}
}

func TestEnvironmentRepositoryAndProofRejectArrayBodies(t *testing.T) {
	for _, tc := range []struct{ method, path string }{
		{"POST", "environments"},
		{"PUT", "environments/prod"},
		{"PUT", "projects/ops/environments/prod"},
		{"PUT", "environments/prod/runtime-variables/prefix"},
		{"PUT", "environments/prod/secrets/API_TOKEN"},
		{"POST", "projects"},
		{"PUT", "projects/ops"},
		{"PUT", "projects/ops/pipeline-backend"},
		{"POST", "projects/ops/pipeline-backend/template-review"},
		{"POST", "projects/ops/repository-setup"},
		{"POST", "projects/ops/repository-setup/abandon"},
		{"POST", "projects/ops/repository-setup/github-authorization"},
		{"POST", "gitlab-connection/authorization"},
		{"PUT", "data-sources/repository/proof"},
		{"POST", "projects/ops/environments/prod/proof-operational-receipts"},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			checkEnvironmentRepositoryProofResponse(t, testServerConfig{authService: environmentRepositoryProofAuth(true), proofReceiptService: &fakeOperationalReceiptService{}, repositorySetupService: repositorySetupFake{}}, tc.method, tc.path, []string{"wrong-shape"}, http.StatusBadRequest)
		})
	}
}

func TestEnvironmentRepositoryAndProofRejectInvalidChanges(t *testing.T) {
	const activation = "data-sources/repository/proof/activation"
	for _, tc := range []struct {
		method, path string
		body         any
	}{
		{"POST", "environments", map[string]string{"name": "Production", "slug": "bad!"}},
		{"PUT", "environments/prod", map[string]any{"name": "Production", "color": "red", "protected": true, "protected_environment_confirmation": "bad!"}},
		{"PUT", "environments/prod/runtime-variables/prefix", map[string]string{"value": "data", "value_type": "unknown-type"}},
		{"POST", "projects/ops/repository-setup", map[string]string{"provider": "invalid"}},
		{"POST", "projects/ops/repository-setup/abandon", map[string]string{"setup_slug": "bad!"}},
		{"PUT", "projects/ops/pipeline-backend", map[string]string{"data_source_slug": "bad!"}},
		{"POST", "projects/ops/pipeline-backend/template-review", map[string]string{"data_source_slug": "bad!"}},
		{"POST", activation, []string{"wrong-shape"}},
		{"POST", activation, map[string]string{"expected_repository_id": "42"}},
		{"POST", activation, map[string]any{"expected_repository_id": "42", "targets": []map[string]string{{"project_slug": "ops", "environment_slug": "bad!"}}}},
		{"PUT", "data-sources/repository/proof", map[string]any{"targets": []map[string]string{{"project_slug": "bad!", "environment_slug": "prod"}}}},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			checkEnvironmentRepositoryProofResponse(t, testServerConfig{authService: environmentRepositoryProofAuth(true), proofReceiptService: &fakeOperationalReceiptService{}, repositorySetupService: repositorySetupFake{}}, tc.method, tc.path, tc.body, http.StatusBadRequest)
		})
	}
}

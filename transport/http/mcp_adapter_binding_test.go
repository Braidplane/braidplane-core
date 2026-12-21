package http

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
)

// Exercise the adapter boundary independently of the SDK's schema validation.
// A failed binding must never leave an executable invocation behind.
func TestMCPToolBoundaryArgumentBinding(t *testing.T) {
	tools, err := (&server{queriesService: &fakeQueriesService{}}).coreMCPTools()
	require.NoError(t, err)
	require.NotEmpty(t, tools)
	for _, tool := range tools {
		t.Run(tool.Name, func(t *testing.T) {
			var schema struct {
				Properties map[string]struct{ Properties map[string]json.RawMessage }
			}
			require.NoError(t, json.Unmarshal(tool.InputSchema, &schema))
			if len(schema.Properties) == 0 {
				return
			}
			reject := func(t *testing.T, raw json.RawMessage) {
				t.Helper()
				inv, err := tool.Prepare(raw)
				require.Error(t, err, "%s", raw)
				require.Nil(t, inv.Execute)
			}
			reject(t, json.RawMessage("[]"))
			path := map[string]string{}
			for key := range schema.Properties["path"].Properties {
				path[key] = "sample"
			}
			for key := range path {
				if !strings.HasSuffix(key, "_slug") && key != "runtime_variable_key" && key != "environment_secret_key" {
					continue
				}
				t.Run(key, func(t *testing.T) {
					path[key] = "bad slug"
					raw, err := json.Marshal(map[string]any{"path": path})
					require.NoError(t, err)
					reject(t, raw)
					path[key] = "sample"
				})
			}
		})
	}
}

func TestMCPToolBoundaryPipelineOwnerRequired(t *testing.T) {
	s := &server{}
	for name, prepare := range map[string]func(json.RawMessage) (MCPInvocation, error){
		"delete draft":   s.prepareMCPDeletePipelineDraft,
		"publish draft":  s.prepareMCPPublishPipelineDraft,
		"save draft":     s.prepareMCPSavePipelineDraft,
		"list proposals": s.prepareMCPListPipelineCreationProposals,
		"get proposal":   s.prepareMCPGetPipelineCreationProposal,
	} {
		t.Run(name, func(t *testing.T) {
			inv, err := prepare(json.RawMessage(`{"path":{"project_slug":"billing","pipeline_slug":"invoice","creation_slug":"request"},"body":{}}`))
			require.NoError(t, err)
			require.Equal(t, "billing", inv.Target.ProjectSlug.String())
			result, err := inv.Execute(t.Context(), "acme")
			require.EqualError(t, err, apierror.UserPrincipalRequired().Error())
			require.Nil(t, result)
		})
	}
}

func TestMCPToolBoundaryDeploymentTargets(t *testing.T) {
	s := &server{}
	for _, tc := range []struct {
		kind, purpose string
		prepare       func(json.RawMessage) (MCPInvocation, error)
	}{
		{"deployed_pipelines", "authored_baseline", s.prepareMCPCompareDeployment},
		{"deployment_targets", "authored", s.prepareMCPPreviewDeployment},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			inv, err := tc.prepare(json.RawMessage(`{"path":{"project_slug":"billing","environment_slug":"prod","pipeline_slug":"invoice"}}`))
			require.NoError(t, err)
			require.Equal(t, model.Read, inv.Action)
			require.Equal(t, model.ResourcePipelines, inv.Resource)
			require.Equal(t, model.AuthorizationTarget{Kind: tc.kind, ProjectSlug: "billing", EnvironmentSlug: "prod", Slug: "invoice"}, inv.Target)
			require.Equal(t, []MCPAdditionalCheck{{Purpose: tc.purpose, Target: model.AuthorizationTarget{Kind: "pipelines", ProjectSlug: "billing", Slug: "invoice"}}}, inv.AdditionalChecks)
		})
	}
}

func TestMCPToolBoundaryMissingOrganizationAbuseControl(t *testing.T) {
	s := &server{}
	for name, prepare := range map[string]func(json.RawMessage) (MCPInvocation, error){
		"provision repository":               s.prepareMCPGitLabRepositoryProvision,
		"abandon repository":                 s.prepareMCPRepositorySetupAbandon,
		"execute query":                      s.prepareMCPExecuteQuery,
		"list branches":                      s.prepareMCPListDataSourceBranches,
		"list repositories":                  s.prepareMCPListDataSourceProviderRepositories,
		"select repository":                  s.prepareMCPSelectDataSourceProviderRepository,
		"refresh schema":                     s.prepareMCPRefreshDataSourceSchema,
		"attach credentials":                 s.prepareMCPAttachDataSourceOrganizationGitLabConnection,
		"create notification connection":     s.prepareMCPCreateNotificationConnection,
		"disconnect notification connection": s.prepareMCPDisconnectNotificationConnection,
	} {
		t.Run(name, func(t *testing.T) {
			inv, err := prepare(json.RawMessage(`{"path":{"ds_slug":"warehouse","query_slug":"orders","notification_connection_slug":"alerts","project_slug":"billing","setup_slug":"setup"},"body":{"setup_slug":"setup"}}`))
			require.NoError(t, err)
			result, err := inv.Execute(t.Context(), "acme")
			require.Nil(t, result)
			require.EqualError(t, err, apierror.InternalServerError().Error())
		})
	}
}

func TestMCPToolBoundaryMissingPolicyContext(t *testing.T) {
	s := &server{}
	for name, prepare := range map[string]func(json.RawMessage) (MCPInvocation, error){
		"confirm deployment": s.prepareMCPConfirmPipelineDeployment,
		"replay delivery":    s.prepareMCPReplayPipelineWebhookDelivery,
		"profile":            s.prepareMCPGetUserProfile,
		"update profile":     s.prepareMCPPatchUserProfile,
		"invitations":        s.prepareMCPListMyMemberInvitations,
		"organizations":      s.prepareMCPListMyOrganizations,
		"alert destinations": s.prepareMCPListAlertDestinations,
		"readiness":          s.prepareMCPReadiness,
		"run":                s.prepareMCPGetPipelineRun,
		"triggers":           s.prepareMCPListPipelineTriggers,
		"validate":           s.prepareMCPValidatePipeline,
		"revalidate":         s.prepareMCPRevalidatePipeline,
		"validation history": s.prepareMCPListPipelineValidationResults,
		"validation result":  s.prepareMCPGetPipelineValidationResult,
	} {
		t.Run(name, func(t *testing.T) {
			inv, err := prepare(json.RawMessage(`{"path":{"project_slug":"billing","environment_slug":"prod","pipeline_slug":"invoice","run_slug":"sample","validation_slug":"check"}}`))
			require.NoError(t, err)
			result, err := inv.Execute(t.Context(), "acme")
			require.ErrorContains(t, err, "missing its authorized")
			require.Nil(t, result)
		})
	}
}

func TestMCPToolBoundaryInvalidNestedArguments(t *testing.T) {
	s := &server{}
	const invalidSlug = `{"slug":"bad slug"}`
	const confirmation = `{"protected_environment_confirmation":"bad slug"}`
	const confirmations = `{"protected_environment_confirmations":["bad slug"]}`
	for _, tc := range []struct {
		name        string
		prepare     func(json.RawMessage) (MCPInvocation, error)
		body, query string
	}{
		{"page limit", s.prepareMCPListProjects, "", `{"limit":1.5}`},
		{"create environment", s.prepareMCPCreateEnvironment, invalidSlug, ""},
		{"update environment", s.prepareMCPUpdateEnvironment, `{"color":"gray","protected_environment_confirmation":"bad slug"}`, ""},
		{"delete environment", s.prepareMCPDeleteEnvironment, "", confirmation},
		{"enable environment", s.prepareMCPEnableProjectEnvironment, confirmation, ""},
		{"disable environment", s.prepareMCPDisableProjectEnvironment, "", confirmation},
		{"put variable", s.prepareMCPUpsertEnvironmentRuntimeVariable, `{"value_type":"text","value":"west","protected_environment_confirmation":"bad slug"}`, ""},
		{"delete variable", s.prepareMCPDeleteEnvironmentRuntimeVariable, "", confirmation},
		{"delete secret", s.prepareMCPDeleteEnvironmentSecret, "", confirmation},
		{"put definition", s.prepareMCPUpsertRuntimeVariableDefinition, `{"value_type":"text","protected_environment_confirmations":["bad slug"]}`, ""},
		{"delete definition", s.prepareMCPDeleteRuntimeVariableDefinition, "", confirmations},
		{"create reference", s.prepareMCPCreateDataSourceRef, invalidSlug, ""},
		{"update reference", s.prepareMCPUpdateDataSourceRef, `{"data_source_type":"unknown"}`, ""},
		{"source identity", s.prepareMCPUpsertDataSourceBinding, `{"data_source_slug":"bad slug"}`, ""},
		{"bind source", s.prepareMCPUpsertDataSourceBinding, `{"data_source_slug":"warehouse","protected_environment_confirmation":"bad slug"}`, ""},
		{"unbind source", s.prepareMCPDeleteDataSourceBinding, "", confirmation},
		{"create destination", s.prepareMCPCreateAlertDestination, invalidSlug, ""},
		{"update destination", s.prepareMCPUpdateAlertDestination, `{"type":"not-a-destination"}`, ""},
		{"create Slack without connection", s.prepareMCPCreateAlertDestination, `{"type":"slack"}`, ""},
		{"update Slack without connection", s.prepareMCPUpdateAlertDestination, `{"type":"slack"}`, ""},
		{"create trigger", s.prepareMCPCreatePipelineTrigger, invalidSlug, ""},
		{"update trigger", s.prepareMCPUpdatePipelineTrigger, `{"type":"not-a-trigger"}`, ""},
		{"update source", s.prepareMCPUpdateDataSource, "[]", ""},
		{"select repository", s.prepareMCPSelectDataSourceProviderRepository, "[]", ""},
		{"create policy", s.prepareMCPCreateAlertPolicy, invalidSlug, ""},
		{"update policy", s.prepareMCPUpdateAlertPolicy, `{"scope":{"project_slug":"bad slug"}}`, ""},
		{"create organization", s.prepareMCPCreateOrganization, invalidSlug, ""},
		{"abandon setup", s.prepareMCPRepositorySetupAbandon, `{"setup_slug":"bad slug"}`, ""},
		{"create contract", s.prepareMCPCreateODCSContract, "[]", ""},
		{"contract identity", s.prepareMCPCreateODCSContract, invalidSlug, ""},
		{"update contract", s.prepareMCPUpdateODCSContract, "[]", ""},
		{"create revision", s.prepareMCPCreateODCSRevision, "[]", ""},
		{"revision identity", s.prepareMCPCreateODCSRevision, invalidSlug, ""},
		{"import artifacts", s.prepareMCPImportODCSArtifacts, "[]", ""},
		{"revision impact", s.prepareMCPPreviewODCSRevisionImpact, "[]", ""},
		{"create query", s.prepareMCPCreateQuery, "[]", ""},
		{"update query", s.prepareMCPUpdateQuery, "[]", ""},
		{"execute query", s.prepareMCPExecuteQuery, "[]", ""},
		{"save draft", s.prepareMCPSavePipelineDraft, "[]", ""},
		{"propose update", s.prepareMCPProposePipelineUpdate, "[]", ""},
		{"execute pipeline", s.prepareMCPExecutePipeline, "[]", ""},
		{"reconcile", s.prepareMCPReconcilePipelines, "[]", ""},
		{"report ID", s.prepareMCPReconcilePipelines, `{"report_chunk":{"id":"00000000-0000-0000-0000-000000000000"}}`, ""},
		{"report sequence", s.prepareMCPReconcilePipelines, `{"report_chunk":{"id":"10000000-0000-4000-8000-000000000001","sequence":2147483648}}`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := map[string]any{"path": map[string]string{
				"project_slug": "billing", "environment_slug": "prod", "pipeline_slug": "invoice",
				"runtime_variable_key": "REGION", "environment_secret_key": "TOKEN",
				"data_source_ref_slug": "warehouse", "ds_slug": "source", "query_slug": "orders",
				"pipeline_trigger_slug": "trigger", "alert_destination_slug": "email", "alert_policy_slug": "alerts", "contract_slug": "ledger",
			}}
			if tc.body != "" {
				args["body"] = json.RawMessage(tc.body)
			}
			if tc.query != "" {
				args["query"] = json.RawMessage(tc.query)
			}
			raw, err := json.Marshal(args)
			require.NoError(t, err)
			inv, err := tc.prepare(raw)
			require.Error(t, err)
			require.Nil(t, inv.Execute)
			if strings.Contains(tc.body+tc.query, "protected_environment_confirmation") {
				// Changing just the confirmation must make the request bindable.
				valid := strings.ReplaceAll(string(raw), "bad slug", "prod")
				accepted, err := tc.prepare(json.RawMessage(valid))
				require.NoError(t, err)
				require.NotNil(t, accepted.Execute)
			}
		})
	}
}

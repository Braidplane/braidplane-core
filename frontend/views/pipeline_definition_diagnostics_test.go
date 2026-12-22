package views

import (
	"bytes"
	"encoding/json"
	"html"
	"testing"

	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
)

func TestPipelineSpecKeepsValidStepsAfterMalformedDefinitions(t *testing.T) {
	t.Parallel()
	var pipeline api.Pipeline
	require.NoError(t, json.Unmarshal([]byte(`[
{"kind":false},
{"kind":"input","slug":[]},
{"kind":"query","slug":[]},
{"kind":"transform","slug":[]},
{"kind":"sink","slug":[]},
{"kind":"input","slug":"intact","input":{}}
]`), &pipeline.Spec.Steps))
	var out bytes.Buffer
	require.NoError(t, PipelineSpecProjectionPanel(&pipeline, false).Render(t.Context(), &out))
	require.Contains(t, out.String(), "6 steps")
	require.Contains(t, out.String(), "intact")
	require.Equal(t, []string{
		"step 1 could not be decoded", "step 2 could not be decoded", "step 3 could not be decoded",
		"step 4 could not be decoded", "step 5 could not be decoded",
	}, PipelineSpecProjectionFromPipeline(&pipeline).DecodeIssues)
	require.Contains(t, out.String(), "step 5 could not be decoded")
	require.NotContains(t, out.String(), "step 6 could not be decoded")
}

func TestPipelineContractDistinguishesNullabilityAndBounds(t *testing.T) {
	t.Parallel()
	var fields []api.PipelineSchemaContractField
	require.NoError(t, json.Unmarshal([]byte(`[
{"required":true,"nullable":true,"validations":{"min":0,"max":10}},
{"nullable":false,"validations":{"max_length":8,"enum":["active","pending","archived","removed"]}}
]`), &fields))
	require.Equal(t, []string{"required", "nullable", "min 0", "max 10"}, PipelineSpecContractFieldLabels(fields[0]))
	require.Equal(t, []string{"optional", "non-null", "max_length 8", "enum active, pending, archived, +1"}, PipelineSpecContractFieldLabels(fields[1]))
}

func TestPipelineReadinessExplainsUnresolvedRequirements(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ code, action, reason string }{
		{"missing_ref", "", "braidplane data-source-ref create"},
		{"invalid_ref_type", "", "Logical reference has an incompatible type"},
		{"invalid_target_type", "", "Bound target has an incompatible type"},
		{"inactive_target", "", "Bound target is inactive"},
		{"missing_capability", "update_ref_capabilities", "Logical reference lacks the required capability"},
		{"missing_capability", "", "Bound target lacks the required capability"},
		{"variable_type_mismatch", "", "Runtime variable type mismatch"},
		{"operation_wrong_data_source", "", "Saved operation belongs to a different data source"},
		{"operation_unbound", "", "Bind the data-source reference"},
		{"incompatible_operation_type", "", "Choose a saved operation compatible with the bound connector"},
		{"missing_operation_capability", "", "supports this step’s source or sink role"},
		{"incompatible_operation_contract", "", "so their contracts agree"},
		{"missing_operation_parameter", "", "Supply the required saved-operation parameters"},
		{"unknown_requirement", "", "unknown requirement"},
	} {
		report := api.ReadinessReport{Environments: []api.ReadinessEnvironment{{
			EnvironmentSlug: "dev",
			Diagnostics:     []api.ReadinessDiagnostic{{RequirementKey: "orders", Code: tc.code, NextAction: tc.action}},
		}}}
		var out bytes.Buffer
		require.NoError(t, PipelineReadinessPanel("shop", "sales", &api.Pipeline{}, &report, nil).Render(t.Context(), &out))
		require.Contains(t, out.String(), "Requirement details unavailable.")
		require.Contains(t, out.String(), tc.reason, tc.code)
	}
}

func TestUnversionedPipelineLinksToEnvironmentBindings(t *testing.T) {
	t.Parallel()
	requirements := []api.ReadinessRequirement{
		{Kind: "data_source_ref", Key: "orders", Status: api.ReadinessStatusBlocked},
		{Kind: "runtime_variable", Key: "region", Status: api.ReadinessStatusWarning},
		{Kind: "saved_operation", Key: "lookup", Status: api.ReadinessStatusBlocked},
	}
	report := api.ReadinessReport{Environments: []api.ReadinessEnvironment{{EnvironmentSlug: "dev", Requirements: &requirements}}}
	var out bytes.Buffer
	require.NoError(t, PipelineReadinessPanel("shop", "sales", &api.Pipeline{Slug: "daily"}, &report, nil).Render(t.Context(), &out))
	require.Contains(t, html.UnescapeString(out.String()), ProjectEnvironmentConfigurationHref("shop", "sales", "dev", "dev")+`#project-binding-matrix">Manage bindings`)
	require.Contains(t, out.String(), RuntimeVariableComparisonHref("shop", "", "", "")+`">Compare runtime variables`)
	require.NotContains(t, out.String(), "Review saved operations")
}

func TestProjectReadinessSeparatesReferenceAndTargetRepairs(t *testing.T) {
	t.Parallel()
	groups := projectReadinessGroups("shop", "sales", api.ReadinessEnvironment{EnvironmentSlug: "dev", Diagnostics: []api.ReadinessDiagnostic{
		{PipelineSlug: "daily", RequirementKey: "orders", Code: "invalid_ref_type"},
		{PipelineSlug: "daily", RequirementKey: "orders", Code: "missing_capability", NextAction: "update_ref_capabilities"},
		{PipelineSlug: "daily", RequirementKey: "archive", Code: "missing_capability"},
	}})
	repairs := map[string][]string{}
	for _, group := range groups {
		if len(group.keys) > 0 {
			repairs[group.label] = group.keys
		}
	}
	require.Equal(t, map[string][]string{"Invalid logical refs": {"daily/orders"}, "Invalid bindings": {"daily/archive"}}, repairs)
}

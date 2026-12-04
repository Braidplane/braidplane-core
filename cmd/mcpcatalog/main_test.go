package main

import (
	"strings"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/stretchr/testify/require"
)

func TestMCPCatalogFreshness(t *testing.T) {
	require.NoError(t, generate("../..", true))
}

func TestMCPClassificationRejectsCoverageDrift(t *testing.T) {
	policy := map[string]binding{"newAction": {Method: "POST"}}
	_, err := classify(policy, nil, nil)
	require.ErrorContains(t, err, "missing coverage classification")
	_, err = classify(policy, [][]string{{"newAction", "workflow_stage", "", "write", "", "Verify scope"}}, nil)
	require.ErrorContains(t, err, "missing workflow mapping")
	_, err = classify(policy, [][]string{{"newAction", "tool", "", "", "", ""}}, nil)
	require.ErrorContains(t, err, "missing or inconsistent tool mapping")
}

func TestMCPCatalogRejectsMalformedInputs(t *testing.T) {
	require.Equal(t, "/projects/{slug}:deploy/plan:latest", openAPIPath(`/projects/:slug\:deploy/plan\:latest`))
	_, err := readRows("coverage.csv", strings.NewReader("one,two,three,four,five\na,b,c,d,e\n"), 6)
	require.ErrorContains(t, err, "read coverage.csv: expected 6 columns")
	doc, err := openapi3.NewLoader().LoadFromData([]byte(`
openapi: 3.0.4
info: {title: Test, version: "1"}
paths:
  /projects/{project_slug}:
    get:
      operationId: getProject
      responses:
        "200": {description: OK}
`))
	require.NoError(t, err)
	rest := [][]string{{"getProject", "GET", "/projects/:project_slug", "tenant", "delegated user", "", "", ""}}
	_, err = publicOperationPolicy(doc, rest)
	require.NoError(t, err)
	rest[0][2] = "/projects"
	_, err = publicOperationPolicy(doc, rest)
	require.ErrorContains(t, err, "Core policy path /projects does not match OpenAPI path /projects/{project_slug}")
}

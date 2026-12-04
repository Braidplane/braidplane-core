package main

import (
	"testing"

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

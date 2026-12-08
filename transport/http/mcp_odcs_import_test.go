package http

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	apischema "github.com/Braidplane/braidplane-core/api-schema"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
)

func TestODCSImportReceiptFitsMCPWithoutOriginalBytes(t *testing.T) {
	rawSchema, err := apischema.MCPObjectSchema("ODCSArtifactImportMCPReceipt")
	require.NoError(t, err)
	schema, err := compileMCPObject(rawSchema)
	require.NoError(t, err)
	artifact := model.ODCSArtifact{
		SourceRepo: "git.example.test/team/contracts", Path: "contracts/a.yaml", Format: "yaml",
		ContractSlug: "contract", RevisionSlug: "revision", Digest: "digest", ArtifactDigest: "artifact-digest",
		Original: []byte(strings.Repeat("x", mcpMaxToolResultBytes)),
	}
	input := &model.ODCSArtifactImport{
		Commit: strings.Repeat("a", 40), Applied: true, Artifacts: []model.ODCSArtifact{artifact},
	}
	receipt, err := odcsArtifactImportReceipt(input)
	require.NoError(t, err)
	require.Len(t, receipt.Artifacts, 1)
	require.False(t, receipt.DetailsTruncated)
	encoded, err := json.Marshal(receipt)
	require.NoError(t, err)
	require.NotContains(t, string(encoded), `"original"`)
	require.True(t, validMCPValue(schema, encoded))

	for range 127 {
		artifact.Path = "contracts/" + strings.Repeat("a", 1000) + ".yaml"
		input.Artifacts = append(input.Artifacts, artifact)
	}
	receipt, err = odcsArtifactImportReceipt(input)
	require.NoError(t, err)
	require.True(t, receipt.Applied)
	require.Equal(t, input.Commit, receipt.Commit)
	require.Equal(t, 128, receipt.ArtifactCount)
	require.True(t, receipt.DetailsTruncated)
	require.Empty(t, receipt.Artifacts)
	encoded, err = json.Marshal(receipt)
	require.NoError(t, err)
	require.LessOrEqual(t, len(encoded), mcpMaxToolResultBytes)
	require.True(t, validMCPValue(schema, encoded))
}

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

func TestODCSImportArtifactSelectionFitsMCPForLongPaths(t *testing.T) {
	encodedSchema, err := apischema.MCPObjectSchema("ODCSArtifactImportMCPReceipt")
	require.NoError(t, err)
	schema, err := compileMCPObject(encodedSchema)
	require.NoError(t, err)
	artifact := model.ODCSArtifact{
		SourceRepo: "git.example.test/team/contracts", Path: "contracts/" + strings.Repeat("\x01", 1005) + ".yaml",
		Format: "yaml", ContractSlug: "contract", RevisionSlug: "revision", Digest: "digest", ArtifactDigest: "artifact-digest",
		Original: []byte(strings.Repeat("x", maxODCSPreviewSegmentBytes+2)),
	}
	input := &model.ODCSArtifactImport{
		Commit: strings.Repeat("a", 40), Artifacts: make([]model.ODCSArtifact, 128),
	}
	input.Artifacts[127] = artifact
	index := mcpInteger(127)
	selection := odcsArtifactPreviewSelection{Index: &index}
	first, err := selectedODCSArtifactPreview(input, &selection)
	require.NoError(t, err)
	require.Len(t, first.Original, maxODCSPreviewSegmentBytes)
	require.NotNil(t, first.NextByteOffset)
	require.Equal(t, 128, first.ArtifactCount)
	payload, err := json.Marshal(mcpODCSImportReceipt{Commit: input.Commit, ArtifactCount: 128, ArtifactPreview: first})
	require.NoError(t, err)
	require.LessOrEqual(t, len(payload), mcpMaxToolResultBytes)
	require.True(t, validMCPValue(schema, payload))

	selection.ByteOffset = mcpInteger(*first.NextByteOffset)
	last, err := selectedODCSArtifactPreview(input, &selection)
	require.NoError(t, err)
	require.Equal(t, artifact.Original[*first.NextByteOffset:], last.Original)
	require.Nil(t, last.NextByteOffset)
	selection.ByteOffset = mcpInteger(len(artifact.Original))
	_, err = selectedODCSArtifactPreview(input, &selection)
	require.Error(t, err)
}

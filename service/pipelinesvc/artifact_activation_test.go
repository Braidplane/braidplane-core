package pipelinesvc

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
)

func TestArtifactTargetRefusesUnsupportedStorageAndFormatBeforeQualification(t *testing.T) {
	plan := &deploymentplan.Plan{
		Pipeline: &pipelinespec.Pipeline{Steps: []pipelinespec.Step{
			{Slug: "input", Query: &pipelinespec.QueryRef{ArtifactInput: true}},
		}},
		Targets: []deploymentplan.Target{{Step: "input", Role: "query", BindingRevision: "fixture"}},
	}
	// A transaction manager is only needed after the artifact operation is accepted.
	svc := &service{artifact: &ftpArtifactRuntime{}}
	for _, tc := range []struct {
		name string
		kind model.DataSourceType
		stmt string
	}{
		{"unsupported storage", model.DataSourceTypeS3, `{"operation":"read","format":"csv","path":"input.csv"}`},
		{"unsupported format", model.DataSourceTypeFTP, `{"operation":"read","format":"json","path":"input.csv"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := json.Marshal(map[string]string{"statement": tc.stmt})
			require.NoError(t, err)
			pin, err := json.Marshal(contractplan.OperationContent{Data: data})
			require.NoError(t, err)
			compiled := &contractplan.Plan{Operations: []contractplan.Operation{
				{Step: "input", Role: "query", DataSourceType: tc.kind, Content: pin},
			}}
			_, err = svc.artifactTargetQualifications(t.Context(), plan, compiled)
			require.ErrorIs(t, err, errArtifactBinding)
		})
	}
}

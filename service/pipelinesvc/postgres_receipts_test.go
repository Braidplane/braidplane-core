package pipelinesvc

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/pipeline/postgresreceipt"
	pipelinesrepo "github.com/Braidplane/braidplane-core/postgres/pipelines"
)

func TestReceiptCannotDeployWithoutCompiledPlan(t *testing.T) {
	v := &pipelinesrepo.PipelineVersion{SpecJSONB: []byte(`{"steps":[{"kind":"sink","slug":"write","sink":{"postgres_receipt":"insert_v1"}}]}`)}
	_, err := new(service).prepareDeploymentResolution(t.Context(), nil, "org", "project", "dev", v, DeployPipelineRequest{}, false, nil)
	require.ErrorIs(t, err, postgresreceipt.ErrDisabled)
}

package spec

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTransformInputExpectationsDecodeAndRoundTrip(t *testing.T) {
	t.Parallel()

	const document = `{"metadata":{"slug":"settlement-compare","name":"Settlement compare"},"steps":[{"kind":"transform","slug":"compare","transform":{"inputs":{"settlements":"fetch-settlements","ledger":"fetch-ledger"},"input_expectations":{"ledger":"nonempty","settlements":"any"},"sql":"SELECT ref FROM settlements","output_kind":"rows"}}]}`
	fromJSON, err := DecodeJSON([]byte(document))
	require.NoError(t, err)
	require.Equal(t, TransformInputExpectationNonEmpty, fromJSON.Steps[0].Transform.InputExpectations["ledger"])
	require.Equal(t, TransformInputExpectationAny, fromJSON.Steps[0].Transform.InputExpectations["settlements"])

	encoded, err := json.Marshal(fromJSON)
	require.NoError(t, err)
	decoded, err := DecodeJSON(encoded)
	require.NoError(t, err)
	require.Equal(t, fromJSON.Steps[0].Transform.InputExpectations, decoded.Steps[0].Transform.InputExpectations)

	fromYAML, err := Load("compare.pipeline.yaml", []byte(`metadata:
  slug: settlement-compare
  name: Settlement compare
steps:
  - kind: transform
    slug: compare
    transform:
      inputs:
        settlements: fetch-settlements
        ledger: fetch-ledger
      input_expectations:
        ledger: nonempty
      sql: SELECT ref FROM settlements
      output_kind: rows
`))
	require.NoError(t, err)
	require.Equal(t, map[string]TransformInputExpectation{"ledger": TransformInputExpectationNonEmpty}, fromYAML.Steps[0].Transform.InputExpectations)
}

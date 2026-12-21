package http

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestMCPToolBoundaryPublicArgumentLimits(t *testing.T) {
	schema, err := compileMCPObject([]byte(`{
"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object",
"properties":{
"count":{"type":"integer","exclusiveMinimum":0,"exclusiveMaximum":5},
"labels":{"type":"array","maxItems":1},
"key":{"type":"string","minLength":2,"maxLength":5}
}}`))
	require.NoError(t, err)
	for _, tc := range []struct{ input, detail string }{
		{`{"count":0}`, "count must be greater than 0"},
		{`{"count":5}`, "count must be less than 5"},
		{`{"labels":["private","value"]}`, "labels allows at most 1 items"},
		{`{"key":"x"}`, "key must have at least 2 character(s)"},
		{`{"key":"private"}`, "key allows at most 5 characters"},
	} {
		_, err := mcpToolArguments(schema, json.RawMessage(tc.input), "")
		require.Error(t, err)
		require.Equal(t, tc.detail, xerror.PublicDetail(err))
	}
}

func TestMCPToolBoundaryQueryIntegerAlternatives(t *testing.T) {
	schema, err := compileMCPObject([]byte(`{
"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object",
"$defs":{"limit":{"type":"integer"}},
"properties":{
"values":{"type":"array","items":{"allOf":[{"$ref":"#/$defs/limit"}]}},
"unique":{"oneOf":[{"type":"integer"},{"type":"string"}]},
"ambiguous":{"anyOf":[{"type":"integer"},{"type":"number"}]}
}}`))
	require.NoError(t, err)
	raw, err := mcpToolArguments(schema, json.RawMessage(`{"values":[1e2],"unique":2.0,"ambiguous":3.0}`), "updateQuery")
	require.NoError(t, err)
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &fields))
	require.Equal(t, "[100]", string(fields["values"]))
	require.Equal(t, "2", string(fields["unique"]))
	require.Equal(t, "3.0", string(fields["ambiguous"]))
	for _, input := range []string{`{"values":[9223372036854775808]}`, `{"unique":-9223372036854775809}`} {
		raw, err := mcpToolArguments(schema, json.RawMessage(input), "updateQuery")
		require.ErrorContains(t, err, "signed 64-bit integer")
		require.Nil(t, raw)
	}
}

func TestMCPToolBoundaryRawRevisionValidation(t *testing.T) {
	for _, raw := range []string{"[]", `{"body":[]}`} {
		require.Error(t, validateRawMCPArguments("createODCSRevision", json.RawMessage(raw)))
	}
}

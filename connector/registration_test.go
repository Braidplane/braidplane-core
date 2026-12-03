package connector

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/model"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func testRegistration() Registration {
	return Registration{
		ID: "test-co/feed", Name: "Fixture feed",
		Config: []Field{{Key: "dataset", Label: "Dataset", Type: FieldString, Required: true}},
		Token:  []Field{{Key: "key", Label: "Key", Type: FieldString, Required: true}},
		Operations: []ReadOperation{{
			Key: "list_records", Label: "List records",
			Fields:  []Field{{Key: "minimum_id", Label: "Minimum ID", Type: FieldInteger}},
			Columns: []Field{{Key: "id", Label: "ID", Type: FieldInteger}},
		}},
		New: func(context.Context, json.RawMessage, json.RawMessage) (ReadAdapter, error) {
			return &testReadAdapter{}, nil
		},
	}
}

func TestRegistryEnablementAndDefinitions(t *testing.T) {
	registration := testRegistration()
	defaults, err := NewRegistry(nil, nil, registration)
	require.NoError(t, err)
	require.Equal(t, Available, defaults.Availability(model.DataSourceTypePostgres, "").Code)
	require.Equal(t, OperatorDisabled, defaults.Availability(registration.ID, MethodToken).Code)

	none, err := NewRegistry([]string{}, nil, registration)
	require.NoError(t, err)
	require.Equal(t, OperatorDisabled, none.Availability(model.DataSourceTypePostgres, "").Code)
	require.Equal(t, Unsupported, none.Availability("missing/feed", "").Code)

	enabled, err := NewRegistry([]string{registration.ID.String()}, nil, registration)
	require.NoError(t, err)
	require.Equal(t, Available, enabled.Availability(registration.ID, MethodToken).Code)
	require.Equal(t, Unsupported, enabled.Availability(registration.ID, MethodOAuth).Code)
	require.Equal(t, OperatorDisabled, enabled.Availability(model.DataSourceTypePostgres, "").Code)
	registration.Config[0].Key = "mutated_after_startup"
	require.NoError(t, enabled.ValidateConfig(registration.ID, []byte(`{"dataset":"fixture"}`)))

	for _, selected := range [][]string{{"bad/name"}, {"postgres", "postgres"}, {"POSTGRES"}} {
		_, err := NewRegistry(selected, nil)
		require.Error(t, err)
	}
	for name, modify := range map[string]func(*Registration){
		"bad ID":              func(reg *Registration) { reg.ID = "Mixed/feed" },
		"bundled ID":          func(reg *Registration) { reg.ID = model.DataSourceTypePostgres },
		"colliding keys":      func(reg *Registration) { reg.Token[0].Key = reg.Config[0].Key },
		"missing constructor": func(reg *Registration) { reg.New = nil },
	} {
		t.Run(name, func(t *testing.T) {
			reg := testRegistration()
			modify(&reg)
			_, err := NewRegistry(nil, nil, reg)
			require.Error(t, err)
		})
	}
	_, err = NewRegistry(nil, nil, testRegistration(), testRegistration())
	require.ErrorContains(t, err, "duplicate connector ID")
}

func TestRegisteredConnectorValidatesAndSanitizesAtDispatch(t *testing.T) {
	const token = "synthetic-token-marker"
	registration := testRegistration()
	adapter := &testReadAdapter{token: token}
	var constructions int
	registration.New = func(_ context.Context, _, _ json.RawMessage) (ReadAdapter, error) {
		constructions++
		return adapter, nil
	}
	registry, err := NewRegistry([]string{registration.ID.String()}, nil, registration)
	require.NoError(t, err)
	factory := registry.Factory(NewConnector)

	for _, config := range []string{`null`, `{}`, `{"dataset":7}`, `{"dataset":"x","key":"synthetic-token-marker"}`, `{"dataset":"x","endpoint":{"url":true}}`} {
		_, err := factory(t.Context(), registration.ID, []byte(config), []byte(`{"key":"`+token+`"}`))
		require.Error(t, err)
		require.NotContains(t, err.Error(), token)
	}
	require.Zero(t, constructions)

	guarded := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
	_, err = factory(guarded, registration.ID, []byte(`{"dataset":"fixture"}`), []byte(`{"key":"`+token+`"}`))
	require.ErrorIs(t, err, errRegisteredDelegation)
	require.Zero(t, constructions)

	conn, err := factory(t.Context(), registration.ID, []byte(`{"dataset":"fixture"}`), []byte(`{"key":"`+token+`"}`))
	require.NoError(t, err)
	require.Equal(t, 1, constructions)
	require.Error(t, conn.TestConnection(t.Context()))
	require.NotContains(t, conn.TestConnection(t.Context()).Error(), token)
	require.NotContains(t, conn.Close().Error(), token)

	bounds := types.ExecutionLimits{MaxResultRows: 2, MaxResponseBytes: 4096}
	for _, statement := range []string{`{"type":"postgres","operation":"list_records","fields":{}}`, `{"type":"registered","operation":"unknown","fields":{}}`, `{"type":"registered","operation":"list_records","fields":{"minimum_id":true}}`} {
		_, err := conn.Execute(t.Context(), json.RawMessage(statement), nil, bounds)
		require.Error(t, err)
	}
	require.Zero(t, adapter.reads)
	statement := json.RawMessage(`{"type":"registered","operation":"list_records","fields":{"minimum_id":41}}`)
	_, err = conn.Execute(guarded, statement, nil, bounds)
	require.ErrorIs(t, err, errRegisteredDelegation)
	require.Zero(t, adapter.reads)

	adapter.failRead = true
	_, err = conn.Execute(t.Context(), statement, nil, bounds)
	require.Error(t, err)
	require.NotContains(t, err.Error(), token)

	adapter.failRead = false
	output, err := conn.Execute(t.Context(), statement, nil, bounds)
	require.NoError(t, err)
	rows, ok := output.ObjectRows()
	require.True(t, ok)
	require.Equal(t, []map[string]any{{"id": 41}, {"id": 42}}, rows.Rows)
	require.True(t, adapter.readOnly)
	bounds.MaxResultRows = 1
	_, err = conn.Execute(t.Context(), statement, nil, bounds)
	require.Error(t, err)
	bounds.MaxResultRows, bounds.MaxResponseBytes = 2, 8
	_, err = conn.Execute(t.Context(), statement, nil, bounds)
	require.Error(t, err)
}

func TestRegisteredPublicConfigDigest(t *testing.T) {
	id := model.DataSourceType("demo/feed")
	original, err := PublicConfigDigest(id, []byte(`{"enabled":true, "dataset": "fixture"}`))
	require.NoError(t, err)
	reordered, err := PublicConfigDigest(id, []byte(`{"dataset":"fixture","enabled":true}`))
	require.NoError(t, err)
	require.Equal(t, original, reordered)
	for _, raw := range []string{`{"dataset":"` + strings.Repeat("x", maxRegisteredPayloadBytes) + `"}`, `{"dataset":{}}`, `{"dataset":"${secret}"}`} {
		_, err := PublicConfigDigest(id, []byte(raw))
		require.ErrorIs(t, err, ErrUnsafeConfigIdentity)
	}
}

type testReadAdapter struct {
	token              string
	reads              int
	failRead, readOnly bool
}

func (a *testReadAdapter) TestConnection(context.Context) error { return xerror.Wrapf("%s", a.token) }
func (a *testReadAdapter) Close() error                         { return xerror.Wrapf("%s", a.token) }
func (a *testReadAdapter) Read(_ context.Context, _ string, _ json.RawMessage, limits types.ExecutionLimits) ([]map[string]any, error) {
	a.reads++
	a.readOnly = limits.ReadOnly
	if a.failRead {
		return nil, xerror.Wrapf("%s", a.token)
	}
	return []map[string]any{{"id": 41}, {"id": 42}}, nil
}

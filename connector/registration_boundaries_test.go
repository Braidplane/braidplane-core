package connector

import (
	"context"
	"encoding/json"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestRegistrationRejectsConflictingReadDefinitions(t *testing.T) {
	for name, change := range map[string]func(*Registration){
		"duplicate operation": func(r *Registration) { r.Operations = append(r.Operations, r.Operations[0]) },
		"duplicate argument":  func(r *Registration) { op := &r.Operations[0]; op.Fields = append(op.Fields, op.Fields[0]) },
		"duplicate column":    func(r *Registration) { op := &r.Operations[0]; op.Columns = append(op.Columns, op.Columns[0]) },
		"unsupported column":  func(r *Registration) { r.Operations[0].Columns[0].Type = "object" },
		"boolean token":       func(r *Registration) { r.Token[0].Type = FieldBoolean },
	} {
		t.Run(name, func(t *testing.T) {
			r := testRegistration()
			change(&r)
			_, err := NewRegistry(nil, nil, r)
			require.Error(t, err)
		})
	}
}

func TestRegistrationAcceptsUpToThirtyTwoColumns(t *testing.T) {
	r := testRegistration()
	for i := range 32 {
		column := r.Operations[0].Columns[0]
		column.Key = "value_" + strconv.Itoa(i)
		r.Operations[0].Columns = append(r.Operations[0].Columns, column)
	}
	_, err := NewRegistry(nil, nil, r)
	require.ErrorContains(t, err, "at most 32 fields")
	r.Operations[0].Columns = r.Operations[0].Columns[:32]
	_, err = NewRegistry(nil, nil, r)
	require.NoError(t, err)
}

func TestBundledRegistryRejectsBrokenDefinitions(t *testing.T) {
	d, ok := connectorDefinitionFor(model.DataSourceTypePostgres)
	require.True(t, ok)
	require.PanicsWithValue(t, "duplicate connector registry definition for postgres", func() { mustConnectorRegistry(d, d) })
	d.constructor = nil
	require.PanicsWithValue(t, "connector registry definition incomplete for postgres", func() { mustConnectorRegistry(d) })
	d.operationType = ""
	require.PanicsWithValue(t, "connector registry operation type missing for postgres", func() { mustConnectorRegistry(d) })
	require.PanicsWithValue(t, "connector registry cannot define unknown data source type", func() { mustConnectorRegistry(connectorDefinition{dataSourceType: model.DataSourceTypeUnknown}) })
}

func TestRegisteredFactoryValidatesBeforeConstruction(t *testing.T) {
	r := testRegistration()
	calls := 0
	r.New = func(context.Context, json.RawMessage, json.RawMessage) (ReadAdapter, error) {
		calls++
		return nil, xerror.Wrapf("private adapter diagnostic")
	}
	registry, err := NewRegistry([]string{r.ID.String()}, nil, r)
	require.NoError(t, err)
	factory := registry.Factory(nil)
	cfg, token := []byte(`{"dataset":"fixture"}`), []byte(`{"key":"synthetic"}`)
	for _, tc := range []struct {
		id                  model.DataSourceType
		config, credentials []byte
	}{
		{"missing/feed", cfg, token},
		{r.ID, []byte("null"), token},
		{r.ID, cfg, []byte(`{"key":null}`)},
	} {
		conn, err := factory(t.Context(), tc.id, tc.config, tc.credentials)
		require.Error(t, err)
		require.Nil(t, conn)
	}
	require.Zero(t, calls)
	conn, err := factory(t.Context(), r.ID, cfg, token)
	require.ErrorIs(t, err, errRegisteredConnection)
	require.NotContains(t, err.Error(), "private adapter diagnostic")
	require.Nil(t, conn)
	require.Equal(t, 1, calls)
}

func TestRegisteredReadOnlyCapabilityAndBooleanFields(t *testing.T) {
	r := testRegistration()
	r.Operations[0].Fields = append(r.Operations[0].Fields, Field{Key: "active", Label: "Active", Type: FieldBoolean})
	registry, err := NewRegistry([]string{r.ID.String()}, nil, r)
	require.NoError(t, err)
	capability, ok := registry.Capability(r.ID)
	require.True(t, ok)
	require.True(t, capability.ForcedReadOnly)
	require.True(t, OperationSupportsRole(capability, nil, "list_records", "", false))
	require.False(t, OperationSupportsRole(capability, nil, "list_records", "", true))
	require.NoError(t, registry.ValidateStatement(r.ID, []byte(`{"type":"registered","operation":"list_records","fields":{"active":false}}`)))
	for _, raw := range []string{`{`, `{"type":"registered","operation":"list_records","fields":{"active":"false"}}`} {
		require.Error(t, registry.ValidateStatement(r.ID, []byte(raw)))
	}
	missing := model.DataSourceType("missing/feed")
	_, ok = registry.Capability(missing)
	require.False(t, ok)
	require.Error(t, registry.ValidateStatement(missing, nil))
	require.Error(t, registry.ValidateConfig(missing, nil))
	require.Error(t, registry.ValidateCredentials(missing, nil))
}

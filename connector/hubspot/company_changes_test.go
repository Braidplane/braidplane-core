package hubspot

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/hubspot/crm"
)

const companyRead = `{"type":"hubspot","object_type":"companies","operation":"company_changes","modified_from":"2026-05-01T00:00:00Z","modified_before":"2026-05-02T00:00:00Z","properties":["hs_object_id","name"],"limit":1}`

func TestCompanyChanges(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.InDelta(t, 1, body["limit"], 0)
		if body["after"] == "42" {
			_, _ = w.Write([]byte(`{"total":2,"results":[{"id":"23","archived":false,"properties":{"name":"Second","hs_lastmodifieddate":"2026-05-01T00:00:00Z"}}]}`))
			return
		}
		_, _ = w.Write([]byte(`{"total":2,"results":[{"id":"22","archived":false,"properties":{"hs_object_id":"99","name":"First","hs_lastmodifieddate":"2026-05-01T00:00:00Z"}}],"paging":{"next":{"after":"42"}}}`))
	}))
	defer server.Close()
	c, err := New(transportsecurity.WithPlaintext(t.Context()), crm.Config{BaseURL: server.URL, AllowPrivateHosts: true}, Credentials{AccessToken: "synthetic", GrantedScopes: []string{"crm.objects.companies.read"}})
	require.NoError(t, err)
	defer func() { require.NoError(t, c.Close()) }()
	res, err := c.Execute(t.Context(), json.RawMessage(companyRead), nil, types.ExecutionLimits{ReadOnly: true})
	require.NoError(t, err)
	require.NoError(t, res.Error())
	rows, ok := res.ObjectRows()
	require.True(t, ok)
	require.Equal(t, CompanyChanges, rows.Operation)
	require.Equal(t, []string{"hs_object_id", "name", "hs_lastmodifieddate"}, rows.ColumnNames)
	require.Len(t, rows.Rows, 2)
	require.Equal(t, "22", rows.Rows[0]["hs_object_id"])
	require.Equal(t, "23", rows.Rows[1]["hs_object_id"])
	require.Equal(t, "2026-05-01T00:00:00Z", rows.Rows[1]["hs_lastmodifieddate"])
	require.False(t, rows.HasMore)
	require.Nil(t, rows.NextCursor)
	for _, limits := range []types.ExecutionLimits{{MaxResultRows: 1}, {MaxResponseBytes: 230}} {
		res, err = c.Execute(t.Context(), json.RawMessage(companyRead), nil, limits)
		require.NoError(t, err)
		require.Error(t, res.Error())
	}
}

type unexpectedCompanyRead struct {
	*stubClient
	t *testing.T
}

func (s unexpectedCompanyRead) SearchCompanyWindow(context.Context, crm.CompanyWindow) ([]crm.Record, error) {
	s.t.Fatal("invalid request reached the provider")
	return nil, nil
}

func TestCompanyChangesRejectsInvalidInput(t *testing.T) {
	t.Parallel()
	c := newWithClientAndScopes(unexpectedCompanyRead{&stubClient{}, t}, []string{"crm.objects.contacts.read"})
	res, err := c.Execute(t.Context(), json.RawMessage(companyRead), nil)
	require.NoError(t, err)
	require.Error(t, res.Error())
	c = newWithClient(unexpectedCompanyRead{&stubClient{}, t})
	for key, value := range map[string]any{"object_type": "contacts", "after": "1", "query": "x", "limit": 201, "modified_from": "2026-05-01T00:00:00.0001Z", "modified_before": "2026-05-01T00:00:00Z"} {
		var statement map[string]any
		require.NoError(t, json.Unmarshal([]byte(companyRead), &statement))
		statement[key] = value
		raw, err := json.Marshal(statement)
		require.NoError(t, err)
		res, err := c.Execute(t.Context(), raw, nil)
		require.NoError(t, err)
		require.Error(t, res.Error(), key)
	}
}

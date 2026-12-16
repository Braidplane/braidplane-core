package stripe

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/types"
)

const paidInvoice = `{"object":"invoice","id":"in_old","created":100,"livemode":false,"currency":"usd","status":"paid","customer":"cus_1","amount_due":1250,"amount_paid":1250,"amount_remaining":0}`

func TestInvoiceChanges(t *testing.T) {
	t.Parallel()
	before := time.Now().UTC().Truncate(time.Second)
	from := before.Add(-time.Hour)
	statement := json.RawMessage(fmt.Sprintf(`{"type":"stripe","operation":"invoice_changes","object_type":"invoices","events":{"from":"%s","before":"%s"},"max_pages":2}`, from.Format(time.RFC3339), before.Format(time.RFC3339)))
	require.True(t, IsReadStatement(statement))
	require.Error(t, ValidateInvoiceBackfillStatement(statement, nil, from.Format(time.RFC3339), before.Format(time.RFC3339)))
	page := eventList(false, syntheticInvoiceEvent("evt_1", "deleted", "in_draft", from), syntheticInvoiceEvent("evt_2", "paid", "in_old", from.Add(time.Second)), syntheticInvoiceEvent("evt_3", "updated", "in_old", from))
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"success", 200, paidInvoice},
		{"null status", 200, strings.Replace(paidInvoice, `"status":"paid"`, `"status":null`, 1)},
		{"missing status", 200, strings.Replace(paidInvoice, `"status":"paid",`, "", 1)},
		{"missing", 404, ""},
		{"denied", 403, ""},
		{"throttle", 429, ""},
		{"conflicting deletion", 200, `{"id":"in_old","object":"invoice","deleted":true}`},
		{"missing field", 200, strings.Replace(paidInvoice, `"amount_paid":1250,`, "", 1)},
		{"mismatch", 200, strings.Replace(paidInvoice, "in_old", "in_other", 1)},
		{"wrong mode", 200, strings.Replace(paidInvoice, "false", "true", 1)},
		{"bytes", 200, paidInvoice},
	} {
		t.Run(tc.name, func(t *testing.T) {
			paths := []string{}
			c := &Connector{key: "rk_test_example", transport: provider(func(req *http.Request) (*http.Response, error) {
				require.Equal(t, "GET", req.Method)
				paths = append(paths, req.URL.Path)
				if req.URL.Path == "/v1/events" {
					return response(200, page), nil
				}
				return response(tc.status, tc.body), nil
			})}
			limits := types.ExecutionLimits{ReadOnly: true}
			if tc.name == "bytes" {
				limits.HTTPMaxResponseBytes = int64(len(page) + len(paidInvoice) - 1)
			}
			res, err := c.Execute(t.Context(), statement, nil, limits)
			require.NoError(t, err)
			require.Equal(t, []string{"/v1/events", "/v1/invoices/in_old"}, paths)
			rows, ok := res.ObjectRows()
			require.True(t, ok)
			require.Equal(t, InvoiceChanges, rows.Operation)
			if tc.name != "success" && tc.name != "null status" {
				require.Error(t, res.Error())
				require.Empty(t, rows.Rows)
				return
			}
			require.NoError(t, res.Error())
			require.Equal(t, 2, rows.RowCount)
			require.Equal(t, "in_draft", rows.Rows[0]["id"])
			require.Equal(t, true, rows.Rows[0]["deleted"])
			require.Nil(t, rows.Rows[0]["amount_paid"])
			require.Equal(t, "in_old", rows.Rows[1]["id"])
			require.Equal(t, from.Format(time.RFC3339), rows.Rows[0]["event_created"])
			require.Equal(t, from.Add(time.Second).Format(time.RFC3339), rows.Rows[1]["event_created"])
			require.Equal(t, int64(1250), rows.Rows[1]["amount_paid"])
			require.Equal(t, false, rows.Rows[1]["deleted"])
			if tc.name == "null status" {
				require.Nil(t, rows.Rows[1]["status"])
			}
			require.False(t, rows.HasMore)
		})
	}
}

func TestInvoiceChangesRequiresAnExplicitEventWindow(t *testing.T) {
	t.Parallel()
	for _, raw := range []string{
		`{"operation":"invoice_changes","object_type":"invoices","max_pages":2}`,
		`{"operation":"invoice_changes","object_type":"customers","events":{"from":"{{from}}","before":"{{before}}"},"max_pages":1}`,
		`{"operation":"list","object_type":"invoices","events":{"from":"{{from}}","before":"{{before}}"}}`,
		`{"operation":"invoice_changes","object_type":"invoices","events":{"from":"{{from}}","before":"{{before}}"},"max_pages":1,"limit":5}`,
	} {
		require.False(t, IsReadStatement(json.RawMessage(raw)))
	}
}

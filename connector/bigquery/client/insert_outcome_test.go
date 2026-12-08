package client

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestOrdinarySinkAppendDistinguishesLostReplyAndRefusal(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		status      int
		dialRefused bool
		want        error
	}{
		{"lost reply", 0, false, writegate.ErrAcknowledgementUncertain},
		{"permission refusal", http.StatusForbidden, false, xerror.Forbidden(xerror.DataSource)},
		{"invalid request", http.StatusBadRequest, false, xerror.InvalidInput(xerror.Query)},
		{"oversized request", http.StatusRequestEntityTooLarge, false, xerror.InvalidInput(xerror.Query)},
		{"refused dial", 0, true, xerror.Unavailable(xerror.DataSource)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			token := newTestServer(t, tokenHandler(t, "fixture-token"))
			provider := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
				if tc.status == 0 {
					panic(http.ErrAbortHandler)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(`{"error":{"message":"Synthetic provider refusal"}}`))
			})
			if tc.dialRefused {
				provider.Close()
			}
			client := newTestClient(t, provider.URL, token.URL+"/token")
			ctx := sinkbinding.WithSinkExecution(transportsecurity.WithPlaintext(t.Context()))
			_, err := client.InsertRows(ctx, InsertRowsRequest{
				ProjectID: "fixture", DatasetID: "orders", TableID: "sink", Rows: []map[string]any{{"id": "synthetic"}},
			})
			require.ErrorIs(t, err, tc.want)
			if xerror.Is(tc.want, writegate.ErrAcknowledgementUncertain) {
				require.Contains(t, xerror.PublicDetail(err), "Compare the destination with the input before retrying.")
			}
		})
	}
}

func TestInsertAcknowledgement(t *testing.T) {
	const prefix = `{"kind":"bigquery#tableDataInsertAllResponse"`
	const row0 = `{"index":0,"errors":[{"reason":"invalid"}]}`
	const row1 = `{"index":1,"errors":[{"reason":"stopped"}]}`
	for _, tc := range []struct {
		name, body string
		want       error
	}{
		{"confirmed", prefix + `}`, nil},
		{"confirmed with empty details", prefix + `,"insertErrors":[]}`, nil},
		{"missing row details", prefix + `,"insertErrors":null}`, writegate.ErrAcknowledgementUncertain},
		{"all rows rejected", prefix + `,"insertErrors":[` + row0 + `,` + row1 + `]}`, xerror.InvalidInput(xerror.Query)},
		{"partial commit", prefix + `,"insertErrors":[` + row0 + `]}`, writegate.ErrAcknowledgementUncertain},
		{"duplicate row index", prefix + `,"insertErrors":[` + row0 + `,` + row0 + `]}`, writegate.ErrAcknowledgementUncertain},
		{"missing row index", prefix + `,"insertErrors":[{"errors":[{"reason":"invalid"}]},` + row1 + `]}`, writegate.ErrAcknowledgementUncertain},
		{"wrong resource", `{"kind":"bigquery#table"}`, writegate.ErrAcknowledgementUncertain},
		{"truncated", prefix, writegate.ErrAcknowledgementUncertain},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.ErrorIs(t, checkInsertAcknowledgement([]byte(tc.body), 2), tc.want)
		})
	}
}

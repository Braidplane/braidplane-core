package client

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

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

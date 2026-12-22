package main

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRekeyOperatorProgress(t *testing.T) {
	legacy, err := crypto.NewAES256(bytes.Repeat([]byte{0x42}, 32))
	require.NoError(t, err)
	payload, err := legacy.Encrypt([]byte("synthetic-value"))
	require.NoError(t, err)
	for _, tc := range []struct{ name, code, failure string }{
		{"resume", "", ""},
		{"census interrupted", "57014", "credential rekey census failed"},
		{"concurrent replacement", "", "repeat a full sweep"},
		{"lost checkpoint output", "", "write credential rekey progress"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolateOperatorConfig(t)
			list := operatorStep{name: "ListCredentialCiphertexts", params: 3, row: operatorRow(), code: tc.code, check: func(args [][]byte) { assert.Equal(t, operatorRow("1", "23", "1"), args) }}
			conflict := tc.name == "concurrent replacement"
			if conflict {
				list.row = append(operatorRow("1", "24", "example", "files", "", "static-secret"), payload)
			}
			steps := []operatorStep{{name: "begin"}, list}
			if conflict {
				steps = append(steps,
					operatorStep{name: "ReplaceCredentialCiphertext", params: 7, row: operatorRow("0")},
					operatorStep{name: "commit"}, operatorStep{name: "begin"},
					operatorStep{name: "ListCredentialCiphertexts", params: 3, row: operatorRow(), check: func(args [][]byte) {
						assert.Equal(t, operatorRow("1", "24", "1"), args)
					}})
			}
			end := "commit"
			if tc.code != "" {
				end = "rollback"
			}
			expectOperatorSQL(t, append(steps, operatorStep{name: end})...)
			var out bytes.Buffer
			var dst io.Writer = &out
			if tc.name == "lost checkpoint output" {
				dst = &operatorHeaderOnly{out: &out}
			}
			err := runAdminCLI([]string{"credential-rekey", "--after-family", "1", "--after-id", "23", "--batch-size", "1"}, dst, io.Discard)
			if tc.failure != "" {
				require.ErrorContains(t, err, tc.failure)
			} else {
				require.NoError(t, err)
			}
			lines := strings.Split(strings.TrimSpace(out.String()), "\n")
			var header map[string]string
			require.NoError(t, json.Unmarshal([]byte(lines[0]), &header))
			require.Len(t, header, 2)
			require.Equal(t, "initial", header["current_key_id"])
			require.NotEmpty(t, header["run_id"])
			require.NotContains(t, out.String(), strings.Repeat("42", 32))
			require.NotContains(t, out.String(), "synthetic-value")
			switch {
			case conflict:
				require.Len(t, lines, 3)
				require.JSONEq(t, `{"after":{"family":1,"id":24},"scanned":1,"rekeyed":0,"current":0,"conflicts":1,"done":false}`, lines[1])
				require.JSONEq(t, `{"after":{"family":1,"id":24},"scanned":0,"rekeyed":0,"current":0,"conflicts":0,"done":true}`, lines[2])
			case tc.failure != "":
				require.Len(t, lines, 1)
			default:
				require.Len(t, lines, 2)
				require.JSONEq(t, `{"after":{"family":1,"id":23},"scanned":0,"rekeyed":0,"current":0,"conflicts":0,"done":true}`, lines[1])
			}
		})
	}
}

type operatorHeaderOnly struct{ out *bytes.Buffer }

func (w *operatorHeaderOnly) Write(data []byte) (int, error) {
	if w.out.Len() > 0 {
		return 0, io.ErrClosedPipe
	}
	return w.out.Write(data)
}

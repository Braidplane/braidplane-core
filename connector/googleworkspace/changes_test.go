package googleworkspace

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/api/sheets/v4"
)

func TestVersionedReadRefetchesOnlyChangedFiles(t *testing.T) {
	for _, tc := range []struct{ name, mime, statement string }{
		{"sheet", "application/vnd.google-apps.spreadsheet", `{"type":"google_workspace","resource":"spreadsheet","spreadsheet_id":"book","operation":"read","worksheet_id":0,"range":"A1:C5"}`},
		{"file", "text/csv", `{"type":"google_workspace","resource":"file","operation":"read","file_id":"book","format":"csv"}`},
		{"document", "application/vnd.google-apps.document", `{"type":"google_workspace","resource":"document","operation":"read","file_id":"book"}`},
		{"presentation", "application/vnd.google-apps.presentation", `{"type":"google_workspace","resource":"presentation","operation":"read","file_id":"book"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			version, reads, checks := 1, 0, 0
			revoked, racing := false, false
			c := testFileConnector(t, func(r *http.Request) (*http.Response, error) {
				if strings.Contains(r.URL.Path, "/drive/v3/files/") && r.URL.Query().Get("alt") != "media" {
					require.True(t, strings.HasSuffix(r.URL.Path, "/book"))
					if strings.Contains(r.URL.Query().Get("fields"), "version") {
						checks++
					}
					if revoked {
						res := response(`{"error":{"code":403}}`)
						res.StatusCode = 403
						return res, nil
					}
					return response(fmt.Sprintf(`{"id":"book","name":"orders.csv","mimeType":%q,"version":"%d","capabilities":{"canDownload":true}}`, tc.mime, version)), nil
				}
				if tc.name == "sheet" && !strings.Contains(r.URL.Path, "/values:") {
					return response(metadata), nil
				}
				reads++
				if racing {
					version++
				}
				switch tc.name {
				case "sheet":
					var request sheets.BatchGetValuesByDataFilterRequest
					require.NoError(t, json.NewDecoder(r.Body).Decode(&request))
					require.Len(t, request.DataFilters, 1)
					return worksheetReadResponse(t, request.DataFilters[0], `{"values":[["a","b","c"],[1,2,3]]}`), nil
				case "document":
					return response(`{"documentId":"book","tabs":[{"documentTab":{"body":{"content":[]}}}]}`), nil
				case "presentation":
					return response(`{"presentationId":"book","slides":[{"objectId":"slide"}]}`), nil
				default:
					return response("a,b\n1,2\n"), nil
				}
			})
			run := func(cursor string, success bool) string {
				t.Helper()
				out, err := c.Execute(WithFileVersion(t.Context(), cursor), json.RawMessage(tc.statement), nil)
				require.NoError(t, err)
				if !success {
					require.Error(t, out.Error())
					require.Empty(t, out.SourceCursor)
					return ""
				}
				require.NoError(t, out.Error())
				require.NotEmpty(t, out.SourceCursor)
				if tc.name == "file" {
					file, ok := out.File()
					require.True(t, ok)
					require.Equal(t, cursor == out.SourceCursor, len(file.Rows) == 0)
				} else {
					rows, ok := out.ObjectRows()
					require.True(t, ok)
					require.Equal(t, cursor == out.SourceCursor, len(rows.Rows) == 0)
				}
				return out.SourceCursor
			}
			first := run("", true)
			require.Equal(t, first, run(first, true))
			require.Equal(t, 1, reads)
			require.Equal(t, 3, checks)
			revoked = true
			run(first, false)
			revoked = false
			require.Equal(t, 1, reads)
			run("invalid", false)
			require.Equal(t, 4, checks)
			version = 2
			racing = true
			run(first, false)
			racing = false
			next := run(first, true)
			require.NotEqual(t, first, next)
			require.Equal(t, 3, reads)
			version = 1
			run(next, false)
			require.Equal(t, 3, reads)
		})
	}
}

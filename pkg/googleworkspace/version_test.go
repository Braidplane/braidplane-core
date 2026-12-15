package googleworkspace

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	workspace "github.com/Braidplane/braidplane-core/pkg/connector/googleworkspace"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestSelectedReadVersion(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ resource, mime string }{
		{"spreadsheet", "application/vnd.google-apps.spreadsheet"},
		{"document", "application/vnd.google-apps.document"},
		{"presentation", "application/vnd.google-apps.presentation"},
		{"file", "text/csv"},
	} {
		t.Run(tc.resource, func(t *testing.T) {
			var calls atomic.Int32
			c, _ := testClient(t, func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodGet, r.Method)
				assert.Equal(t, "/drive/files/selected", r.URL.Path)
				assert.Equal(t, "true", r.URL.Query().Get("supportsAllDrives"))
				assert.Equal(t, "id,mimeType,version,trashed,capabilities(canDownload)", r.URL.Query().Get("fields"))
				assert.NotEqual(t, "media", r.URL.Query().Get("alt"))
				calls.Add(1)
				_, _ = fmt.Fprintf(w, `{"id":"selected","mimeType":%q,"version":"9007199254740993","capabilities":{"canDownload":true}}`, tc.mime)
			})
			s := workspace.Statement{Type: "google_workspace", Operation: "read", Resource: tc.resource, FileID: "selected"}
			if tc.resource == "file" {
				s.Format = "csv"
			}
			if tc.resource == "spreadsheet" {
				sheet := 0
				s.FileID = ""
				s.SpreadsheetID = "selected"
				s.WorksheetID = &sheet
				s.Range = "A1:B2"
			}
			version, err := c.SelectedReadVersion(t.Context(), s, Limits{})
			require.NoError(t, err)
			require.Equal(t, int64(9007199254740993), version)
			require.Equal(t, int32(1), calls.Load())
		})
	}
}

func TestSelectedReadVersionNeverAcceptsUnverifiedMetadata(t *testing.T) {
	t.Parallel()
	s := workspace.Statement{Type: "google_workspace", Operation: "read", Resource: "file", Format: "csv", FileID: "selected"}
	const valid = `{"id":"selected","mimeType":"text/csv","version":"4","capabilities":{"canDownload":true}}`
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"forbidden", 403, valid},
		{"not found", 404, valid},
		{"partial", 206, valid},
		{"changed id", 200, `{"id":"other","mimeType":"text/csv","version":"4","capabilities":{"canDownload":true}}`},
		{"missing version", 200, `{"id":"selected","mimeType":"text/csv","capabilities":{"canDownload":true}}`},
		{"trashed", 200, `{"id":"selected","mimeType":"text/csv","version":"4","trashed":true,"capabilities":{"canDownload":true}}`},
		{"download denied", 200, `{"id":"selected","mimeType":"text/csv","version":"4","capabilities":{"canDownload":false}}`},
		{"shortcut", 200, `{"id":"selected","mimeType":"application/vnd.google-apps.shortcut","version":"4","capabilities":{"canDownload":true}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var attempts atomic.Int32
			c, _ := testClient(t, func(w http.ResponseWriter, _ *http.Request) {
				attempts.Add(1)
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			})
			version, err := c.SelectedReadVersion(t.Context(), s, Limits{})
			require.Error(t, err)
			require.Zero(t, version)
			require.Equal(t, int32(1), attempts.Load())
		})
	}
	var calls atomic.Int32
	c, _ := testClient(t, func(w http.ResponseWriter, _ *http.Request) { calls.Add(1); _, _ = io.WriteString(w, valid) })
	denied := xerror.Forbidden(xerror.DataSource)
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error {
		if calls.Load() != 0 {
			return denied
		}
		return nil
	})
	_, err := c.SelectedReadVersion(ctx, s, Limits{})
	require.ErrorIs(t, err, denied)
	require.Equal(t, int32(1), calls.Load())
	c.credentials.GrantedScopes = []string{"https://www.googleapis.com/auth/drive"}
	_, err = c.SelectedReadVersion(t.Context(), s, Limits{})
	require.Error(t, err)
	require.Equal(t, int32(1), calls.Load())
}

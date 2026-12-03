package googleworkspace

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/filestream"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestGuardedDriveStreamChecksSessionAndEveryChunk(t *testing.T) {
	t.Parallel()
	const session = "https://www.googleapis.com/upload/drive/v3/files/target?uploadType=resumable&upload_id=fixture"
	const first = filestream.ChunkBytes
	content := bytes.Repeat([]byte("d"), first+17)
	for _, tc := range []struct {
		name, location, partialRange string
		partialStatus, chunks        int
		revoked                      bool
	}{
		{"confirmed", session, fmt.Sprintf("bytes=0-%d", first-1), 308, 2, false},
		{"foreign-host", "https://foreign.example.test/upload/drive/v3/files/target?upload_id=fixture", "", 0, 0, false},
		{"foreign-file", "https://www.googleapis.com/upload/drive/v3/files/other?upload_id=fixture", "", 0, 0, false},
		{"mutating-query", session + "&addParents=unapproved", "", 0, 0, false},
		{"partial-chunk", session, "bytes=0-9", 308, 1, false},
		{"lost-chunk-reply", session, "", http.StatusServiceUnavailable, 1, false},
		{"revoked-after-init", session, "", 0, 0, true},
		{"revoked-after-chunk", session, fmt.Sprintf("bytes=0-%d", first-1), 308, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls, chunks int
			var revoked bool
			client := newDriveTestClient(t, Credentials{AccessToken: "fixture", GrantedScopes: []string{"https://www.googleapis.com/auth/drive.file"}}, func(w http.ResponseWriter, r *http.Request) {
				calls++
				assert.Equal(t, "www.googleapis.com", r.Host)
				assert.Equal(t, "Bearer fixture", r.Header.Get("Authorization"))
				assert.Equal(t, "/upload/drive/v3/files/target", r.URL.Path)
				if r.Method == http.MethodPatch {
					assert.Equal(t, "resumable", r.URL.Query().Get("uploadType"))
					assert.Equal(t, fmt.Sprint(len(content)), r.Header.Get("X-Upload-Content-Length"))
					w.Header().Set("Location", tc.location)
					revoked = tc.name == "revoked-after-init"
					return
				}
				chunks++
				assert.Equal(t, http.MethodPut, r.Method)
				assert.Equal(t, "fixture", r.URL.Query().Get("upload_id"))
				payload, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				if chunks == 1 {
					assert.Equal(t, fmt.Sprintf("bytes 0-%d/%d", first-1, len(content)), r.Header.Get("Content-Range"))
					assert.Equal(t, content[:first], payload)
					revoked = tc.name == "revoked-after-chunk"
					w.Header().Set("Range", tc.partialRange)
					w.WriteHeader(tc.partialStatus)
					return
				}
				assert.Equal(t, fmt.Sprintf("bytes %d-%d/%d", first, len(content)-1, len(content)), r.Header.Get("Content-Range"))
				assert.Equal(t, content[first:], payload)
				_, _ = fmt.Fprintf(w, `{"id":"target","mimeType":"application/octet-stream","size":"%d"}`, len(content))
			})
			refusal := xerror.Forbidden(xerror.DataSource).Detail("synthetic authority revoked")
			ctx := providercall.WithCheck(t.Context(), func(context.Context) error {
				if revoked {
					return refusal
				}
				return nil
			})
			result, err := client.UploadFrom(ctx, "target", "", "", "application/octet-stream", bytes.NewReader(content), int64(len(content)), Limits{RetryAttempts: 3})
			if tc.name == "confirmed" {
				require.NoError(t, err)
				require.Equal(t, "target", result.FileID)
			} else {
				require.ErrorIs(t, err, writegate.ErrAcknowledgementUncertain)
				require.Nil(t, result)
				require.NotContains(t, err.Error(), "upload_id")
			}
			if tc.revoked {
				require.ErrorIs(t, err, refusal)
			}
			require.Equal(t, tc.chunks, chunks)
			require.Equal(t, tc.chunks+1, calls)
		})
	}
}

func TestGuardedDriveStreamVerifiesInputBeforeFinalChunk(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"extra", "short", "wrong-digest", "empty"} {
		t.Run(name, func(t *testing.T) {
			var puts int
			client := newDriveTestClient(t, Credentials{AccessToken: "fixture", GrantedScopes: []string{"https://www.googleapis.com/auth/drive.file"}}, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPut {
					puts++
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if name == "empty" {
					assert.Equal(t, "multipart", r.URL.Query().Get("uploadType"))
					_, _ = io.WriteString(w, `{"id":"target","mimeType":"application/octet-stream","size":"0"}`)
					return
				}
				w.Header().Set("Location", "https://www.googleapis.com/upload/drive/v3/files/target?upload_id=fixture")
			})
			ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
			body, size := "ab", int64(2)
			switch name {
			case "extra":
				body = "abc"
			case "short":
				body = "a"
			case "empty":
				body, size = "", 0
			}
			var input io.Reader = strings.NewReader(body)
			if name == "wrong-digest" {
				verified, err := filestream.NewVerifiedReader(ctx, input, size, strings.Repeat("0", 64))
				require.NoError(t, err)
				input = verified
			}
			result, err := client.UploadFrom(ctx, "target", "", "", "application/octet-stream", input, size, Limits{})
			require.Zero(t, puts)
			if name == "empty" {
				require.NoError(t, err)
				require.Equal(t, "target", result.FileID)
			} else {
				require.ErrorIs(t, err, writegate.ErrAcknowledgementUncertain)
				require.Nil(t, result)
			}
		})
	}
}

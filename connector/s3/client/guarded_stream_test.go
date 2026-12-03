package client

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGuardedMultipartDispatch(t *testing.T) {
	content := bytes.Repeat([]byte("d"), streamPartBytes+3)
	for _, tc := range []struct {
		name              string
		want              [4]int32
		uncertain, denied bool
	}{
		{name: "confirmed", want: [4]int32{1, 2, 1, 0}},
		{name: "denied-before-start", denied: true},
		{name: "start-rejected", want: [4]int32{1}},
		{name: "initiation-unconfirmed", want: [4]int32{1}, uncertain: true},
		{name: "foreign-session", want: [4]int32{1}, uncertain: true},
		{name: "part-unconfirmed", want: [4]int32{1, 1, 0, 1}},
		{name: "part-redirect", want: [4]int32{1, 1, 0, 1}},
		{name: "revoked-between-parts", want: [4]int32{1, 1}, denied: true},
		{name: "revoked-before-completion", want: [4]int32{1, 2}, denied: true},
		{name: "foreign-completion", want: [4]int32{1, 2, 1}, uncertain: true},
		{name: "embedded-completion-error", want: [4]int32{1, 2, 1}, uncertain: true},
		{name: "completion-response-lost", want: [4]int32{1, 2, 1}, uncertain: true},
		{name: "revoked-after-completion", want: [4]int32{1, 2, 1}, uncertain: true, denied: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var revoked atomic.Bool
			var starts, parts, finishes, abort atomic.Int32
			revoked.Store(tc.name == "denied-before-start")
			deny := xerror.Forbidden(xerror.DataSource)
			ctx := providercall.WithCheck(transportsecurity.WithPlaintext(t.Context()), func(_ context.Context) error {
				if revoked.Load() {
					return deny
				}
				return nil
			})
			client := streamTestClient(t, func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "/fixture/output", r.URL.Path)
				query := r.URL.Query()
				if !query.Has("uploads") {
					assert.Equal(t, "bound/+=?", query.Get("uploadId"))
				}
				w.Header().Set("Content-Type", "application/xml")
				switch {
				case r.Method == http.MethodPost && query.Has("uploads"):
					starts.Add(1)
					key := "output"
					switch tc.name {
					case "start-rejected":
						w.WriteHeader(http.StatusForbidden)
						_, _ = io.WriteString(w, `<Error><Code>AccessDenied</Code></Error>`)
						return
					case "initiation-unconfirmed":
						w.Header().Set("Content-Length", "2000")
						_, _ = io.WriteString(w, `<InitiateMultipartUploadResult>`)
						return
					case "foreign-session":
						key = "other"
					}
					_, _ = fmt.Fprintf(w, `<InitiateMultipartUploadResult><Bucket>fixture</Bucket><Key>%s</Key><UploadId>bound/+=?</UploadId></InitiateMultipartUploadResult>`, key)
				case r.Method == http.MethodPut:
					part := parts.Add(1)
					assert.Equal(t, fmt.Sprint(part), query.Get("partNumber"))
					_, _ = io.Copy(io.Discard, r.Body)
					switch tc.name {
					case "part-unconfirmed":
						w.WriteHeader(http.StatusServiceUnavailable)
						_, _ = io.WriteString(w, `<Error><Code>ServiceUnavailable</Code></Error>`)
						return
					case "part-redirect":
						http.Redirect(w, r, "/foreign", http.StatusTemporaryRedirect)
						return
					case "revoked-between-parts":
						revoked.Store(true)
					case "revoked-before-completion":
						if part == 2 {
							revoked.Store(true)
						}
					}
					w.Header().Set("ETag", fmt.Sprintf(`"part-%d"`, part))
				case r.Method == http.MethodPost:
					finishes.Add(1)
					body, err := io.ReadAll(r.Body)
					if !assert.NoError(t, err) {
						return
					}
					assert.Contains(t, string(body), "<PartNumber>1</PartNumber>")
					assert.Contains(t, string(body), "<PartNumber>2</PartNumber>")
					key := "output"
					switch tc.name {
					case "foreign-completion":
						key = "other"
					case "embedded-completion-error":
						_, _ = io.WriteString(w, `<Error><Code>InternalError</Code></Error>`)
						return
					case "completion-response-lost":
						w.Header().Set("Content-Length", "2000")
						_, _ = io.WriteString(w, "<CompleteMultipartUploadResult>")
						return
					case "revoked-after-completion":
						revoked.Store(true)
					}
					_, _ = fmt.Fprintf(w, `<CompleteMultipartUploadResult><Bucket>fixture</Bucket><Key>%s</Key><ETag>"object"</ETag></CompleteMultipartUploadResult>`, key)
				case r.Method == http.MethodDelete:
					abort.Add(1)
					w.WriteHeader(http.StatusNoContent)
				default:
					t.Errorf("unexpected S3 request %s %s", r.Method, r.URL.Path)
					http.NotFound(w, r)
				}
			})
			size := int64(len(content))
			res, err := client.PutObjectStream(ctx, StreamWriteRequest{Bucket: "fixture", Key: "output", Overwrite: true, Body: bytes.NewReader(content), SizeBytes: size, MaxBytes: size, SHA256: streamDigest(content)})
			if tc.name == "confirmed" {
				require.NoError(t, err)
				require.Equal(t, size, res.WrittenBytes)
			} else {
				require.Error(t, err)
			}
			require.Equal(t, tc.uncertain, res != nil && res.OutcomeUnknown)
			if tc.denied {
				require.ErrorIs(t, err, deny)
			}
			require.Equal(t, tc.want, [4]int32{starts.Load(), parts.Load(), finishes.Load(), abort.Load()})
		})
	}
}

func TestGuardedS3DownloadAndReconciliationRequireCompleteAuthorizedObject(t *testing.T) {
	for _, scenario := range []string{"confirmed", "partial", "partial-without-range", "short", "revoked"} {
		t.Run(scenario, func(t *testing.T) {
			var revoked atomic.Bool
			ctx := providercall.WithCheck(transportsecurity.WithPlaintext(t.Context()), func(_ context.Context) error {
				if revoked.Load() {
					return xerror.Forbidden(xerror.DataSource)
				}
				return nil
			})
			client := streamTestClient(t, func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "/fixture/input", r.URL.Path)
				w.Header().Set("Content-Length", "5")
				w.Header().Set("Content-Type", "application/octet-stream")
				switch scenario {
				case "partial":
					w.Header().Set("Content-Range", "bytes 0-4/10")
					w.WriteHeader(http.StatusPartialContent)
				case "partial-without-range":
					w.WriteHeader(http.StatusPartialContent)
				case "short":
					w.Header().Set("Content-Length", "20")
				case "revoked":
					revoked.Store(true)
				}
				_, _ = io.WriteString(w, "hello")
			})
			res, err := client.ReadObjectTo(ctx, GetObjectRequest{Bucket: "fixture", Key: "input", MaxBytes: 32}, io.Discard)
			if scenario == "confirmed" {
				require.NoError(t, err)
				require.EqualValues(t, 5, res.SizeBytes)
			} else {
				require.Error(t, err)
				require.Nil(t, res)
			}
			revoked.Store(false)
			matched, err := client.MatchesObject(ctx, MatchObjectRequest{Bucket: "fixture", Key: "input", SizeBytes: 5, SHA256: streamDigest([]byte("hello"))})
			require.Equal(t, scenario == "confirmed", matched)
			if scenario == "revoked" {
				require.ErrorIs(t, err, xerror.Forbidden(xerror.DataSource))
			}
			revoked.Store(false)
			buffered, err := client.GetObject(ctx, GetObjectRequest{Bucket: "fixture", Key: "input", MaxBytes: 32})
			if scenario == "confirmed" {
				require.NoError(t, err)
				require.Equal(t, []byte("hello"), buffered.Content)
			} else {
				require.Error(t, err)
				require.Nil(t, buffered)
			}
		})
	}
}

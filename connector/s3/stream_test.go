package s3

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/filestream"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/testutil/filestreamfixture"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestS3ConnectorStreamsRetainedFileThroughSDKAndWriteGuard(t *testing.T) {
	t.Parallel()
	content := bytes.Repeat([]byte("file"), 10000)
	var published, loseCompletion atomic.Bool
	var completionStatus atomic.Int32
	var uploads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet:
			assert.Contains(t, []string{"/fixture/scoped/input.bin", "/fixture/scoped/output.bin"}, r.URL.Path)
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write(content)
		case r.Method == http.MethodPost && r.URL.Query().Has("uploads"):
			uploads.Add(1)
			_, _ = io.WriteString(w, `<InitiateMultipartUploadResult><UploadId>fixture-upload</UploadId></InitiateMultipartUploadResult>`)
		case r.Method == http.MethodPut:
			body, err := io.ReadAll(r.Body)
			assert.NoError(t, err)
			assert.Equal(t, content, body)
			w.Header().Set("ETag", `"part"`)
		case r.Method == http.MethodPost:
			assert.Equal(t, "*", r.Header.Get("If-None-Match"))
			switch completionStatus.Load() {
			case http.StatusForbidden:
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusForbidden)
				_, _ = io.WriteString(w, `<Error><Code>AccessDenied</Code></Error>`)
				return
			case http.StatusBadRequest:
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `<Error><Code>RequestTimeout</Code></Error>`)
				return
			}
			published.Store(true)
			if loseCompletion.Load() {
				conn, _, err := w.(http.Hijacker).Hijack()
				if assert.NoError(t, err) {
					assert.NoError(t, conn.Close())
				}
				return
			}
			_, _ = io.WriteString(w, `<CompleteMultipartUploadResult><ETag>"complete"</ETag></CompleteMultipartUploadResult>`)
		case r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected request: %s", r.Method)
			w.WriteHeader(400)
		}
	}))
	t.Cleanup(server.Close)
	ctx := filestream.WithStore(transportsecurity.WithPlaintext(t.Context()), filestreamfixture.New())
	connector, err := New(ctx, Config{Endpoint: server.URL, Region: "us-east-1", Bucket: "fixture", Prefix: "scoped", ForcePathStyle: true, AllowPrivateHosts: true}, Credentials{AccessKeyID: "fixture", SecretAccessKey: "fixture"})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, connector.Close()) })
	limits := types.ExecutionLimits{MaxResponseBytes: 1024, MaxFileBytes: int64(len(content))}
	source, err := connector.Execute(ctx, []byte(`{"operation":"read","key":"input.bin","format":"file"}`), nil, limits)
	require.NoError(t, err)
	require.NoError(t, source.Error())
	file, ok := source.File()
	require.True(t, ok)
	require.NotNil(t, file.Reference)
	require.Empty(t, file.Content)
	operation := []byte(`{"operation":"write","key":"output.bin","format":"file","content":"{{input}}","overwrite":false}`)
	params := map[string]types.TypedParam{sinkbinding.Input: {Value: *file.Reference}}
	prepared, err := connector.Execute(writegate.WithBeforeWrite(ctx, func(_ context.Context) error { return writegate.ErrSkipped }), operation, params, limits)
	require.NoError(t, err)
	require.ErrorIs(t, prepared.Error(), writegate.ErrSkipped)
	require.Zero(t, uploads.Load())
	output, err := connector.Execute(ctx, operation, params, limits)
	require.NoError(t, err)
	require.NoError(t, output.Error())
	require.True(t, published.Load())
	require.EqualValues(t, 1, uploads.Load())
	written, ok := output.File()
	require.True(t, ok)
	require.Equal(t, len(content), *written.WrittenBytes)
	require.Empty(t, written.Content)
	reconciled, err := connector.Execute(writegate.WithBeforeWrite(ctx, func(context.Context) error { return writegate.ErrReconcileOnly }), operation, params, limits)
	require.NoError(t, err)
	require.NoError(t, reconciled.Error())
	confirmed, ok := reconciled.File()
	require.True(t, ok)
	require.Equal(t, len(content), *confirmed.WrittenBytes)
	require.EqualValues(t, 1, uploads.Load(), "readback must not initiate another multipart write")

	loseCompletion.Store(true)
	uncertain, err := connector.Execute(ctx, operation, params, limits)
	require.NoError(t, err)
	require.ErrorIs(t, uncertain.Error(), writegate.ErrAcknowledgementUncertain)
	require.Contains(t, xerror.PublicDetail(uncertain.Error()), "Compare the destination with the source before retrying")
	require.EqualValues(t, 2, uploads.Load())

	completionStatus.Store(http.StatusBadRequest)
	timedOut, err := connector.Execute(ctx, operation, params, limits)
	require.NoError(t, err)
	require.ErrorIs(t, timedOut.Error(), writegate.ErrAcknowledgementUncertain)

	completionStatus.Store(http.StatusForbidden)
	rejected, err := connector.Execute(ctx, operation, params, limits)
	require.NoError(t, err)
	require.ErrorIs(t, rejected.Error(), xerror.Forbidden(xerror.DataSource))
	require.NotErrorIs(t, rejected.Error(), writegate.ErrAcknowledgementUncertain)
}

package client

import (
	"bytes"
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"

	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/schemaquota"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/hostguard"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestNewRejectsMissingCredentials(t *testing.T) {
	t.Parallel()

	_, err := New(transportsecurity.WithPlaintext(context.Background()), Config{Region: "us-east-1"}, Credentials{})

	require.ErrorIs(t, err, xerror.InvalidCredentials())
}

func TestParseEndpointValidatesSchemeAndHost(t *testing.T) {
	t.Parallel()

	_, err := parseEndpoint("ftp://s3.example.com")
	require.ErrorIs(t, err, xerror.ValidationFailed())

	_, err = parseEndpoint("https:///missing-host")
	require.ErrorIs(t, err, xerror.ValidationFailed())

	parsed, err := parseEndpoint("https://s3.example.com")
	require.NoError(t, err)
	require.Equal(t, "s3.example.com", parsed.Hostname())
}

func TestPinnedHTTPClientRejectsBlockedRedirectDestination(t *testing.T) {
	t.Parallel()

	client, err := newPinnedHTTPClient(defaultTimeout, hostguard.NewDestinationPolicy(false))
	require.NoError(t, err)
	t.Cleanup(client.CloseIdleConnections)
	transport, ok := client.Transport.(*http.Transport)
	require.True(t, ok)
	require.Nil(t, transport.Proxy)

	_, err = transport.DialContext(transportsecurity.WithPlaintext(context.Background()), "tcp", "127.0.0.1:80")
	require.ErrorContains(t, err, "non-public ip address")

	req, err := http.NewRequestWithContext(
		transportsecurity.WithPlaintext(context.Background()),
		http.MethodGet,
		"http://169.254.169.254/latest/meta-data",
		nil,
	)
	require.NoError(t, err)

	err = client.CheckRedirect(req, nil)

	require.ErrorContains(t, err, "non-public ip address")

	err = client.CheckRedirect(req, make([]*http.Request, 5))
	require.True(t, xerror.Is(err, xerror.ExecutionRedirectLimitExceeded()))
}

func TestReadLimitedRejectsOversizedBodies(t *testing.T) {
	t.Parallel()

	_, err := readLimited(strings.NewReader("abcdef"), 5)

	require.ErrorIs(t, err, xerror.ExecutionResponseSizeExceeded())
}

func TestScopedRequestRejectsRedirectBeforeResolvingDestination(t *testing.T) {
	t.Parallel()
	client, err := newPinnedHTTPClient(defaultTimeout, hostguard.NewDestinationPolicy(true))
	require.NoError(t, err)
	t.Cleanup(client.CloseIdleConnections)
	req, err := http.NewRequestWithContext(WithRedirectsDisabled(transportsecurity.WithPlaintext(t.Context())), http.MethodGet, "https://unpermitted.example/private", nil)
	require.NoError(t, err)
	require.ErrorIs(t, client.CheckRedirect(req, nil), xerror.ExecutionRedirectLimitExceeded())
}

func TestReadLimitedCopiesBodiesWithinLimit(t *testing.T) {
	t.Parallel()

	content, err := readLimited(strings.NewReader("abcde"), 5)

	require.NoError(t, err)
	require.Equal(t, []byte("abcde"), content)
}

func TestGuardedListObjectsDiscardsResultsWhenAuthorityIsRevoked(t *testing.T) {
	t.Parallel()

	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "2", r.URL.Query().Get("list-type"))
		calls.Add(1)
		w.Header().Set("Content-Type", "application/xml")
		if r.URL.Query().Get("continuation-token") == "" {
			_, _ = io.WriteString(w, `<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>next</NextContinuationToken><Contents><Key>first</Key></Contents></ListBucketResult>`)
			return
		}
		assert.Equal(t, "next", r.URL.Query().Get("continuation-token"))
		_, _ = io.WriteString(w, `<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>second</Key></Contents></ListBucketResult>`)
	}))
	t.Cleanup(server.Close)
	ctx := transportsecurity.WithPlaintext(t.Context())
	client, err := New(ctx, Config{Region: "us-east-1", Endpoint: server.URL, ForcePathStyle: true, AllowPrivateHosts: true},
		Credentials{AccessKeyID: "synthetic-access", SecretAccessKey: "synthetic-secret"})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	request := ListObjectsRequest{Bucket: "owned-fixture"}
	allowed := providercall.WithCheck(ctx, func(context.Context) error { return nil })
	got, err := client.ListObjects(allowed, request)
	require.NoError(t, err)
	require.Len(t, got, 2)

	revoked := xerror.Forbidden(xerror.DataSource).Detail("synthetic run grant revoked")
	guarded := providercall.WithCheck(ctx, func(context.Context) error {
		if calls.Load() > 2 {
			return revoked
		}
		return nil
	})
	got, err = client.ListObjects(guarded, request)
	require.ErrorIs(t, err, revoked)
	require.Nil(t, got)
	require.EqualValues(t, 3, calls.Load())

	guarded = providercall.WithCheck(ctx, func(context.Context) error {
		if calls.Load() == 5 {
			return revoked
		}
		return nil
	})
	got, err = client.ListObjects(guarded, request)
	require.ErrorIs(t, err, revoked)
	require.Nil(t, got)
	require.EqualValues(t, 5, calls.Load())
}

func TestGuardedReadUsesRegionalEndpointInsteadOfAmbientOverride(t *testing.T) {
	const regionalHost = "s3.eu-west-2.amazonaws.com"
	t.Setenv("AWS_ENDPOINT_URL", "https://ambient.invalid")
	t.Setenv("AWS_ENDPOINT_URL_S3", "https://ambient.invalid")
	t.Setenv("AWS_USE_FIPS_ENDPOINT", "false")
	t.Setenv("AWS_USE_DUALSTACK_ENDPOINT", "false")
	var calls atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		assert.Equal(t, regionalHost, r.Host)
		assert.Equal(t, "/owned-fixture/saved/rows.json", r.URL.Path)
		assert.Contains(t, r.Header.Get("Authorization"), "Credential=synthetic-access/")
		_, _ = io.WriteString(w, `[{"id":"fixture"}]`)
	}))
	t.Cleanup(server.Close)
	original := http.DefaultTransport
	transport := server.Client().Transport.(*http.Transport).Clone()
	dialer := tls.Dialer{Config: transport.TLSClientConfig}
	transport.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr != regionalHost+":443" {
			return nil, xerror.Unexpected().Detail("unexpected S3 fixture destination")
		}
		return dialer.DialContext(ctx, network, server.Listener.Addr().String())
	}
	http.DefaultTransport = transport
	t.Cleanup(func() { http.DefaultTransport = original })
	client, err := New(t.Context(), Config{Region: "eu-west-2", ForcePathStyle: true},
		Credentials{AccessKeyID: "synthetic-access", SecretAccessKey: "synthetic-secret"})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
	got, err := client.GetObject(ctx, GetObjectRequest{Bucket: "owned-fixture", Key: "saved/rows.json", MaxBytes: 1024})
	require.NoError(t, err)
	require.JSONEq(t, `[{"id":"fixture"}]`, string(got.Content))
	require.EqualValues(t, 1, calls.Load())
}

func TestGuardedMultipartRequiresBucketName(t *testing.T) {
	for _, target := range []string{"fixture-s3alias", "fixture.mrap", "fixture--ol-s3", "arn:aws:s3:us-east-1:123456789012:accesspoint/fixture"} {
		t.Run(target, func(t *testing.T) {
			ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
			got, err := (&Client{}).PutObjectStream(ctx, StreamWriteRequest{
				Bucket: target, Body: strings.NewReader(""), MaxBytes: 1, SHA256: strings.Repeat("0", 64),
			})
			require.ErrorIs(t, err, xerror.ValidationFailed())
			require.Nil(t, got)
		})
	}
}

func TestClientExecutesPathStyleProviderOperations(t *testing.T) {
	t.Parallel()

	var putBody []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodHead && r.URL.Path == "/braidplane-fixtures":
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && r.URL.Path == "/braidplane-fixtures" &&
			r.URL.Query().Get("list-type") == "2":
			assert.Equal(t, "imports/", r.URL.Query().Get("prefix"))
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>braidplane-fixtures</Name>
  <Prefix>imports/</Prefix>
  <KeyCount>1</KeyCount>
  <MaxKeys>1000</MaxKeys>
  <IsTruncated>false</IsTruncated>
  <Contents>
    <Key>imports/customers.csv</Key>
    <LastModified>2026-01-01T00:00:00.000Z</LastModified>
    <ETag>"etag-1"</ETag>
    <Size>14</Size>
    <StorageClass>STANDARD</StorageClass>
  </Contents>
</ListBucketResult>`))
		case r.Method == http.MethodGet && r.URL.Path == "/braidplane-fixtures/imports/customers.csv":
			w.Header().Set("Content-Type", "text/csv")
			w.Header().Set("X-Amz-Meta-Source", "fixture")
			_, _ = w.Write([]byte("id,name\n1,Ada\n"))
		case r.Method == http.MethodHead && r.URL.Path == "/braidplane-fixtures/exports/existing.json":
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodHead && r.URL.Path == "/braidplane-fixtures/exports/new.json":
			w.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodPut && r.URL.Path == "/braidplane-fixtures/exports/existing.json":
			assert.Equal(t, "*", r.Header.Get("If-None-Match"))
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = io.WriteString(w, "<Error><Code>PreconditionFailed</Code></Error>")
		case r.Method == http.MethodPut && r.URL.Path == "/braidplane-fixtures/exports/new.json":
			assert.Equal(t, "*", r.Header.Get("If-None-Match"))
			assert.Equal(t, "application/json", r.Header.Get("Content-Type"))
			assert.Equal(t, "run-001", r.Header.Get("X-Amz-Meta-Run"))
			body, err := io.ReadAll(r.Body)
			assert.NoError(t, err)
			putBody = body
			w.WriteHeader(http.StatusOK)
		default:
			t.Errorf("unexpected S3 fixture request: %s %s", r.Method, r.URL.String())
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	t.Cleanup(server.Close)

	client, err := New(transportsecurity.WithPlaintext(context.Background()), Config{
		Endpoint:          server.URL,
		Region:            "us-east-1",
		ForcePathStyle:    true,
		TimeoutSeconds:    5,
		AllowPrivateHosts: true,
	}, Credentials{AccessKeyID: "access-key", SecretAccessKey: "secret-key"})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })

	require.NoError(t, client.TestConnection(transportsecurity.WithPlaintext(context.Background()), TestConnectionRequest{
		Bucket: "braidplane-fixtures",
	}))

	objects, err := client.ListObjects(transportsecurity.WithPlaintext(context.Background()), ListObjectsRequest{
		Bucket: "braidplane-fixtures",
		Prefix: "imports/",
	})
	require.NoError(t, err)
	require.Len(t, objects, 1)
	require.Equal(t, Object{
		Key:       "imports/customers.csv",
		SizeBytes: 14,
		ETag:      "etag-1",
	}, Object{
		Key:       objects[0].Key,
		SizeBytes: objects[0].SizeBytes,
		ETag:      objects[0].ETag,
	})
	require.NotNil(t, objects[0].LastModified)
	_, err = client.ListObjects(schemaquota.WithQuota(transportsecurity.WithPlaintext(context.Background()), 1, 1), ListObjectsRequest{Bucket: "braidplane-fixtures", Prefix: "imports/"})
	require.ErrorContains(t, err, "byte limit")

	content, err := client.GetObject(transportsecurity.WithPlaintext(context.Background()), GetObjectRequest{
		Bucket:   "braidplane-fixtures",
		Key:      "imports/customers.csv",
		MaxBytes: 1024,
	})
	require.NoError(t, err)
	require.Equal(t, []byte("id,name\n1,Ada\n"), content.Content)
	require.Equal(t, "text/csv", content.ContentType)
	require.Equal(t, map[string]string{"source": "fixture"}, content.Metadata)

	exists, err := client.HeadObject(transportsecurity.WithPlaintext(context.Background()), HeadObjectRequest{
		Bucket: "braidplane-fixtures",
		Key:    "exports/existing.json",
	})
	require.NoError(t, err)
	require.True(t, exists)

	_, err = client.PutObject(t.Context(), PutObjectRequest{Bucket: "braidplane-fixtures", Key: "unsupported"})
	require.ErrorIs(t, err, xerror.Unsupported(xerror.DataSource))
	client.conditionalPut = true // The synthetic provider enforces the AWS precondition.
	writeResult, err := client.PutObject(transportsecurity.WithPlaintext(context.Background()), PutObjectRequest{
		Bucket:      "braidplane-fixtures",
		Key:         "exports/new.json",
		Content:     []byte(`{"ok":true}`),
		ContentType: "application/json",
		Metadata:    map[string]string{"run": "run-001"},
		Overwrite:   false,
	})
	require.NoError(t, err)
	require.Equal(t, len(`{"ok":true}`), writeResult.WrittenBytes)
	require.True(t, bytes.Equal([]byte(`{"ok":true}`), putBody))

	_, err = client.PutObject(transportsecurity.WithPlaintext(context.Background()), PutObjectRequest{
		Bucket:      "braidplane-fixtures",
		Key:         "exports/existing.json",
		Content:     []byte(`{"ok":false}`),
		ContentType: "application/json",
		Overwrite:   false,
	})
	require.ErrorIs(t, err, xerror.AlreadyExists(xerror.DataSource))
}

func TestMapProviderErrorMapsCredentialAndNotFoundFailures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		code    string
		wantErr error
	}{
		{name: "invalid access key", code: "InvalidAccessKeyId", wantErr: xerror.InvalidCredentials()},
		{name: "signature rejected", code: "SignatureDoesNotMatch", wantErr: xerror.InvalidCredentials()},
		{name: "missing bucket", code: "NoSuchBucket", wantErr: xerror.NotFound(xerror.DataSource)},
		{name: "missing object", code: "NoSuchKey", wantErr: xerror.NotFound(xerror.DataSource)},
		{name: "access denied", code: "AccessDenied", wantErr: xerror.Forbidden(xerror.DataSource)},
		{name: "minio forbidden", code: "Forbidden", wantErr: xerror.Forbidden(xerror.DataSource)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			err := mapProviderError(&smithy.GenericAPIError{Code: tc.code, Message: "provider failure"})

			require.ErrorIs(t, err, tc.wantErr)
		})
	}
}

func TestMapProviderErrorMapsContextDeadlineToTimeout(t *testing.T) {
	t.Parallel()

	err := mapProviderError(context.DeadlineExceeded)

	require.ErrorIs(t, err, xerror.Timeout(xerror.DataSource))
}

func TestIsProviderNotFoundRecognizesProvider404Codes(t *testing.T) {
	t.Parallel()

	require.True(t, isProviderNotFound(&smithy.GenericAPIError{Code: "NoSuchKey"}))
	require.True(t, isProviderNotFound(&smithy.GenericAPIError{Code: "404"}))
	require.False(t, isProviderNotFound(&smithy.GenericAPIError{Code: "AccessDenied"}))
}

func TestProviderDiagnosticsExposeOnlyAllowlistedCodesAndFixedExplanations(t *testing.T) {
	const private = "secret-token customer@example.test https://private.example/tenant"
	for _, code := range []string{"AccessDenied", "NoSuchBucket", "NoSuchKey", "SignatureDoesNotMatch", "SlowDown", "InternalError", "RequestTimeout", "InvalidArgument", private} {
		t.Run(code, func(t *testing.T) {
			cause := &smithy.GenericAPIError{Code: code, Message: private}
			err := mapProviderError(cause)
			require.ErrorIs(t, err, cause)
			public := xerror.PublicDetail(err)
			require.NotEmpty(t, public)
			require.NotContains(t, public, private)
			if code != private {
				require.Contains(t, public, code)
			} else {
				require.Contains(t, public, "No supported provider error code")
			}
			if code == "SlowDown" || code == "InternalError" || code == "InvalidArgument" || code == private {
				require.ErrorIs(t, err, xerror.Unexpected())
			}
		})
	}
}

func TestProviderDiagnosticRetainsHTTPStatusWithoutResponseContent(t *testing.T) {
	cause := &smithy.GenericAPIError{Code: "private-code", Message: "private-message"}
	err := mapProviderError(&smithyhttp.ResponseError{Response: &smithyhttp.Response{Response: &http.Response{StatusCode: 503}}, Err: cause})
	require.ErrorIs(t, err, cause)
	require.Contains(t, xerror.PublicDetail(err), "HTTP status 503")
	require.NotContains(t, xerror.PublicDetail(err), "private-code")
	require.NotContains(t, xerror.PublicDetail(err), "private-message")
}

func TestConnectionWithPrefixDoesNotRequireBucketWideListing(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "/fixtures", r.URL.Path)
		assert.Equal(t, "settlement-review/tester/", r.URL.Query().Get("prefix"))
		assert.Equal(t, "1", r.URL.Query().Get("max-keys"))
		w.Header().Set("Content-Type", "application/xml")
		_, _ = io.WriteString(w, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>fixtures</Name><IsTruncated>false</IsTruncated></ListBucketResult>`)
	}))
	t.Cleanup(server.Close)
	ctx := transportsecurity.WithPlaintext(t.Context())
	client, err := New(ctx, Config{Endpoint: server.URL, Region: "us-east-1", ForcePathStyle: true, AllowPrivateHosts: true}, Credentials{AccessKeyID: "local-fixture", SecretAccessKey: "local-fixture"})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	require.NoError(t, client.TestConnection(ctx, TestConnectionRequest{Bucket: "fixtures", Prefix: "settlement-review/tester/"}))
}

func TestConcurrentConditionalPutPreservesWinner(t *testing.T) {
	var stored atomic.Pointer[string]
	client := streamTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPut, r.Method)
		assert.Equal(t, "*", r.Header.Get("If-None-Match"))
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		value := string(body)
		if !stored.CompareAndSwap(nil, &value) {
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = io.WriteString(w, "<Error><Code>PreconditionFailed</Code></Error>")
		}
	})
	client.conditionalPut = true
	start := make(chan struct{})
	type result struct {
		value string
		err   error
	}
	results := make(chan result, 2)
	for _, value := range []string{"first", "second"} {
		go func() {
			<-start
			_, err := client.PutObject(t.Context(), PutObjectRequest{Bucket: "fixture", Key: "shared", Content: []byte(value)})
			results <- result{value, err}
		}()
	}
	close(start)
	wins := 0
	for range 2 {
		result := <-results
		if result.err == nil {
			wins++
			require.Equal(t, result.value, *stored.Load())
		} else {
			require.ErrorIs(t, result.err, xerror.AlreadyExists(xerror.DataSource))
		}
	}
	require.Equal(t, 1, wins)
}

func TestConditionalPutFailuresDoNotRetry(t *testing.T) {
	for _, tc := range []struct {
		code   string
		status int
		want   error
	}{
		{"AccessDenied", 403, xerror.Forbidden(xerror.DataSource)},
		{"ConditionalRequestConflict", 409, xerror.AlreadyExists(xerror.DataSource)},
		{"NotImplemented", 501, xerror.Unsupported(xerror.DataSource)},
		{"lost_ack", 0, xerror.Unexpected()},
	} {
		t.Run(tc.code, func(t *testing.T) {
			var calls atomic.Int32
			client := streamTestClient(t, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				assert.Equal(t, "*", r.Header.Get("If-None-Match"))
				_, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				if tc.status == 0 {
					panic(http.ErrAbortHandler)
				}
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, "<Error><Code>"+tc.code+"</Code></Error>")
			})
			client.conditionalPut = true
			_, err := client.PutObject(t.Context(), PutObjectRequest{Bucket: "fixture", Key: "target", Content: []byte("synthetic")})
			require.ErrorIs(t, err, tc.want)
			require.EqualValues(t, 1, calls.Load())
		})
	}
}

func TestBufferedPipelinePutDoesNotRepeat(t *testing.T) {
	for _, tc := range []struct {
		name      string
		code      string
		status    int
		truncated bool
		want      error
	}{
		{"lost reply", "", 0, false, writegate.ErrAcknowledgementUncertain},
		{"internal error", "InternalError", http.StatusInternalServerError, false, writegate.ErrAcknowledgementUncertain},
		{"truncated internal error", "InternalError", http.StatusInternalServerError, true, writegate.ErrAcknowledgementUncertain},
		{"provider refusal", "AccessDenied", http.StatusForbidden, false, xerror.Forbidden(xerror.DataSource)},
		{"truncated refusal", "AccessDenied", http.StatusForbidden, true, xerror.Unexpected()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			client := streamTestClient(t, func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodPut, r.Method)
				_, err := io.Copy(io.Discard, r.Body)
				assert.NoError(t, err)
				if calls.Add(1) > 1 {
					w.WriteHeader(http.StatusOK)
					return
				}
				if tc.status == 0 {
					panic(http.ErrAbortHandler)
				}
				if tc.truncated {
					w.Header().Set("Content-Length", "128")
					w.WriteHeader(tc.status)
					_, _ = io.WriteString(w, "<Error><Code>"+tc.code)
					return
				}
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, "<Error><Code>"+tc.code+"</Code></Error>")
			})
			ctx := sinkbinding.WithSinkExecution(transportsecurity.WithPlaintext(t.Context()))
			_, err := client.PutObject(ctx, PutObjectRequest{Bucket: "fixture", Key: "versioned", Content: []byte("synthetic"), Overwrite: true})
			require.EqualValues(t, 1, calls.Load())
			require.ErrorIs(t, err, tc.want)
			if xerror.Is(tc.want, writegate.ErrAcknowledgementUncertain) {
				require.Contains(t, xerror.PublicDetail(err), "Compare the destination with the source before retrying")
			}
		})
	}
}

func TestListObjectsRejectsIncompleteInventory(t *testing.T) {
	t.Parallel()
	const item = `<Contents><Key>orders/part.csv</Key></Contents>`
	const more = `<IsTruncated>true</IsTruncated><NextContinuationToken>next</NextContinuationToken>`
	const end = `<IsTruncated>false</IsTruncated>`
	for _, tc := range []struct{ name, second string }{
		{"missing status", `<Contents><Key>orders/other.csv</Key></Contents>`},
		{"mismatched count", end + `<KeyCount>2</KeyCount><Contents><Key>orders/other.csv</Key></Contents>`},
		{"grouped keys", end + `<CommonPrefixes><Prefix>orders/more/</Prefix></CommonPrefixes>`},
		{"missing token", `<IsTruncated>true</IsTruncated>`},
		{"repeated token", more},
		{"unexpected token", end + `<NextContinuationToken>another</NextContinuationToken>`},
		{"missing key", end + `<Contents><Size>1</Size></Contents>`},
		{"outside prefix", end + `<Contents><Key>unrelated.csv</Key></Contents>`},
		{"duplicate key", end + item},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/xml")
				page := end
				switch calls.Add(1) {
				case 1:
					page = more + item
				case 2:
					page = tc.second
				}
				_, _ = io.WriteString(w, "<ListBucketResult>"+page+"</ListBucketResult>")
			}))
			t.Cleanup(server.Close)
			ctx := transportsecurity.WithPlaintext(t.Context())
			client, err := New(ctx, Config{Region: "us-east-1", Endpoint: server.URL, ForcePathStyle: true, AllowPrivateHosts: true}, Credentials{AccessKeyID: "synthetic-access", SecretAccessKey: "synthetic-secret"})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, client.Close()) })
			for _, read := range []context.Context{ctx, providercall.WithCheck(ctx, func(context.Context) error { return nil })} {
				calls.Store(0)
				got, err := client.ListObjects(read, ListObjectsRequest{Bucket: "owned-fixture", Prefix: "orders/"})
				require.Error(t, err)
				assert.Nil(t, got)
				assert.Equal(t, int32(2), calls.Load())
			}
		})
	}
}

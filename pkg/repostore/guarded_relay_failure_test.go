package repostore

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/hostguard"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

type relayFailureTransport func(*http.Request) (*http.Response, error)

func (f relayFailureTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestGuardedRelayRejectsIncompletePushBeforeDispatch(t *testing.T) {
	base := strings.Repeat("a", 40)
	commit := strings.Repeat("b", 40)
	const ref = "refs/heads/main"
	packet := func(p string) string { return fmt.Sprintf("%04x%s", len(p)+4, p) }
	valid := packet(base+" "+commit+" "+ref+"\x00report-status") + "0000PACK"
	for _, tc := range []struct{ name, body string }{
		{"short header", "abc"},
		{"invalid length", "0004"},
		{"short payload", "0010abc"},
		{"missing shallow update", packet("shallow " + base)},
		{"oversized", valid},
		{"interrupted", valid},
		{"missing spool", valid},
		{"already dispatched", valid},
		{"bad destination", valid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv("TMPDIR", dir)
			push := &gitPushBinding{base: base, commit: commit, ref: ref}
			destination := "https://example.test/repo"
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(tc.body))
			switch tc.name {
			case "oversized":
				req.ContentLength = gitReadFetchMaxBytes + 1
			case "interrupted":
				req.Body = io.NopCloser(io.MultiReader(req.Body, iotest.ErrReader(io.ErrUnexpectedEOF)))
			case "missing spool":
				t.Setenv("TMPDIR", filepath.Join(dir, "missing"))
			case "already dispatched":
				push.dispatched.Store(true)
			case "bad destination":
				destination = "https://%zz"
			}
			transport := relayFailureTransport(func(*http.Request) (*http.Response, error) {
				t.Fatal("unexpected push")
				return nil, io.ErrUnexpectedEOF
			})
			relay := &gitReadRelay{}
			w := httptest.NewRecorder()
			relay.forwardPush(w, req, transport, push, destination, "application/x-git-receive-pack-result", "", "")
			require.Equal(t, http.StatusBadGateway, w.Code)
			require.ErrorIs(t, relay.err(), ErrRepositorySetup)
			require.Equal(t, tc.name == "already dispatched", push.dispatched.Load())
			entries, err := os.ReadDir(dir)
			require.NoError(t, err)
			require.Empty(t, entries)
		})
	}
}

func TestGuardedRelayWithholdsInvalidUploadPack(t *testing.T) {
	const media = "application/x-git-upload-pack-result"
	for _, name := range []string{"oversized request", "unsupported encoding", "bad destination", "transport failure", "oversized response", "missing spool"} {
		t.Run(name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader("request"))
			destination := "https://example.test/repo"
			wantCalls := 0
			switch name {
			case "oversized request":
				req.ContentLength = 1<<20 + 1
			case "unsupported encoding":
				req.Header.Set("Content-Encoding", "br")
			case "bad destination":
				destination = "https://%zz"
			default:
				wantCalls = 1
			}
			if name == "missing spool" {
				t.Setenv("TMPDIR", filepath.Join(t.TempDir(), "missing"))
			}
			calls := 0
			transport := relayFailureTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				require.NoError(t, r.Body.Close())
				if name == "transport failure" {
					return nil, io.ErrUnexpectedEOF
				}
				resp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {media}}, Body: io.NopCloser(strings.NewReader("private pack"))}
				if name == "oversized response" {
					resp.ContentLength = gitReadFetchMaxBytes + 1
				}
				return resp, nil
			})
			relay := &gitReadRelay{}
			w := httptest.NewRecorder()
			relay.forward(w, req, transport, destination, media, "", "")
			require.Equal(t, wantCalls, calls)
			require.Equal(t, http.StatusBadGateway, w.Code)
			require.Empty(t, w.Body.String())
			if name == "transport failure" || name == "oversized response" {
				require.ErrorIs(t, relay.err(), xerror.Unavailable(xerror.DataSource))
			} else {
				require.ErrorIs(t, relay.err(), ErrRepositorySetup)
			}
		})
	}
}

func TestGuardedRelayStopsAfterFirstFailure(t *testing.T) {
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
	var calls atomic.Int32
	transport := relayFailureTransport(func(*http.Request) (*http.Response, error) {
		calls.Add(1)
		return nil, io.ErrUnexpectedEOF
	})
	relay, stop, err := startGitReadRelay(ctx, "https://example.test/repo", nil, transport)
	require.NoError(t, err)
	defer stop()
	client := &http.Client{Timeout: 5 * time.Second}
	for range 2 {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, relay.endpoint+"/info/refs?service=git-upload-pack", nil)
		require.NoError(t, err)
		resp, err := client.Do(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		require.Equal(t, http.StatusBadGateway, resp.StatusCode)
	}
	require.EqualValues(t, 1, calls.Load())
}

func TestGuardedRelaySSHStopsBeforeWriting(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var failure error
	fail := func(err error) { failure = err }
	local, peer := net.Pipe()
	defer func() { _ = local.Close() }()
	defer func() { _ = peer.Close() }()
	require.NoError(t, local.SetWriteDeadline(time.Now()))
	writer := sshDispatchWriter{ctx: ctx, destination: local, remaining: 2, fail: fail}
	n, err := writer.Write([]byte("abc"))
	require.Zero(t, n)
	require.ErrorIs(t, err, xerror.ExecutionResponseSizeExceeded())
	require.ErrorIs(t, failure, err)
	failure = nil
	cancel()
	n, err = writer.Write([]byte("a"))
	require.Zero(t, n)
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, failure)
	copySSH(t.Context(), local, iotest.ErrReader(io.ErrUnexpectedEOF), fail)
	require.ErrorIs(t, failure, xerror.Unavailable(xerror.DataSource))
}

func TestGuardedRelaySSHChecksAuthorityBeforeDial(t *testing.T) {
	for _, denyAt := range []int{1, 2} {
		t.Run(fmt.Sprintf("check %d", denyAt), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			checks := 0
			ctx = providercall.WithCheck(ctx, func(context.Context) error {
				checks++
				if checks == denyAt {
					return context.Canceled
				}
				return nil
			})
			listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", "127.0.0.1:0")
			require.NoError(t, err)
			defer func() { _ = listener.Close() }()
			client, err := (&net.Dialer{}).DialContext(ctx, "tcp", listener.Addr().String())
			require.NoError(t, err)
			defer func() { _ = client.Close() }()
			_, err = io.WriteString(client, "fixture")
			require.NoError(t, err)
			var connected atomic.Bool
			relay := &gitReadRelay{}
			relaySSH(ctx, listener, "fixture", listener.Addr().String(), hostguard.NewDestinationPolicy(true), &connected, relay.recordFailure)
			require.False(t, connected.Load())
			require.Equal(t, denyAt, checks)
			require.ErrorIs(t, relay.err(), context.Canceled)
		})
	}
}

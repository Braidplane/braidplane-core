package repostore

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/cgi" //nolint:gosec // Synthetic Git HTTP backend on the pinned Go toolchain.
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestGuardedGitHTTPSRelayPreservesEncodingAndMediaType(t *testing.T) {
	const uploadPackResponse = "application/x-git-upload-pack-result"
	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	_, err := writer.Write([]byte("synthetic git request"))
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Content-Encoding") != "gzip" {
			t.Error("upload-pack request lost its content encoding")
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || !bytes.Equal(body, compressed.Bytes()) {
			t.Error("upload-pack request changed its compressed body")
		}
		w.Header().Set("Content-Type", "Application/X-Git-Upload-Pack-Result")
		_, _ = io.WriteString(w, "synthetic git response")
	}))
	t.Cleanup(provider.Close)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/fixture.git/git-upload-pack", bytes.NewReader(compressed.Bytes()))
	request.Header.Set("Content-Encoding", "gzip")
	record := httptest.NewRecorder()
	(&gitReadRelay{}).forward(record, request, provider.Client().Transport, provider.URL, uploadPackResponse, "", "")
	require.Equal(t, http.StatusOK, record.Code)
	require.Equal(t, uploadPackResponse, record.Header().Get("Content-Type"))
	require.Equal(t, "synthetic git response", record.Body.String())
}

func TestGuardedGitHTTPSClone(t *testing.T) {
	root := t.TempDir()
	repo := filepath.Join(root, "fixture.git")
	require.NoError(t, os.Mkdir(repo, 0o700))
	require.NoError(t, runGit(t.Context(), repo, "init", "--initial-branch=main"))
	require.NoError(t, runGit(t.Context(), repo, "config", "user.name", "Fixture"))
	require.NoError(t, runGit(t.Context(), repo, "config", "user.email", "fixture@example.test"))
	require.NoError(t, os.WriteFile(filepath.Join(repo, "data.csv"), []byte("name\nfixture\n"), 0o600))
	require.NoError(t, runGit(t.Context(), repo, "add", "data.csv"))
	require.NoError(t, runGit(t.Context(), repo, "commit", "--no-gpg-sign", "-m", "seed fixture"))
	require.NoError(t, runGit(t.Context(), repo, "tag", "tag-only"))
	gitPath, err := exec.LookPath("git")
	require.NoError(t, err)

	cases := []struct {
		name        string
		branch      string
		initialDeny bool
		afterRefs   bool
		redirect    bool
		incomplete  bool
		savedRead   bool
		branches    bool
		tip         bool
		probe       bool
		wantErr     string
	}{
		{name: "schema checkout", branch: "main"},
		{name: "saved file checkout", branch: "main", savedRead: true},
		{name: "branch tip", tip: true},
		{name: "branch tip loses authority", tip: true, afterRefs: true},
		{name: "branch listing", branches: true},
		{name: "branch listing loses authority", branches: true, afterRefs: true},
		{name: "connection test", probe: true},
		{name: "connection test loses authority", probe: true, afterRefs: true},
		{name: "denied before discovery", branch: "main", initialDeny: true},
		{name: "revoked after discovery", branch: "main", afterRefs: true, savedRead: true},
		{name: "provider redirect rejected", branch: "main", redirect: true, wantErr: "status 307"},
		{name: "partial upload pack discarded", branch: "main", incomplete: true, wantErr: "incomplete"},
		{name: "branch required", wantErr: "require a saved branch"},
		{name: "tag cannot replace the saved branch", branch: "tag-only", wantErr: "couldn't find remote ref refs/heads/tag-only"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			backend := &cgi.Handler{
				Path: gitPath, Args: []string{"http-backend"},
				Env: []string{"GIT_PROJECT_ROOT=" + root, "GIT_HTTP_EXPORT_ALL=1", "REMOTE_USER=fixture"},
			}
			var allowed atomic.Bool
			allowed.Store(!tc.initialDeny)
			var checks, discovery, uploads, unexpected atomic.Int32
			provider := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				user, token, ok := r.BasicAuth()
				if !ok || user != "fixture" || token != "fixture-token" {
					t.Error("provider request did not use the saved synthetic credential")
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				switch {
				case r.Method == http.MethodGet && r.URL.RequestURI() == "/fixture.git/info/refs?service=git-upload-pack":
					discovery.Add(1)
					if tc.afterRefs {
						allowed.Store(false)
					}
					if tc.redirect {
						http.Redirect(w, r, "/other.git/info/refs", http.StatusTemporaryRedirect)
						return
					}
				case r.Method == http.MethodPost && r.URL.RequestURI() == "/fixture.git/git-upload-pack":
					uploads.Add(1)
					if tc.tip {
						// Protocol v2 sends ls-refs through the same endpoint as fetch.
						body, err := io.ReadAll(r.Body)
						if err != nil || !bytes.Contains(body, []byte("command=ls-refs")) || bytes.Contains(body, []byte("command=fetch")) {
							t.Error("branch discovery must only request refs")
							w.WriteHeader(http.StatusBadRequest)
							return
						}
						r.Body = io.NopCloser(bytes.NewReader(body))
					}
					if tc.incomplete {
						complete := httptest.NewRecorder()
						backend.ServeHTTP(complete, r)
						w.Header().Set("Content-Type", complete.Header().Get("Content-Type"))
						w.Header().Set("Content-Length", strconv.Itoa(complete.Body.Len()+64))
						_, _ = w.Write(complete.Body.Bytes())
						return
					}
				default:
					unexpected.Add(1)
					w.WriteHeader(http.StatusNotFound)
					return
				}
				backend.ServeHTTP(w, r)
			}))
			t.Cleanup(provider.Close)

			denial := xerror.ExecutionUnavailable().Detail("fixture grant was revoked")
			ctx := providercall.WithCheck(t.Context(), func(context.Context) error {
				checks.Add(1)
				if !allowed.Load() {
					return denial
				}
				return nil
			})
			ctx = context.WithValue(ctx, guardedHTTPSReadKey{}, provider.Client().Transport)
			repoURL := provider.URL + "/fixture.git"
			env := HTTPSAuthEnv(nil, "fixture", "fixture-token")
			if tc.probe {
				err := CheckGuardedRemote(ctx, repoURL, env)
				require.EqualValues(t, 1, discovery.Load())
				require.Zero(t, unexpected.Load())
				if tc.afterRefs {
					require.ErrorIs(t, err, denial)
					require.Zero(t, uploads.Load())
					return
				}
				require.NoError(t, err)
				return
			}
			if tc.tip {
				tip, err := RemoteBranchTip(ctx, repoURL, "main", env)
				require.EqualValues(t, 1, discovery.Load())
				require.Zero(t, unexpected.Load())
				if tc.afterRefs {
					require.ErrorIs(t, err, denial)
					require.Empty(t, tip)
					return
				}
				require.NoError(t, err)
				expected, _, err := runGitCommandOutput(t.Context(), repo, nil, "rev-parse", "HEAD")
				require.NoError(t, err)
				require.Equal(t, expected, tip)
				return
			}
			if tc.branches {
				branches, err := ListRemoteBranches(ctx, repoURL, env)
				require.EqualValues(t, 1, discovery.Load())
				require.Zero(t, unexpected.Load())
				if tc.afterRefs {
					require.ErrorIs(t, err, denial)
					require.Empty(t, branches)
					require.Zero(t, uploads.Load())
					return
				}
				require.NoError(t, err)
				require.Equal(t, []RemoteBranch{{Name: "main", IsDefault: true}}, branches)
				return
			}
			var store RepoStore
			var cleanup func()
			var err error
			if tc.savedRead {
				store, cleanup, err = CloneReadFileRemote(ctx, repoURL, tc.branch, "data.csv", 4096, env)
			} else {
				store, _, cleanup, err = CloneRemote(ctx, repoURL, tc.branch, env)
			}
			require.Zero(t, unexpected.Load())

			switch {
			case tc.initialDeny || tc.afterRefs:
				var dispatch providercall.DispatchDeniedError
				require.ErrorAs(t, err, &dispatch)
				require.ErrorIs(t, err, denial)
				require.Zero(t, uploads.Load())
				if tc.afterRefs {
					require.EqualValues(t, 1, discovery.Load())
					require.EqualValues(t, 2, checks.Load())
				} else {
					require.Zero(t, discovery.Load())
					require.EqualValues(t, 1, checks.Load())
				}
			case tc.wantErr != "":
				require.ErrorContains(t, err, tc.wantErr)
				require.Equal(t, discovery.Load()+uploads.Load(), checks.Load())
				if tc.branch == "" {
					require.Zero(t, checks.Load())
				}
			default:
				require.NoError(t, err)
				t.Cleanup(cleanup)
				require.EqualValues(t, 1, discovery.Load())
				require.Positive(t, uploads.Load())
				require.Equal(t, discovery.Load()+uploads.Load(), checks.Load())
				data, err := store.ReadFile(ctx, "data.csv", 4096)
				require.NoError(t, err)
				require.Equal(t, "name\nfixture\n", string(data))
				return
			}
			require.Nil(t, store)
			require.Nil(t, cleanup)
		})
	}
}

func TestGuardedGitHTTPSRelayRejectsWriteAndOtherPaths(t *testing.T) {
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error {
		t.Error("unexpected provider authority check for a rejected route")
		return xerror.ExecutionUnavailable()
	})
	relay, stop, err := startGitReadRelay(ctx, "https://git.example.test/fixture.git", nil, http.DefaultTransport)
	require.NoError(t, err)
	t.Cleanup(stop)
	for _, path := range []string{"/git-receive-pack", "/info/refs?service=git-receive-pack", "/other.git/git-upload-pack"} {
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, relay.endpoint+path, nil)
		require.NoError(t, err)
		response, err := http.DefaultClient.Do(request)
		require.NoError(t, err)
		require.NoError(t, response.Body.Close())
		require.Equal(t, http.StatusNotFound, response.StatusCode)
	}
}

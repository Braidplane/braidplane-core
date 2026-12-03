package repostore

import (
	"bufio"
	"context"
	"crypto/rand"
	"fmt"
	"net/http"
	"net/http/cgi" //nolint:gosec // Synthetic Git HTTP backend on the pinned Go toolchain.
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestGuardedGitPushRequiresExactlyOneBoundUpdate(t *testing.T) {
	push := gitPushBinding{ref: "refs/heads/main", base: strings.Repeat("a", 40), commit: strings.Repeat("b", 40)}
	packet := func(payload string) string { return fmt.Sprintf("%04x%s", len(payload)+4, payload) }
	update := push.base + " " + push.commit + " " + push.ref + "\x00report-status"
	for _, tc := range []struct {
		name, request string
		valid, probe  bool
	}{
		{"bound update", packet(update) + "0000PACK", true, false},
		{"shallow checkout", packet("shallow "+push.base) + packet(update) + "0000PACK", true, false},
		{"chunked probe", "0000", true, true},
		{"extra bytes after probe", "0000PACK", false, false},
		{"another branch", packet(strings.Replace(update, push.ref, "refs/heads/other", 1)) + "0000PACK", false, false},
		{"another commit", packet(strings.Replace(update, push.commit, push.base, 1)) + "0000PACK", false, false},
		{"another update", packet(update) + packet(update) + "0000PACK", false, false},
		{"missing report status", packet(strings.TrimSuffix(update, "report-status")) + "0000PACK", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prefix, probe, err := push.readCommand(bufio.NewReader(strings.NewReader(tc.request)))
			if tc.valid {
				require.NoError(t, err)
				require.Equal(t, tc.probe, probe)
				if !probe {
					require.Equal(t, strings.TrimSuffix(tc.request, "PACK"), prefix)
				}
			} else {
				require.ErrorIs(t, err, ErrRepositorySetup)
			}
		})
	}
}

func TestGuardedGitHTTPSPush(t *testing.T) {
	gitPath, err := exec.LookPath("git")
	require.NoError(t, err)
	seed := t.TempDir()
	require.NoError(t, runGit(t.Context(), seed, "init", "--initial-branch=main"))
	require.NoError(t, os.WriteFile(filepath.Join(seed, "file.csv"), []byte("name\ninitial\n"), 0o600))
	require.NoError(t, runGit(t.Context(), seed, "add", "--", "file.csv"))
	require.NoError(t, runGit(t.Context(), seed, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit", "--no-gpg-sign", "-m", "seed"))
	old, _, err := runGitCommandOutput(t.Context(), seed, nil, "rev-parse", "HEAD")
	require.NoError(t, err)
	denied := xerror.ExecutionUnavailable().Detail("fixture grant was revoked")
	for _, tc := range []struct {
		name                            string
		revokeBefore, revokeAfter, lost bool
		rejected, removed, large        bool
		want                            error
	}{
		{name: "allowed"},
		{name: "pack exceeds the Git post buffer", large: true},
		{name: "revoked before push", revokeBefore: true, want: denied},
		{name: "provider rejection", rejected: true, want: ErrRepositorySetup},
		{name: "branch removed after checkout", removed: true, want: ErrRepositorySetup},
		{name: "reply lost after write", lost: true, want: writegate.ErrAcknowledgementUncertain},
		{name: "revoked after write", revokeAfter: true, want: writegate.ErrAcknowledgementUncertain},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			repo := filepath.Join(root, "fixture.git")
			stderr, err := runGitCommand(t.Context(), root, nil, "clone", "--bare", seed, repo)
			require.NoError(t, err, "%s", stderr)
			require.NoError(t, runGit(t.Context(), repo, "branch", "unrelated", old))
			if tc.rejected {
				require.NoError(t, os.WriteFile(filepath.Join(repo, "hooks", "pre-receive"), []byte("#!/bin/sh\nexit 1\n"), 0o700))
			}
			backend := &cgi.Handler{
				Path: gitPath, Args: []string{"http-backend"},
				Env: []string{"GIT_PROJECT_ROOT=" + root, "GIT_HTTP_EXPORT_ALL=1", "REMOTE_USER=fixture"},
			}
			var revoked atomic.Bool
			var discovery, pushes atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				user, token, ok := r.BasicAuth()
				if !ok || user != "fixture" || token != "fixture-token" {
					t.Error("provider request did not use the saved synthetic credential")
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				switch r.Method + " " + r.URL.RequestURI() {
				case "GET /fixture.git/info/refs?service=git-receive-pack":
					discovery.Add(1)
					if tc.revokeBefore {
						revoked.Store(true)
					}
				case "POST /fixture.git/git-receive-pack":
					pushes.Add(1)
					if tc.large && r.ContentLength <= 1<<20 {
						t.Error("the upstream receive-pack request must exceed Git's default HTTP post buffer")
					}
					reply := httptest.NewRecorder()
					backend.ServeHTTP(reply, r)
					if tc.revokeAfter {
						revoked.Store(true)
					}
					w.Header().Set("Content-Type", reply.Header().Get("Content-Type"))
					if tc.lost {
						w.Header().Set("Content-Length", strconv.Itoa(reply.Body.Len()+64))
					}
					w.WriteHeader(reply.Code)
					_, _ = w.Write(reply.Body.Bytes())
					return
				case "GET /fixture.git/info/refs?service=git-upload-pack", "POST /fixture.git/git-upload-pack":
				default:
					t.Errorf("unexpected provider request %s %s", r.Method, r.URL.RequestURI())
					http.NotFound(w, r)
					return
				}
				backend.ServeHTTP(w, r)
			}))
			t.Cleanup(server.Close)
			ctx := providercall.WithCheck(t.Context(), func(context.Context) error {
				if revoked.Load() {
					return denied
				}
				return nil
			})
			ctx = context.WithValue(ctx, guardedHTTPSReadKey{}, server.Client().Transport)
			url := server.URL + "/fixture.git"
			env := HTTPSAuthEnv(nil, "fixture", "fixture-token")
			store, checkout, cleanup, err := CloneRemote(ctx, url, "main", env)
			require.NoError(t, err)
			t.Cleanup(cleanup)
			content := []byte("name\nupdated\n")
			if tc.large {
				content = make([]byte, (1<<20)+(128<<10))
				_, err := rand.Read(content)
				require.NoError(t, err)
			}
			require.NoError(t, store.WriteFile(ctx, "file.csv", content, "fixture write"))
			if tc.removed {
				require.NoError(t, runGit(t.Context(), repo, "update-ref", "-d", "refs/heads/main", old))
			}
			err = PushGuardedFile(ctx, checkout, url, "main", env)
			if tc.want == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tc.want)
			}
			require.EqualValues(t, 1, discovery.Load())
			if tc.revokeBefore || tc.removed {
				require.Zero(t, pushes.Load())
			} else {
				require.EqualValues(t, 1, pushes.Load())
			}
			unrelated, _, err := runGitCommandOutput(t.Context(), repo, nil, "rev-parse", "refs/heads/unrelated")
			require.NoError(t, err)
			require.Equal(t, old, unrelated)
			if tc.large {
				localBlob, _, err := runGitCommandOutput(t.Context(), checkout, nil, "rev-parse", "HEAD:file.csv")
				require.NoError(t, err)
				remoteBlob, _, err := runGitCommandOutput(t.Context(), repo, nil, "rev-parse", "refs/heads/main:file.csv")
				require.NoError(t, err)
				require.Equal(t, localBlob, remoteBlob)
				return
			}
			main, _, err := runGitCommandOutput(t.Context(), repo, nil, "show", "refs/heads/main:file.csv")
			switch {
			case tc.removed:
				require.Error(t, err)
			case tc.revokeBefore || tc.rejected:
				require.NoError(t, err)
				require.Equal(t, "name\ninitial", main)
			default:
				require.NoError(t, err)
				require.Equal(t, "name\nupdated", main)
			}
		})
	}
}

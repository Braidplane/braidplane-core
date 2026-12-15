package repostore

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/pem"
	"fmt"
	"io"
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
	"time"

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
	require.NoError(t, os.Mkdir(filepath.Join(seed, "pipelines"), 0o700))
	for _, file := range []string{"first.yaml", "second.yaml", "changed.yaml", "absent.yaml"} {
		require.NoError(t, os.WriteFile(filepath.Join(seed, "pipelines", file), []byte("saved pipeline fixture"), 0o600))
	}
	require.NoError(t, os.Symlink("../file.csv", filepath.Join(seed, "pipelines", "linked.yaml")))
	require.NoError(t, runGit(t.Context(), seed, "add", "--", "file.csv", "pipelines"))
	require.NoError(t, runGit(t.Context(), seed, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit", "--no-gpg-sign", "-m", "seed"))
	retained, _, err := runGitCommandOutput(t.Context(), seed, nil, "rev-parse", "HEAD")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(seed, "pipelines", "changed.yaml"), []byte("new pipeline fixture"), 0o600))
	require.NoError(t, os.Remove(filepath.Join(seed, "pipelines", "absent.yaml")))
	require.NoError(t, runGit(t.Context(), seed, "add", "-A", "--", "pipelines"))
	require.NoError(t, runGit(t.Context(), seed, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit", "--no-gpg-sign", "-m", "new branch tip"))
	old, _, err := runGitCommandOutput(t.Context(), seed, nil, "rev-parse", "HEAD")
	require.NoError(t, err)
	denied := xerror.ExecutionUnavailable().Detail("fixture grant was revoked")
	for _, tc := range []struct {
		name                            string
		revokeBefore, revokeAfter, lost bool
		rejected, removed, large        bool
		cleanup, cleanupConflict        bool
		cleanupBranchMoved              bool
		conflictingPath                 string
		want                            error
	}{
		{name: "allowed"},
		{name: "remove exact files from retained ancestors", cleanup: true},
		{name: "refuse all removals when one file changed", cleanup: true, cleanupConflict: true, conflictingPath: "pipelines/changed.yaml"},
		{name: "refuse a tracked symlink", cleanup: true, cleanupConflict: true, conflictingPath: "pipelines/linked.yaml"},
		{name: "refuse cleanup push after revocation", cleanup: true, revokeBefore: true, want: denied},
		{name: "refuse cleanup push after branch move", cleanup: true, cleanupBranchMoved: true, want: ErrRepositorySetup},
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
			var checkout string
			if tc.cleanup {
				root, cleanup, err := CloneGuardedCleanupBranch(ctx, url, "main", env)
				require.NoError(t, err)
				t.Cleanup(cleanup)
				checkout = root
				require.NoFileExists(t, filepath.Join(checkout, "file.csv"))
				files := []GitCleanupFile{{"pipelines/first.yaml", retained}, {"pipelines/second.yaml", retained}, {"pipelines/absent.yaml", retained}}
				if tc.cleanupConflict {
					files = append(files, GitCleanupFile{Path: tc.conflictingPath, Commit: retained})
				}
				changed, err := CommitGuardedCleanup(ctx, checkout, files)
				if tc.cleanupConflict {
					require.ErrorIs(t, err, ErrGitCleanupConflict)
					require.False(t, changed)
					status, _, readErr := runGitCommandOutput(t.Context(), checkout, nil, "diff", "--cached", "--name-status")
					require.NoError(t, readErr)
					require.Empty(t, status)
					require.Zero(t, discovery.Load())
					require.Zero(t, pushes.Load())
					return
				}
				require.NoError(t, err)
				require.True(t, changed)
			} else {
				store, root, cleanup, err := CloneRemote(ctx, url, "main", env)
				require.NoError(t, err)
				t.Cleanup(cleanup)
				checkout = root
				content := []byte("name\nupdated\n")
				if tc.large {
					content = make([]byte, (1<<20)+(128<<10))
					_, err := rand.Read(content)
					require.NoError(t, err)
				}
				require.NoError(t, store.WriteFile(ctx, "file.csv", content, "fixture write"))
			}
			if tc.removed {
				require.NoError(t, runGit(t.Context(), repo, "update-ref", "-d", "refs/heads/main", old))
			}
			if tc.cleanupBranchMoved {
				require.NoError(t, runGit(t.Context(), repo, "update-ref", "refs/heads/main", retained, old))
			}
			err = PushGuardedFile(ctx, checkout, url, "main", env)
			if tc.want == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tc.want)
			}
			require.EqualValues(t, 1, discovery.Load())
			if tc.revokeBefore || tc.removed || tc.cleanupBranchMoved {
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
			if tc.cleanupBranchMoved {
				main, _, err := runGitCommandOutput(t.Context(), repo, nil, "rev-parse", "refs/heads/main")
				require.NoError(t, err)
				require.Equal(t, retained, main)
				return
			}
			if tc.cleanup && !tc.revokeBefore {
				parent, _, err := runGitCommandOutput(t.Context(), repo, nil, "rev-parse", "refs/heads/main^")
				require.NoError(t, err)
				require.Equal(t, old, parent)
				changes, _, err := runGitCommandOutput(t.Context(), repo, nil, "diff", "--name-status", old, "refs/heads/main")
				require.NoError(t, err)
				require.Equal(t, "D\tpipelines/first.yaml\nD\tpipelines/second.yaml", changes)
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

func TestOrdinaryGitHTTPSPushReportsUnconfirmedReply(t *testing.T) {
	for _, fault := range []string{"connection close", "keep-alive", "reply deadline", "output limit", "reply without sideband"} {
		t.Run(fault, func(t *testing.T) { testOrdinaryGitHTTPSPushReportsUnconfirmedReply(t, fault) })
	}
}

func testOrdinaryGitHTTPSPushReportsUnconfirmedReply(t *testing.T, fault string) {
	t.Helper()
	ctx := t.Context()
	gitPath, err := exec.LookPath("git")
	require.NoError(t, err)
	root, seed := t.TempDir(), t.TempDir()
	remote := filepath.Join(root, "fixture.git")
	require.NoError(t, runGit(ctx, seed, "init", "--initial-branch=main"))
	require.NoError(t, os.WriteFile(filepath.Join(seed, "file.csv"), []byte("name\ninitial\n"), 0o600))
	require.NoError(t, runGit(ctx, seed, "add", "--", "file.csv"))
	require.NoError(t, runGit(ctx, seed, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit", "--no-gpg-sign", "-m", "seed"))
	require.NoError(t, runGit(ctx, root, "clone", "--bare", seed, remote))

	backend := &cgi.Handler{
		Path: gitPath, Args: []string{"http-backend"},
		Env: []string{"GIT_PROJECT_ROOT=" + root, "GIT_HTTP_EXPORT_ALL=1", "REMOTE_USER=fixture"},
	}
	var denyAccess atomic.Bool
	var receiveRequests, committedUpdates atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, token, _ := r.BasicAuth()
		if denyAccess.Load() || user != "fixture" || token != "fixture-token" {
			w.Header().Set("WWW-Authenticate", `Basic realm="fixture"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if fault == "reply without sideband" && r.Method == http.MethodGet && r.URL.Query().Get("service") == "git-receive-pack" {
			servePushDiscoveryWithoutSideband(t, backend, w, r)
			return
		}
		if r.Method != http.MethodPost || r.URL.Path != "/fixture.git/git-receive-pack" {
			backend.ServeHTTP(w, r)
			return
		}
		receiveRequests.Add(1)
		reply := httptest.NewRecorder()
		backend.ServeHTTP(reply, r)
		if strings.Contains(reply.Body.String(), "ok refs/heads/main") {
			committedUpdates.Add(1)
			switch fault {
			case "output limit":
			case "reply deadline":
				<-r.Context().Done()
				return
			default:
				conn, _, err := w.(http.Hijacker).Hijack()
				if err != nil {
					t.Errorf("cut Git success reply: %v", err)
					return
				}
				_ = conn.Close()
				return
			}
		}
		w.Header().Set("Content-Type", reply.Header().Get("Content-Type"))
		w.WriteHeader(reply.Code)
		_, _ = w.Write(reply.Body.Bytes())
	}))
	server.Config.SetKeepAlivesEnabled(fault != "connection close" && fault != "reply without sideband")
	t.Cleanup(server.Close)
	ca := filepath.Join(root, "fixture.pem")
	require.NoError(t, os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0o600))
	trust := []string{"GIT_SSL_CAINFO=" + ca, "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1"}
	env := HTTPSAuthEnv(trust, "fixture", "fixture-token")
	url := server.URL + "/fixture.git"
	store, repo, cleanup, err := CloneRemote(ctx, url, "main", env)
	require.NoError(t, err)
	t.Cleanup(cleanup)
	require.NoError(t, store.WriteFile(ctx, "file.csv", []byte("name\nupdated\n"), "fixture write"))
	opts := PushOptions{ReportUnconfirmed: true}

	denyAccess.Store(true)
	err = PushRemote(ctx, repo, url, env, opts)
	require.ErrorIs(t, err, ErrRepositorySetup)
	require.NotErrorIs(t, err, writegate.ErrAcknowledgementUncertain)
	require.NotErrorIs(t, err, xerror.GitPreReceiveRejected())
	require.Zero(t, receiveRequests.Load())
	denyAccess.Store(false)

	hook := filepath.Join(remote, "hooks", "pre-receive")
	require.NoError(t, os.WriteFile(hook, []byte("#!/bin/sh\nexit 1\n"), 0o700))
	err = PushRemote(ctx, repo, url, env, opts)
	require.ErrorIs(t, err, ErrRepositorySetup)
	require.NotErrorIs(t, err, writegate.ErrAcknowledgementUncertain)
	require.ErrorIs(t, err, xerror.GitPreReceiveRejected())
	require.Equal(t, "The repository's pre-receive hook declined the push.", xerror.PublicDetail(err))
	before, _, err := runGitCommandOutput(ctx, remote, nil, "show", "refs/heads/main:file.csv")
	require.NoError(t, err)
	require.Equal(t, "name\ninitial", before)
	require.NoError(t, os.Remove(hook))
	if fault == "output limit" {
		hook := filepath.Join(remote, "hooks", "post-receive")
		output := "#!/bin/sh\nprintf '%s\\n' '" + strings.Repeat("x", gitCommandErrorMax*2) + "'\n"
		require.NoError(t, os.WriteFile(hook, []byte(output), 0o700))
	}

	pushCtx := ctx
	if fault == "reply deadline" {
		var cancel context.CancelFunc
		pushCtx, cancel = context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
	}
	err = PushRemote(pushCtx, repo, url, env, opts)
	require.ErrorIs(t, err, writegate.ErrAcknowledgementUncertain)
	require.Contains(t, xerror.PublicDetail(err), "Check the destination branch and file")
	require.EqualValues(t, 1, committedUpdates.Load())
	after, _, err := runGitCommandOutput(ctx, remote, nil, "show", "refs/heads/main:file.csv")
	require.NoError(t, err)
	require.Equal(t, "name\nupdated", after)
}

func servePushDiscoveryWithoutSideband(t *testing.T, backend http.Handler, w http.ResponseWriter, r *http.Request) {
	t.Helper()
	reply := httptest.NewRecorder()
	backend.ServeHTTP(reply, r)
	service, serviceErr := readGitPushPacket(reply.Body)
	flush, flushErr := readGitPushPacket(reply.Body)
	ref, refErr := readGitPushPacket(reply.Body)
	if serviceErr != nil || flushErr != nil || refErr != nil || flush != "0000" || !strings.Contains(ref, " side-band-64k") {
		t.Error("invalid Git receive-pack advertisement for synthetic no-sideband push")
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	ref = strings.Replace(ref[4:], " side-band-64k", "", 1)
	w.Header().Set("Content-Type", reply.Header().Get("Content-Type"))
	_, _ = fmt.Fprintf(w, "%s%s%04x%s", service, flush, len(ref)+4, ref)
	_, _ = io.Copy(w, reply.Body)
}

package repostore

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/hostguard"
	"github.com/Braidplane/braidplane-core/pkg/testutil/gitsshfixture"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestGuardedGitSSHClone(t *testing.T) {
	for _, tc := range []struct {
		name, branch, change      string
		savedRead, encrypted, tip bool
		wantUploads               int32
	}{
		{name: "branch tip", branch: "main", tip: true},
		{name: "branch tip revoked", branch: "main", tip: true, change: "authentication"},
		{name: "schema checkout", branch: "main", wantUploads: 1},
		{name: "saved file checkout", branch: "main", savedRead: true, wantUploads: 1},
		{name: "encrypted key", branch: "main", savedRead: true, encrypted: true, wantUploads: 1},
		{name: "denied before connection", branch: "main", change: "initial"},
		{name: "revoked during authentication", branch: "main", change: "authentication"},
		{name: "revoked during pack", branch: "main", change: "pack", savedRead: true, wantUploads: 1},
		{name: "truncated pack", branch: "main", change: "truncated", wantUploads: 1},
		{name: "mismatched known host", branch: "main", change: "host"},
		{name: "branch required", change: "branch"},
		{name: "tag cannot replace the saved branch", branch: "tag-only", change: "tag", wantUploads: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := gitsshfixture.Start(t)
			var revoked atomic.Bool
			revoked.Store(tc.change == "initial")
			fixture.Hooks.Store(&gitsshfixture.Hooks{
				OnAuthentication: func() {
					if tc.change == "authentication" {
						revoked.Store(true)
					}
				},
				OnPack: func() {
					if tc.change == "pack" {
						revoked.Store(true)
					}
				},
				TruncatePack: tc.change == "truncated",
			})
			refusal := xerror.Forbidden(xerror.DataSource).Detail("synthetic SSH grant expired")
			ctx := providercall.WithCheck(t.Context(), func(context.Context) error {
				if revoked.Load() {
					return refusal
				}
				return nil
			})
			ctx = WithGuardedSSHRead(ctx, hostguard.NewDestinationPolicy(true))
			dir := t.TempDir()
			keyPath, knownPath := filepath.Join(dir, "identity"), filepath.Join(dir, "known_hosts")
			key, knownHosts := fixture.PrivateKey, fixture.KnownHosts
			var env []string
			if tc.encrypted {
				key = fixture.EncryptedKey
				const helperName = "askpass fixture"
				helper, err := os.ReadFile(filepath.Join("..", "..", "connector", "git", "ssh-askpass.sh"))
				require.NoError(t, err)
				root, err := os.OpenRoot(dir)
				require.NoError(t, err)
				require.NoError(t, root.WriteFile(helperName, helper, 0o700))
				require.NoError(t, root.Close())
				passphraseFile, err := os.CreateTemp(dir, "passphrase file-*")
				require.NoError(t, err)
				_, err = passphraseFile.WriteString(gitsshfixture.Passphrase + "\n")
				require.NoError(t, err)
				require.NoError(t, passphraseFile.Close())
				env = append(env, "SSH_ASKPASS="+filepath.Join(dir, helperName), SSHPassphraseFileEnv+"="+passphraseFile.Name())
			}
			if tc.change == "host" {
				knownHosts = fixture.WrongKnownHosts
			}
			require.NoError(t, os.WriteFile(keyPath, []byte(key), 0o600))
			require.NoError(t, os.WriteFile(knownPath, []byte(knownHosts), 0o600))
			env = SSHAuthEnv(env, keyPath, knownPath)

			if tc.tip {
				tip, err := RemoteBranchTip(ctx, fixture.URL, tc.branch, env)
				if tc.change == "authentication" {
					require.ErrorIs(t, err, refusal)
					require.Empty(t, tip)
				} else {
					require.NoError(t, err)
					require.NotEmpty(t, tip)
				}
				require.Zero(t, fixture.Packs.Load())
				return
			}
			var store RepoStore
			var cleanup func()
			var err error
			if tc.savedRead {
				store, cleanup, err = CloneReadFileRemote(ctx, fixture.URL, tc.branch, "data.csv", 4096, env)
			} else {
				store, _, cleanup, err = CloneRemote(ctx, fixture.URL, tc.branch, env)
			}
			switch tc.change {
			case "":
				require.NoError(t, err)
				t.Cleanup(cleanup)
				actual, err := store.ReadFile(ctx, "data.csv", 4096)
				require.NoError(t, err)
				require.Equal(t, gitsshfixture.Data, string(actual))
			case "initial", "authentication", "pack":
				require.ErrorIs(t, err, refusal)
				require.ErrorAs(t, err, new(providercall.DispatchDeniedError))
				require.Nil(t, store)
			default:
				require.Error(t, err)
				require.Nil(t, store)
			}
			require.Equal(t, tc.wantUploads, fixture.UploadPacks.Load())
			switch tc.change {
			case "initial", "branch":
				require.Zero(t, fixture.Handshakes.Load())
			case "host":
				require.Zero(t, fixture.Authentications.Load())
			case "pack", "truncated":
				require.EqualValues(t, 1, fixture.Packs.Load())
			}
		})
	}
}

func TestGuardedGitSSHRelayRequiresOneTimeProxyToken(t *testing.T) {
	fixture := gitsshfixture.Start(t)
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
	_, env, _, closeRelay, err := startGitSSHRelay(ctx, fixture.URL, SSHAuthEnv(nil, "/synthetic-key", "/synthetic-hosts"), hostguard.NewDestinationPolicy(true))
	require.NoError(t, err)
	t.Cleanup(closeRelay)
	port := envValue(env, "BRAIDPLANE_GIT_RELAY_PORT")
	token := envValue(env, "BRAIDPLANE_GIT_RELAY_TOKEN")
	dialer := net.Dialer{Timeout: time.Second}
	invalid, err := dialer.DialContext(ctx, "tcp", "127.0.0.1:"+port)
	require.NoError(t, err)
	t.Cleanup(func() { _ = invalid.Close() })
	require.NoError(t, invalid.SetDeadline(time.Now().Add(time.Second)))
	_, err = fmt.Fprint(invalid, strings.Repeat("?", len(token)))
	require.NoError(t, err)
	_, err = invalid.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
	require.Zero(t, fixture.Handshakes.Load())
	peer, err := dialer.DialContext(ctx, "tcp", "127.0.0.1:"+port)
	require.NoError(t, err)
	t.Cleanup(func() { _ = peer.Close() })
	require.NoError(t, peer.SetDeadline(time.Now().Add(time.Second)))
	_, err = fmt.Fprint(peer, token)
	require.NoError(t, err)
	// The first valid token consumes the relay.
	require.Eventually(t, func() bool { return fixture.Handshakes.Load() == 1 }, time.Second, time.Millisecond)
	_, err = dialer.DialContext(ctx, "tcp", "127.0.0.1:"+port)
	require.Error(t, err)
	require.Zero(t, fixture.UploadPacks.Load())
}

func TestGuardedGitSSHPush(t *testing.T) {
	refused := xerror.Forbidden(xerror.DataSource).Detail("synthetic SSH grant expired")
	for _, tc := range []struct {
		name                string
		lost, changed, deny bool
		revokeDuringAuth    bool
		want                error
	}{
		{name: "allowed"},
		{name: "refused before push connection", deny: true, want: refused},
		{name: "authority lost during authentication", revokeDuringAuth: true, want: writegate.ErrAcknowledgementUncertain},
		{name: "changed branch tip", changed: true, want: ErrRepositorySetup},
		{name: "lost acknowledgement after remote update", lost: true, want: writegate.ErrAcknowledgementUncertain},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := gitsshfixture.StartWritable(t)
			var revoked atomic.Bool
			ctx := providercall.WithCheck(t.Context(), func(context.Context) error {
				if revoked.Load() {
					return refused
				}
				return nil
			})
			ctx = WithGuardedSSHRead(ctx, hostguard.NewDestinationPolicy(true))
			dir := t.TempDir()
			key, known, ask := filepath.Join(dir, "key"), filepath.Join(dir, "known_hosts"), filepath.Join(dir, "askpass")
			require.NoError(t, os.WriteFile(key, []byte(fixture.EncryptedKey), 0o600))
			require.NoError(t, os.WriteFile(known, []byte(fixture.KnownHosts), 0o600))
			require.NoError(t, os.WriteFile(ask, []byte("#!/bin/sh\necho "+gitsshfixture.Passphrase+"\n"), 0o700))
			env := SSHAuthEnv([]string{"SSH_ASKPASS=" + ask}, key, known)
			store, checkout, cleanup, err := CloneRemote(ctx, fixture.URL, "main", env)
			require.NoError(t, err)
			t.Cleanup(cleanup)
			require.NoError(t, store.WriteFile(ctx, "data.csv", []byte("name\nssh-write\n"), "push fixture"))
			if tc.changed {
				require.NoError(t, runGit(ctx, fixture.Repository, "-c", "user.name=Other", "-c", "user.email=other@example.test", "commit", "--allow-empty", "--no-gpg-sign", "-m", "advance remote"))
			}
			before, _, err := runGitCommandOutput(ctx, fixture.Repository, nil, "rev-parse", "refs/heads/main")
			require.NoError(t, err)
			fixture.Hooks.Store(&gitsshfixture.Hooks{DropPushReply: tc.lost, OnAuthentication: func() {
				if tc.revokeDuringAuth {
					revoked.Store(true)
				}
			}})
			revoked.Store(tc.deny)
			err = PushGuardedFile(ctx, checkout, fixture.URL, "main", env)
			if tc.want == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tc.want)
			}
			after, _, err := runGitCommandOutput(t.Context(), fixture.Repository, nil, "rev-parse", "refs/heads/main")
			require.NoError(t, err)
			if tc.deny || tc.revokeDuringAuth || tc.changed {
				require.Equal(t, before, after)
			} else {
				parent, _, err := runGitCommandOutput(t.Context(), fixture.Repository, nil, "rev-parse", "refs/heads/main^1")
				require.NoError(t, err)
				require.Equal(t, before, parent)
				output, _, err := runGitCommandOutput(t.Context(), fixture.Repository, nil, "show", "refs/heads/main:data.csv")
				require.NoError(t, err)
				require.Equal(t, "name\nssh-write", output)
			}
			if tc.deny || tc.revokeDuringAuth {
				require.Zero(t, fixture.ReceivePacks.Load())
			} else {
				require.EqualValues(t, 1, fixture.ReceivePacks.Load())
			}
		})
	}
}

func TestGuardedGitSSHNativeCheckout(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("retained Git files require Linux process limits")
	}
	fixture := gitsshfixture.Start(t)
	const path = "native.bin"
	bytes := make([]byte, (1<<20)+(128<<10))
	_, err := rand.Read(bytes)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(fixture.Repository, path), bytes, 0o600))
	require.NoError(t, runGit(t.Context(), fixture.Repository, "add", "--", path))
	require.NoError(t, runGit(t.Context(), fixture.Repository, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit", "--no-gpg-sign", "-m", "seed native file"))
	dir := t.TempDir()
	key, known := filepath.Join(dir, "key"), filepath.Join(dir, "known_hosts")
	require.NoError(t, os.WriteFile(key, []byte(fixture.PrivateKey), 0o600))
	require.NoError(t, os.WriteFile(known, []byte(fixture.KnownHosts), 0o600))
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	ctx = providercall.WithCheck(ctx, func(context.Context) error { return nil })
	ctx = WithGuardedSSHRead(ctx, hostguard.NewDestinationPolicy(true))
	ctx, err = WithNativeFileLimits(ctx, 2<<20)
	require.NoError(t, err)
	store, _, stop, err := CloneNativeFileRemote(ctx, fixture.URL, "main", path, 2<<20, SSHAuthEnv(nil, key, known))
	require.NoError(t, err)
	t.Cleanup(stop)
	actual, err := store.ReadFile(ctx, path, 2<<20)
	require.NoError(t, err)
	require.Equal(t, sha256.Sum256(bytes), sha256.Sum256(actual))
}

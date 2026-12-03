// Package gitsshfixture serves a synthetic Git repository over loopback SSH.
package gitsshfixture

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/pem"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/ssh"
)

const Data = "name\nssh-fixture-row\n"

type Hooks struct {
	OnAuthentication func()
	OnPack           func()
	TruncatePack     bool
	DropPushReply    bool
}

type Server struct {
	URL, PrivateKey, EncryptedKey, KnownHosts, WrongKnownHosts string
	Handshakes, Authentications, UploadPacks, Packs            atomic.Int32
	Hooks                                                      atomic.Pointer[Hooks]
	Repository                                                 string
	ReceivePacks                                               atomic.Int32
	writable                                                   bool
}

const Passphrase = "synthetic-ssh-passphrase" //nolint:gosec // This fixture encrypts an ephemeral key.

func Start(t *testing.T) *Server {
	t.Helper()
	return start(t, false)
}

func StartWritable(t *testing.T) *Server {
	t.Helper()
	return start(t, true)
}

func start(t *testing.T, writable bool) *Server {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	dir := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.CommandContext(ctx, "git", args...) //nolint:gosec // The fixture only supplies fixed setup commands.
		cmd.Dir = dir
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", output)
	}
	runGit("init", "--initial-branch=main")
	require.NoError(t, os.WriteFile(filepath.Join(dir, "data.csv"), []byte(Data), 0o600))
	runGit("add", "data.csv")
	runGit("-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit", "--no-gpg-sign", "-m", "seed")
	runGit("tag", "tag-only")
	if writable {
		runGit("config", "receive.denyCurrentBranch", "updateInstead")
	}
	identity := newSigner(t)
	host := newSigner(t)
	otherHost := newSigner(t)
	key, err := ssh.MarshalPrivateKey(identity.key, "synthetic identity")
	require.NoError(t, err)
	encrypted, err := ssh.MarshalPrivateKeyWithPassphrase(identity.key, "synthetic identity", []byte(Passphrase))
	require.NoError(t, err)
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	_, service, err := net.SplitHostPort(listener.Addr().String())
	require.NoError(t, err)
	alias := "[127.0.0.1]:" + service + " "
	fixture := &Server{
		URL:        "ssh://fixture@" + listener.Addr().String() + "/fixture.git",
		PrivateKey: string(pem.EncodeToMemory(key)), EncryptedKey: string(pem.EncodeToMemory(encrypted)),
		KnownHosts:      alias + string(ssh.MarshalAuthorizedKey(host.signer.PublicKey())),
		WrongKnownHosts: alias + string(ssh.MarshalAuthorizedKey(otherHost.signer.PublicKey())),
		Repository:      dir,
		writable:        writable,
	}
	config := &ssh.ServerConfig{
		PublicKeyCallback: func(conn ssh.ConnMetadata, candidate ssh.PublicKey) (*ssh.Permissions, error) {
			if conn.User() != "fixture" || !bytes.Equal(candidate.Marshal(), identity.signer.PublicKey().Marshal()) {
				return nil, ssh.ErrNoAuth
			}
			fixture.Authentications.Add(1)
			if hooks := fixture.Hooks.Load(); hooks != nil && hooks.OnAuthentication != nil {
				hooks.OnAuthentication()
			}
			return &ssh.Permissions{}, nil
		},
	}
	config.AddHostKey(host.signer)
	var peers sync.WaitGroup
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			socket, err := listener.Accept()
			if err != nil {
				return
			}
			peers.Go(func() {
				fixture.serve(ctx, dir, socket, config)
			})
		}
	}()
	t.Cleanup(func() {
		cancel()
		_ = listener.Close()
		<-done
		peers.Wait()
	})
	return fixture
}

type testSigner struct {
	key    ed25519.PrivateKey
	signer ssh.Signer
}

func newSigner(t *testing.T) testSigner {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	signer, err := ssh.NewSignerFromKey(key)
	require.NoError(t, err)
	return testSigner{key, signer}
}

func (s *Server) serve(ctx context.Context, dir string, socket net.Conn, config *ssh.ServerConfig) {
	defer func() { _ = socket.Close() }()
	stop := context.AfterFunc(ctx, func() { _ = socket.Close() })
	defer stop()
	s.Handshakes.Add(1)
	conn, channels, requests, err := ssh.NewServerConn(socket, config)
	if err != nil {
		return
	}
	defer func() { _ = conn.Close() }()
	go ssh.DiscardRequests(requests)
	for channel := range channels {
		if channel.ChannelType() != "session" {
			_ = channel.Reject(ssh.Prohibited, "fixture only permits a Git session")
			continue
		}
		stream, requests, err := channel.Accept()
		if err != nil {
			return
		}
		s.session(ctx, dir, stream, requests)
		// Let the client drain channel data and close the SSH connection.
		_ = conn.Wait()
		return
	}
}

func (s *Server) session(ctx context.Context, dir string, stream ssh.Channel, requests <-chan *ssh.Request) {
	defer func() { _ = stream.Close() }()
	for req := range requests {
		var command struct{ Path string }
		if req.Type != "exec" || ssh.Unmarshal(req.Payload, &command) != nil {
			_ = req.Reply(false, nil)
			continue
		}
		hooks := s.Hooks.Load()
		var verb string
		var output io.Writer
		var pushStarted atomic.Bool
		switch {
		case command.Path == "git-upload-pack '/fixture.git'":
			s.UploadPacks.Add(1)
			verb, output = "upload-pack", &packOutput{dst: stream, observed: &s.Packs, hooks: hooks}
		case s.writable && command.Path == "git-receive-pack '/fixture.git'":
			s.ReceivePacks.Add(1)
			verb, output = "receive-pack", pushOutput{dst: stream, started: &pushStarted, drop: hooks != nil && hooks.DropPushReply}
		default:
			_ = req.Reply(false, nil)
			continue
		}
		_ = req.Reply(true, nil)
		git := exec.CommandContext(ctx, "git", verb, dir) //nolint:gosec // Fixed fixture commands and its temporary repository.
		git.Stderr = stream.Stderr()
		git.Stdout = output
		var status uint32
		stdin, err := git.StdinPipe()
		if err != nil || git.Start() != nil {
			status = 1
		} else {
			go func() {
				defer func() { _ = stdin.Close() }()
				if verb == "receive-pack" {
					var first [1]byte
					if _, err := io.ReadFull(stream, first[:]); err != nil {
						return
					}
					pushStarted.Store(true)
					if _, err := stdin.Write(first[:]); err != nil {
						return
					}
				}
				_, _ = io.Copy(stdin, stream)
			}()
			if err := git.Wait(); err != nil {
				status = 1
			}
		}
		_, _ = stream.SendRequest("exit-status", false, ssh.Marshal(struct{ Status uint32 }{status}))
		return
	}
}

type pushOutput struct {
	dst     io.Writer
	started *atomic.Bool
	drop    bool
}

func (w pushOutput) Write(data []byte) (int, error) {
	if w.drop && w.started.Load() {
		return len(data), nil
	}
	return w.dst.Write(data) //nolint:wrapcheck // Preserve the underlying writer error.
}

type packOutput struct {
	dst      io.Writer
	observed *atomic.Int32
	hooks    *Hooks
	pack     bool
}

func (w *packOutput) Write(data []byte) (int, error) {
	if w.pack && w.hooks != nil && w.hooks.TruncatePack {
		return len(data), nil
	}
	if offset := bytes.Index(data, []byte("PACK")); !w.pack && offset >= 0 {
		w.pack = true
		w.observed.Add(1)
		if w.hooks != nil {
			if w.hooks.OnPack != nil {
				w.hooks.OnPack()
			}
			if w.hooks.TruncatePack {
				_, err := w.dst.Write(data[:offset+4])
				return len(data), err
			}
		}
	}
	return w.dst.Write(data) //nolint:wrapcheck // Preserve the underlying writer error.
}

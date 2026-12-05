package repostore

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"io"
	"net"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/hostguard"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

type guardedSSHReadKey struct{}

// WithGuardedSSHRead gives one native Git fetch an authority-checked SSH connection.
func WithGuardedSSHRead(ctx context.Context, policy hostguard.DestinationPolicy) context.Context {
	return context.WithValue(ctx, guardedSSHReadKey{}, policy)
}

const sshRelayProxy = `exec 3<>/dev/tcp/127.0.0.1/"$BRAIDPLANE_GIT_RELAY_PORT" || exit 1
echo -n "$BRAIDPLANE_GIT_RELAY_TOKEN" >&3 || exit 1
/bin/cat <&3 &
reader=$!
trap 'kill "$reader" 2>/dev/null || :' EXIT
/bin/cat >&3`

func startGitSSHRelay(ctx context.Context, remote string, env []string, policy hostguard.DestinationPolicy) (
	context.Context, []string, *gitReadRelay, func(), error,
) {
	canonical, host, port, https, err := parseRemoteDestination(remote)
	if err != nil {
		return ctx, nil, nil, nil, err
	}
	number, err := strconv.Atoi(port)
	if https || !providercall.HasCheck(ctx) || err != nil || number < 1 || number > 65535 {
		return ctx, nil, nil, nil, xerror.Unavailable(xerror.DataSource).Detail("guarded Git SSH requires a saved SSH endpoint and current authority")
	}
	if err := providercall.CheckDispatch(ctx); err != nil {
		return ctx, nil, nil, nil, err
	}
	if _, err := os.Stat("/bin/bash"); err != nil {
		return ctx, nil, nil, nil, xerror.Unavailable(xerror.DataSource).Detail("guarded Git SSH requires /bin/bash")
	}
	env, err = gitSSHRelayEnv(env, host, port)
	if err != nil {
		return ctx, nil, nil, nil, err
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", "127.0.0.1:0")
	if err != nil {
		return ctx, nil, nil, nil, ErrRepositorySetup.With(err)
	}
	ctx, cancel := context.WithCancel(ctx)
	relay := &gitReadRelay{endpoint: canonical}
	token := rand.Text()
	env = withGitEnvOverrides(env, "BRAIDPLANE_GIT_RELAY_TOKEN="+token,
		"BRAIDPLANE_GIT_RELAY_PORT="+strconv.Itoa(listener.Addr().(*net.TCPAddr).Port))
	done := make(chan struct{})
	context.AfterFunc(ctx, func() { _ = listener.Close() })
	go func() {
		defer close(done)
		relaySSH(ctx, listener, token, net.JoinHostPort(host, port), policy, &relay.connected, func(err error) {
			relay.recordFailure(err)
			cancel()
		})
	}()
	return ctx, env, relay, func() {
		cancel()
		<-done
	}, nil
}

func gitSSHRelayEnv(env []string, host, port string) ([]string, error) {
	key, knownHosts := envValue(env, "BRAIDPLANE_GIT_IDENTITY_FILE"), envValue(env, "BRAIDPLANE_GIT_KNOWN_HOSTS_FILE")
	if key == "" || knownHosts == "" {
		return nil, xerror.InvalidCredentials().Detail("guarded Git SSH requires the saved key and known_hosts")
	}
	alias := host
	if port != "22" {
		alias = "[" + host + "]:" + port
	}
	proxy := "/bin/bash --noprofile --norc -c " + shellQuote(sshRelayProxy)
	askpass := envValue(env, "SSH_ASKPASS")
	batch := "yes"
	if askpass != "" {
		batch = "no"
	}
	// The relay changes the socket route. OpenSSH still verifies the saved host and authenticates with only the saved key.
	command := joinSSHCommand([]string{
		"ssh", "-F", "/dev/null", "-o", "HostKeyAlias=" + alias, "-o", "ProxyCommand=" + proxy,
		"-o", "StrictHostKeyChecking=yes", "-o", "UserKnownHostsFile=${BRAIDPLANE_GIT_KNOWN_HOSTS_FILE}",
		"-o", "GlobalKnownHostsFile=/dev/null", "-o", "UpdateHostKeys=no", "-o", "IdentitiesOnly=yes",
		"-o", "IdentityAgent=none", "-o", "IdentityFile=${BRAIDPLANE_GIT_IDENTITY_FILE}",
		"-o", "PreferredAuthentications=publickey", "-o", "BatchMode=" + batch, "-o", "ConnectTimeout=10",
		"-o", "ClearAllForwardings=yes", "-o", "ForwardAgent=no", "-o", "ControlPath=none",
	})
	return withGitEnvOverrides(gitReadRelayEnv(), "GIT_ALLOW_PROTOCOL=ssh", "GIT_SSH_VARIANT=ssh", "GIT_SSH_COMMAND="+command,
		"BRAIDPLANE_GIT_IDENTITY_FILE="+key, "BRAIDPLANE_GIT_KNOWN_HOSTS_FILE="+knownHosts,
		"SSH_ASKPASS="+askpass, SSHPassphraseFileEnv+"="+envValue(env, SSHPassphraseFileEnv),
		"SSH_ASKPASS_REQUIRE=force", "DISPLAY=:0", "BASH_ENV=", "ENV="), nil
}

func relaySSH(ctx context.Context, listener net.Listener, token, address string, policy hostguard.DestinationPolicy, connected *atomic.Bool, fail func(error)) {
	client := acceptSSHProxy(ctx, listener, token)
	if client == nil {
		return
	}
	defer func() { _ = client.Close() }()
	_ = listener.Close()
	if err := providercall.CheckDispatch(ctx); err != nil {
		fail(err)
		return
	}
	dialer := net.Dialer{Timeout: 10 * time.Second}
	remote, err := policy.DialContextWithDialer(ctx, "tcp", address, net.DefaultResolver.LookupIPAddr, func(ctx context.Context, network, address string) (net.Conn, error) {
		if err := providercall.CheckDispatch(ctx); err != nil {
			fail(err)
			return nil, err
		}
		return dialer.DialContext(ctx, network, address)
	})
	if err != nil {
		fail(xerror.Unavailable(xerror.DataSource).Detail("Git SSH could not reach the saved endpoint"))
		return
	}
	defer func() { _ = remote.Close() }()
	connected.Store(true)
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(streamCtx, func() {
		_ = remote.Close()
		_ = client.Close()
	})
	defer stop()

	sent := make(chan struct{})
	go func() {
		defer close(sent)
		copySSH(streamCtx, remote, client, fail)
		// The client can finish sending before the provider has finished returning the pack.
		if half, ok := remote.(interface{ CloseWrite() error }); ok {
			_ = half.CloseWrite()
		}
	}()
	copySSH(streamCtx, client, remote, fail)
	cancel()
	_ = client.Close()
	_ = remote.Close()
	<-sent
}

func acceptSSHProxy(ctx context.Context, listener net.Listener, token string) net.Conn {
	for ctx.Err() == nil {
		client, err := listener.Accept()
		if err != nil {
			return nil
		}
		_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
		stop := context.AfterFunc(ctx, func() { _ = client.Close() })
		received := make([]byte, len(token))
		_, err = io.ReadFull(client, received)
		stop()
		if err == nil && subtle.ConstantTimeCompare(received, []byte(token)) == 1 {
			_ = client.SetReadDeadline(time.Time{})
			return client
		}
		_ = client.Close()
	}
	return nil
}

func copySSH(ctx context.Context, destination net.Conn, source io.Reader, fail func(error)) {
	writer := &sshDispatchWriter{ctx: ctx, destination: destination, fail: fail, remaining: gitReadFetchMaxBytes}
	if _, err := io.Copy(writer, io.LimitReader(source, gitReadFetchMaxBytes+1)); err != nil && ctx.Err() == nil {
		fail(xerror.Unavailable(xerror.DataSource).Detail("Git SSH stream ended before transfer completed"))
	}
}

type sshDispatchWriter struct {
	ctx         context.Context
	destination net.Conn
	fail        func(error)
	remaining   int64
}

func (w *sshDispatchWriter) Write(data []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, xerror.Wrapf("Git SSH relay: %w", err)
	}
	if err := providercall.CheckDispatch(w.ctx); err != nil {
		w.fail(err)
		return 0, err
	}
	if int64(len(data)) > w.remaining {
		err := xerror.ExecutionResponseSizeExceeded().Detail("Git SSH stream exceeded the byte limit")
		w.fail(err)
		return 0, err
	}
	w.remaining -= int64(len(data))
	//nolint:wrapcheck // Preserve the native socket error for io.Copy.
	return w.destination.Write(data)
}

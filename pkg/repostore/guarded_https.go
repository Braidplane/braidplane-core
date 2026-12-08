package repostore

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/hostguard"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

type guardedHTTPSReadKey struct{}

// WithGuardedHTTPSRead keeps native Git behind a per-clone, read-only HTTP relay.
func WithGuardedHTTPSRead(ctx context.Context, policy hostguard.DestinationPolicy) context.Context {
	return context.WithValue(ctx, guardedHTTPSReadKey{}, guardedGitTransport(policy))
}

func guardedGitTransport(policy hostguard.DestinationPolicy) *http.Transport {
	transport := &http.Transport{
		DialContext:         policy.DialContext,
		TLSClientConfig:     &tls.Config{MinVersion: tls.VersionTLS12},
		TLSHandshakeTimeout: 10 * time.Second,
		DisableCompression:  true,
		DisableKeepAlives:   true, // Each dispatch gets a fresh connection, with no transport replay.
	}
	if defaults, ok := http.DefaultTransport.(*http.Transport); ok && defaults.TLSClientConfig != nil {
		transport.TLSClientConfig.RootCAs = defaults.TLSClientConfig.RootCAs
	}
	return transport
}

type gitReadRelay struct {
	endpoint  string
	connected atomic.Bool
	mu        sync.Mutex
	failure   error
}

func (relay *gitReadRelay) err() error {
	relay.mu.Lock()
	defer relay.mu.Unlock()
	return relay.failure
}

func (relay *gitReadRelay) recordFailure(err error) {
	relay.mu.Lock()
	defer relay.mu.Unlock()
	if relay.failure == nil {
		relay.failure = err
	}
}

func (relay *gitReadRelay) fail(w http.ResponseWriter, err error) {
	relay.recordFailure(err)
	w.WriteHeader(http.StatusBadGateway)
}

func startGitReadRelay(
	ctx context.Context,
	repoURL string,
	env []string,
	transport http.RoundTripper,
) (*gitReadRelay, func(), error) {
	return startGitHTTPSRelay(ctx, repoURL, env, transport, nil)
}

func startGitHTTPSRelay(ctx context.Context, repoURL string, env []string, transport http.RoundTripper, push *gitPushBinding) (*gitReadRelay, func(), error) {
	remote, _, _, https, err := parseRemoteDestination(repoURL)
	if err != nil {
		return nil, nil, err
	}
	if !https || !providercall.HasCheck(ctx) {
		return nil, nil, xerror.Unavailable(xerror.DataSource).Detail("guarded Git requires HTTPS and current provider authority")
	}
	upstream, err := url.Parse(remote)
	if err != nil || upstream.RawQuery != "" || upstream.ForceQuery || upstream.Fragment != "" {
		return nil, nil, xerror.ValidationFailed().Detail("invalid Git HTTPS destination")
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, nil, ErrRepositorySetup.With(err)
	}

	scope := "/" + rand.Text()
	relay := &gitReadRelay{endpoint: "http://" + listener.Addr().String() + scope}
	upstreamBase := strings.TrimRight(upstream.String(), "/")
	username, password := envValue(env, gitCredentialUsernameEnv), envValue(env, gitCredentialPasswordEnv)
	guarded := providercall.HTTPTransport{Base: transport}
	service := "git-upload-pack"
	if push != nil {
		service = "git-receive-pack"
	}
	query, protocolType := "service="+service, "application/x-"+service
	server := &http.Server{
		BaseContext:       func(net.Listener) context.Context { return ctx },
		ReadHeaderTimeout: 5 * time.Second,
		MaxHeaderBytes:    8 << 10,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var suffix, responseType string
			switch {
			case r.Method == http.MethodGet && r.URL.EscapedPath() == scope+"/info/refs" && r.URL.RawQuery == query:
				suffix, responseType = "/info/refs?"+query, protocolType+"-advertisement"
			case r.Method == http.MethodPost && r.URL.EscapedPath() == scope+"/"+service && r.URL.RawQuery == "" &&
				r.Header.Get("Content-Type") == protocolType+"-request":
				suffix, responseType = "/"+service, protocolType+"-result"
			default:
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if relay.err() != nil {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			if push != nil && r.Method == http.MethodPost {
				relay.forwardPush(w, r, transport, push, upstreamBase+suffix, responseType, username, password)
				return
			}
			relay.forward(w, r, guarded, upstreamBase+suffix, responseType, username, password)
		}),
	}
	go func() { _ = server.Serve(listener) }()
	return relay, func() {
		_ = server.Close()
		_ = listener.Close()
	}, nil
}

func (relay *gitReadRelay) forward(
	w http.ResponseWriter,
	r *http.Request,
	transport http.RoundTripper,
	destination, responseType, username, password string,
) {
	const maxRequestBytes = 1 << 20
	var body io.Reader
	if r.Method == http.MethodPost {
		body = http.MaxBytesReader(w, r.Body, maxRequestBytes)
		if r.ContentLength > maxRequestBytes {
			relay.fail(w, ErrRepositorySetup.Detail("Git upload-pack request exceeded the byte limit"))
			return
		}
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, destination, body)
	if err != nil {
		relay.fail(w, ErrRepositorySetup.With(err))
		return
	}
	if body != nil {
		req.ContentLength = r.ContentLength
		req.Header.Set("Content-Type", "application/x-git-upload-pack-request")
		encoding := strings.TrimSpace(r.Header.Get("Content-Encoding"))
		if strings.EqualFold(encoding, "gzip") {
			req.Header.Set("Content-Encoding", "gzip")
		} else if encoding != "" {
			relay.fail(w, ErrRepositorySetup.Detail("Git upload-pack request used an unsupported content encoding"))
			return
		}
	}
	if protocol := r.Header.Get("Git-Protocol"); protocol != "" {
		req.Header.Set("Git-Protocol", protocol)
	}
	if username != "" || password != "" {
		req.SetBasicAuth(username, password)
	}
	relay.send(w, req, transport, responseType)
}

func (relay *gitReadRelay) send(w http.ResponseWriter, req *http.Request, transport http.RoundTripper, responseType string) {
	resp, err := transport.RoundTrip(req)
	if err != nil {
		var denied providercall.DispatchDeniedError
		if !xerror.As(err, &denied) {
			err = xerror.Unavailable(xerror.DataSource).Detail("Git HTTPS request failed")
		}
		relay.fail(w, err)
		return
	}
	defer func() { _ = resp.Body.Close() }()
	mediaType, _, mediaErr := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if resp.StatusCode != http.StatusOK || mediaErr != nil || mediaType != responseType {
		relay.fail(w, xerror.Unavailable(xerror.DataSource).Detailf("Git HTTPS returned an invalid smart HTTP response (status %d)", resp.StatusCode))
		return
	}
	if resp.ContentLength > gitReadFetchMaxBytes {
		relay.fail(w, xerror.Unavailable(xerror.DataSource).Detail("Git HTTPS response exceeded the byte limit"))
		return
	}
	bodyFile, err := os.CreateTemp("", "braidplane-git-response-*")
	if err != nil {
		relay.fail(w, ErrRepositorySetup.With(err))
		return
	}
	defer func() {
		_ = bodyFile.Close()
		_ = os.Remove(bodyFile.Name())
	}()
	size, err := io.Copy(bodyFile, io.LimitReader(resp.Body, gitReadFetchMaxBytes+1))
	if err != nil || size > gitReadFetchMaxBytes {
		relay.fail(w, xerror.Unavailable(xerror.DataSource).Detail("Git HTTPS response was incomplete or exceeded the byte limit"))
		return
	}
	if _, err := bodyFile.Seek(0, io.SeekStart); err != nil {
		relay.fail(w, ErrRepositorySetup.With(err))
		return
	}
	w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
	w.Header().Set("Content-Type", responseType)
	if _, err := io.Copy(w, bodyFile); err != nil {
		relay.recordFailure(ErrRepositorySetup.With(err))
	}
}

func gitReadRelayEnv() []string {
	config := []gitConfigEntry{
		{key: "http.followRedirects", value: "false"},
		{key: "http.proxy", value: ""},
	}
	for _, entry := range nativeFileCloneConfig {
		key, value, _ := strings.Cut(entry, "=")
		config = append(config, gitConfigEntry{key: key, value: value})
	}
	return withGitConfig([]string{
		"GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1", "GIT_TERMINAL_PROMPT=0",
		"GIT_ALLOW_PROTOCOL=http",
		gitCredentialUsernameEnv + "=", gitCredentialPasswordEnv + "=",
		"HTTP_PROXY=", "HTTPS_PROXY=", "ALL_PROXY=", "http_proxy=", "https_proxy=", "all_proxy=",
	}, config...)
}

func fetchSavedGitBranch(ctx context.Context, dir, remote, branch string, materialize, retainedHistory bool, env []string) (string, error) {
	stderr, err := runGitCommand(ctx, dir, env, "init", "--template=", "--initial-branch="+branch)
	if err != nil {
		return stderr, err
	}
	ref := "refs/heads/" + branch
	args := []string{"fetch", "--no-tags", "--no-recurse-submodules", "--update-head-ok"}
	if !retainedHistory {
		args = append(args, "--depth=1")
	}
	args = append(args, "--", remote, ref+":"+ref)
	stderr, err = runGitCommand(ctx, dir, env, args...)
	if err != nil || !materialize {
		return stderr, err
	}
	return runGitCommand(ctx, dir, env, "reset", "--hard", "HEAD")
}

package main

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	backendconfig "github.com/Braidplane/braidplane-core/config/backend"
	gitconnector "github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/fake"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

const scratchRepo = "pipeline-fixture"

type fixtureIdentity struct {
	Org, Project, Pipeline slug.Slug
	Email, Password        string
}

type fixturePorts struct {
	Git, MySQL int
}

type fixtureProviders struct {
	gitURL      string
	credentials gitconnector.Credentials
	ports       fixturePorts
	project     string
	publicKey   string
	portsPath   string
}

func loadIdentity(ctx context.Context, stateDir, base string, snapshot *fixtureSnapshot) (fixtureIdentity, error) {
	file := filepath.Join(stateDir, "identity.json")
	var identity fixtureIdentity
	err := readJSON(file, &identity)
	if err == nil {
		if snapshot != nil && snapshot.pipeline.Metadata.Slug != identity.Pipeline {
			return identity, xerror.Wrapf("pipeline slug %s belongs to this folder", identity.Pipeline)
		}
		return identity, nil
	}
	if !xerror.Is(err, os.ErrNotExist) {
		return identity, err
	}
	if snapshot == nil {
		return identity, xerror.ValidationFailed().Detail("run the fixture once before selecting an earlier version")
	}
	// #nosec G204 -- Compose receives a validated project name and fixed options.
	dbAddress, err := commandOutput(exec.CommandContext(ctx, "docker", "compose", "-f", "docker-compose.yml",
		"-p", base, "port", "database", "5432"))
	if err != nil {
		return identity, xerror.Wrapf("find task dev database: %w", err)
	}
	host, port, err := net.SplitHostPort(dbAddress)
	if err != nil || host != "127.0.0.1" {
		return identity, xerror.ValidationFailed().Detail("task dev database must publish on 127.0.0.1")
	}
	keys, err := os.ReadFile(".worktree/community/keys.env")
	if err != nil {
		return identity, xerror.Wrapf("read task dev keys: %w", err)
	}
	lines := strings.Split(strings.TrimSpace(string(keys)), "\n")
	if len(lines) != 2 {
		return identity, xerror.ValidationFailed().Detail("invalid task dev key file")
	}
	encryption, encOK := strings.CutPrefix(lines[0], "export ENCRYPTION_KEY_HEX=")
	execution, execOK := strings.CutPrefix(lines[1], "export EXECUTION_REQUEST_KEY_HEX=")
	if !encOK || !execOK || !hexDigest.MatchString(encryption) || !hexDigest.MatchString(execution) {
		return identity, xerror.ValidationFailed().Detail("invalid task dev key file")
	}
	cfg, err := backendconfig.LoadWithArgs("config.toml", []string{
		"--deployment-profile=local", "--db-host=127.0.0.1", "--db-port=" + port,
		"--db-user=postgres", "--db-password=postgres", "--db-database=braidplane", "--db-ssl-mode=disable",
		"--encryption-key-hex=" + encryption, "--execution-request-key-hex=" + execution,
	})
	if err != nil {
		return identity, xerror.Wrapf("load task dev seed config: %w", err)
	}
	seed, err := fake.Seed(ctx, cfg, true)
	if err != nil {
		return identity, xerror.Wrapf("seed local development project: %w", err)
	}
	identity = fixtureIdentity{
		Org: slug.Slug(seed.OrganizationSlug), Project: slug.Slug(seed.ProjectSlug), Pipeline: snapshot.pipeline.Metadata.Slug,
		Email: seed.OwnerUserEmail, Password: seed.UserPassword,
	}
	return identity, saveJSON(file, identity)
}

func startProviders(ctx context.Context, stateDir, project string) (*fixtureProviders, error) {
	keyPath := filepath.Join(stateDir, "git-key")
	if _, err := os.Stat(keyPath); xerror.Is(err, os.ErrNotExist) {
		// #nosec G204 -- SSH writes to a fixed file in the command-owned state directory.
		if _, err = commandOutput(exec.CommandContext(ctx, "ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", keyPath)); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	// #nosec G204 -- SSH reads the command-owned key.
	publicKey, err := commandOutput(exec.CommandContext(ctx, "ssh-keygen", "-y", "-f", keyPath))
	if err != nil {
		return nil, err
	}
	// #nosec G304 -- read the command-owned key.
	privateKey, err := os.ReadFile(keyPath)
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	providers := &fixtureProviders{project: project, publicKey: publicKey, portsPath: filepath.Join(stateDir, "ports.json")}
	if err = readJSON(providers.portsPath, &providers.ports); err != nil && !xerror.Is(err, os.ErrNotExist) {
		return nil, err
	}
	newPort := providers.ports.Git == 0
	if newPort {
		providers.ports.Git, err = selectPort(ctx)
		if err != nil {
			return nil, err
		}
	}
	if err = providers.compose(ctx, "up", "-d", "--wait", "--wait-timeout", "120", "git-connector-test"); err != nil {
		return nil, xerror.Wrapf("start Git fixture: %w", err)
	}
	if newPort {
		if err = saveJSON(providers.portsPath, providers.ports); err != nil {
			return nil, err
		}
	}

	knownHostsPath := filepath.Join(stateDir, "known_hosts")
	// #nosec G304 -- read the pinned keys of the command-owned Git server.
	knownHosts, err := os.ReadFile(knownHostsPath)
	if xerror.Is(err, os.ErrNotExist) {
		scanned, scanErr := fake.ScanLoopbackGitHostKeys(ctx, providers.ports.Git)
		if scanErr != nil {
			return nil, scanErr
		}
		knownHosts = []byte(scanned)
		err = saveState(knownHostsPath, knownHosts)
	}
	if err != nil {
		return nil, err
	}
	if err = fake.EnsureLoopbackGitRepository(ctx, providers.ports.Git, keyPath, knownHostsPath, scratchRepo); err != nil {
		return nil, err
	}
	// Core can pin the public Git SSH username in compiled connector identities.
	providers.gitURL = fmt.Sprintf("ssh://git@127.0.0.1:%d/%s", providers.ports.Git, scratchRepo)
	providers.credentials = gitconnector.Credentials{
		AuthType: gitconnector.AuthTypeSSH, SSHPrivateKey: string(privateKey), SSHKnownHosts: string(knownHosts),
	}
	return providers, nil
}

func (providers *fixtureProviders) compose(ctx context.Context, args ...string) error {
	prefix := []string{"compose", "-f", "docker-compose.connectors.yml", "-f", "docker-compose.pipeline-fixture.yml", "-p", providers.project}
	// #nosec G204 -- Compose receives a generated project name and fixed options.
	command := exec.CommandContext(ctx, "docker", append(prefix, args...)...)
	command.Env = append(os.Environ(),
		"GIT_TEST_SSH_PUBLIC_KEY="+providers.publicKey,
		fmt.Sprintf("PIPELINE_FIXTURE_GIT_PORT=%d", providers.ports.Git),
		fmt.Sprintf("PIPELINE_FIXTURE_MYSQL_PORT=%d", providers.ports.MySQL))
	_, err := commandOutput(command)
	return err
}

func (providers *fixtureProviders) startMySQL(ctx context.Context) error {
	newPort := providers.ports.MySQL == 0
	if newPort {
		port, err := selectPort(ctx)
		if err != nil {
			return err
		}
		providers.ports.MySQL = port
	}
	if err := providers.compose(ctx, "up", "-d", "--wait", "--wait-timeout", "120", "mysql-connector-test"); err != nil {
		return err
	}
	if newPort {
		if err := saveJSON(providers.portsPath, providers.ports); err != nil {
			return err
		}
	}

	// The Compose healthcheck can pass on MySQL's initialization socket before TCP starts.
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		err := providers.compose(ctx, "exec", "-T", "-e", "MYSQL_PWD=braidplanepass", "mysql-connector-test",
			"mysql", "--protocol=TCP", "-h", "127.0.0.1", "-u", "braidplane", "braidplane", "-e", "SELECT 1")
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return err
		case <-ticker.C:
		}
	}
}

func selectPort(ctx context.Context) (int, error) {
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", "127.0.0.1:0")
	if err != nil {
		return 0, xerror.Unexpected().With(err)
	}
	defer func() { _ = listener.Close() }()
	return listener.Addr().(*net.TCPAddr).Port, nil
}

func parsePort(raw string) (int, error) {
	port, err := strconv.Atoi(raw)
	if err != nil || port < 1 || port > 65535 {
		return 0, xerror.Wrapf("invalid local port %q", raw)
	}
	return port, nil
}

func commandOutput(command *exec.Cmd) (string, error) {
	var stderr bytes.Buffer
	command.Stderr = &stderr
	output, err := command.Output()
	if err != nil {
		return "", xerror.Wrapf("%s: %w: %s", filepath.Base(command.Path), err, strings.TrimSpace(string(output)+"\n"+stderr.String()))
	}
	return strings.TrimSpace(string(output)), nil
}

func (providers *fixtureProviders) git(ctx context.Context, dir string, args ...string) (string, error) {
	env, _, cleanup, err := gitconnector.AuthEnv(providers.credentials)
	if err != nil {
		return "", err
	}
	defer cleanup()
	// #nosec G204 -- callers only pass fixed Git commands and owned fixture refs.
	command := exec.CommandContext(ctx, "git", args...)
	command.Dir = dir
	command.Env = append(stripGitEnv(), env...)
	return commandOutput(command)
}

func (providers *fixtureProviders) remoteRef(ctx context.Context, ref string) (string, error) {
	output, err := providers.git(ctx, "/", "ls-remote", "--refs", providers.gitURL, ref)
	if err != nil || output == "" {
		return "", err
	}
	commit, name, ok := strings.Cut(output, "\t")
	if !ok || name != ref || len(commit) != 40 {
		return "", xerror.Wrapf("unexpected Git response for %s", ref)
	}
	return commit, nil
}

func (providers *fixtureProviders) retainedSnapshot(ctx context.Context, ref, expected string) (*fixtureSnapshot, error) {
	if ref == "" {
		refs, err := providers.git(ctx, "/", "ls-remote", "--heads", providers.gitURL, "refs/heads/fixture-*")
		if err != nil {
			return nil, err
		}
		for line := range strings.SplitSeq(refs, "\n") {
			commit, candidate, _ := strings.Cut(line, "\t")
			if commit == expected && validSnapshotRef(candidate) {
				ref = candidate
				break
			}
		}
	}
	if !validSnapshotRef(ref) {
		return nil, xerror.ValidationFailed().Detail("version has no retained fixture ref")
	}
	dir, err := os.MkdirTemp("", "braidplane-retained-fixture-*")
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	branch := strings.TrimPrefix(ref, "refs/heads/")
	if _, err := providers.git(ctx, "/", "clone", "--depth=1", "--no-tags", "--branch", branch, "--", providers.gitURL, dir); err != nil {
		return nil, err
	}
	commit, err := providers.git(ctx, dir, "rev-parse", "HEAD")
	if err != nil {
		return nil, err
	}
	if expected != "" && commit != expected {
		return nil, xerror.ValidationFailed().Detailf("fixture ref %s does not point to the imported commit", ref)
	}
	snapshot, err := loadSnapshot(filepath.Join(dir, fixtureDir))
	if err != nil {
		return nil, err
	}
	if branch != snapshot.branch {
		return nil, xerror.ValidationFailed().Detailf("fixture ref %s does not match the retained files", ref)
	}
	return snapshot, nil
}

func validSnapshotRef(ref string) bool {
	digest, exists := strings.CutPrefix(ref, "refs/heads/"+snapshotPrefix)
	return exists && hexDigest.MatchString(digest)
}

func (providers *fixtureProviders) publish(ctx context.Context, snapshot *fixtureSnapshot) (string, bool, error) {
	dir, err := os.MkdirTemp("", "braidplane-pipeline-snapshot-*")
	if err != nil {
		return "", false, xerror.Unexpected().With(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	commit, err := snapshot.commit(ctx, dir)
	if err != nil {
		return "", false, err
	}
	ref := "refs/heads/" + snapshot.branch
	actual, err := providers.remoteRef(ctx, ref)
	if err != nil {
		return "", false, err
	}
	reused := actual != ""
	if reused && actual != commit {
		return "", false, xerror.Wrapf("write-once ref %s already points at a different commit", ref)
	}
	if !reused {
		if _, err = providers.git(ctx, dir, "push", "--force-with-lease="+ref+":", providers.gitURL, "HEAD:"+ref); err != nil {
			return "", false, err
		}
	}
	const mainRef = "refs/heads/main"
	previous, err := providers.remoteRef(ctx, mainRef)
	if err != nil {
		return "", false, err
	}
	if previous != commit {
		if _, err = providers.git(ctx, dir, "push", "--force-with-lease="+mainRef+":"+previous, providers.gitURL, "HEAD:"+mainRef); err != nil {
			return "", false, err
		}
	}
	return commit, reused, nil
}

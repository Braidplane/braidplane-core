package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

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
}

func loadIdentity(ctx context.Context, stateDir, base string, snapshot *fixtureSnapshot) (fixtureIdentity, error) {
	file := filepath.Join(stateDir, "identity.json")
	var identity fixtureIdentity
	err := readJSON(file, &identity)
	if err == nil {
		if snapshot != nil && snapshot.pipeline != identity.Pipeline {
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
		Org: slug.Slug(seed.OrganizationSlug), Project: slug.Slug(seed.ProjectSlug), Pipeline: snapshot.pipeline,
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
	ports, err := loadPorts(ctx, filepath.Join(stateDir, "ports.json"))
	if err != nil {
		return nil, err
	}
	compose := func(args ...string) error {
		prefix := []string{"compose", "-f", "docker-compose.connectors.yml", "-f", "docker-compose.pipeline-fixture.yml", "-p", project}
		// #nosec G204 -- Compose receives a generated project name and fixed options.
		command := exec.CommandContext(ctx, "docker", append(prefix, args...)...)
		command.Env = append(os.Environ(),
			"GIT_TEST_SSH_PUBLIC_KEY="+publicKey,
			fmt.Sprintf("PIPELINE_FIXTURE_GIT_PORT=%d", ports.Git),
			fmt.Sprintf("PIPELINE_FIXTURE_MYSQL_PORT=%d", ports.MySQL))
		_, err := commandOutput(command)
		return err
	}
	if err = compose("up", "-d", "--wait", "--wait-timeout", "120", "git-connector-test", "mysql-connector-test"); err != nil {
		return nil, xerror.Wrapf("start Git and MySQL fixtures: %w", err)
	}
	if err = compose("exec", "-T", "-e", "MYSQL_PWD=braidplanepass", "mysql-connector-test",
		"mysql", "-u", "braidplane", "braidplane", "-e",
		"CREATE TABLE IF NOT EXISTS fixture_rows (sku VARCHAR(64) PRIMARY KEY, label VARCHAR(255) NOT NULL)"); err != nil {
		return nil, xerror.Wrapf("prepare MySQL fixture table: %w", err)
	}

	knownHostsPath := filepath.Join(stateDir, "known_hosts")
	// #nosec G304 -- read the pinned keys of the command-owned Git server.
	knownHosts, err := os.ReadFile(knownHostsPath)
	if xerror.Is(err, os.ErrNotExist) {
		scanned, scanErr := fake.ScanLoopbackGitHostKeys(ctx, ports.Git)
		if scanErr != nil {
			return nil, scanErr
		}
		knownHosts = []byte(scanned)
		err = saveState(knownHostsPath, knownHosts)
	}
	if err != nil {
		return nil, err
	}
	if err = fake.EnsureLoopbackGitRepository(ctx, ports.Git, keyPath, knownHostsPath, scratchRepo); err != nil {
		return nil, err
	}
	return &fixtureProviders{
		gitURL: fmt.Sprintf("ssh://admin@127.0.0.1:%d/%s", ports.Git, scratchRepo),
		credentials: gitconnector.Credentials{
			AuthType: gitconnector.AuthTypeSSH, SSHPrivateKey: string(privateKey), SSHKnownHosts: string(knownHosts),
		},
		ports: ports,
	}, nil
}

func loadPorts(ctx context.Context, file string) (fixturePorts, error) {
	var ports fixturePorts
	err := readJSON(file, &ports)
	if !xerror.Is(err, os.ErrNotExist) {
		return ports, err
	}
	git, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", "127.0.0.1:0")
	if err != nil {
		return ports, xerror.Unexpected().With(err)
	}
	defer func() { _ = git.Close() }()
	mysql, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", "127.0.0.1:0")
	if err != nil {
		return ports, xerror.Unexpected().With(err)
	}
	defer func() { _ = mysql.Close() }()
	ports = fixturePorts{git.Addr().(*net.TCPAddr).Port, mysql.Addr().(*net.TCPAddr).Port}
	return ports, saveJSON(file, ports)
}

func parsePort(raw string) (int, error) {
	port, err := strconv.Atoi(raw)
	if err != nil || port < 1 || port > 65535 {
		return 0, xerror.Wrapf("invalid local port %q", raw)
	}
	return port, nil
}

func commandOutput(command *exec.Cmd) (string, error) {
	output, err := command.CombinedOutput()
	if err != nil {
		return "", xerror.Wrapf("%s: %w: %s", filepath.Base(command.Path), err, strings.TrimSpace(string(output)))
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

func (providers *fixtureProviders) verifyRef(ctx context.Context, branch, expected string) error {
	ref := "refs/heads/" + branch
	actual, err := providers.remoteRef(ctx, ref)
	if err != nil {
		return err
	}
	if actual != expected {
		return xerror.Wrapf("%s differs from retained snapshot commit %s", ref, expected)
	}
	return nil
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

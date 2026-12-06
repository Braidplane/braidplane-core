// Command pipeline-fixture runs a synthetic fixture on an owned task dev instance.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

const (
	gitSource   = "fixture-git"
	mySQLSource = "fixture-mysql"
	sinkQuery   = "upsert-fixture-rows"
	environment = "dev"
)

var (
	hexDigest   = regexp.MustCompile(`^[a-f0-9]{64}$`)
	composeName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*$`)
)

func main() {
	os.Exit(runCLI())
}

func runCLI() int {
	flag.Usage = func() {
		_, _ = fmt.Fprintln(flag.CommandLine.Output(), "usage: task pipeline-fixture -- [--version FULL_SPEC_HASH] FOLDER")
		flag.PrintDefaults()
	}
	version := flag.String("version", "", "Run an earlier imported version from this fixture.")
	flag.Parse()
	if flag.NArg() != 1 || (*version != "" && !hexDigest.MatchString(*version)) {
		flag.Usage()
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 8*time.Minute)
	defer cancel()
	if err := execute(ctx, flag.Arg(0), *version, os.Stdout); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

func execute(ctx context.Context, folder, version string, output io.Writer) error {
	folder, err := filepath.Abs(folder)
	if err != nil {
		return stageError("setup", err)
	}
	folder, err = filepath.EvalSymlinks(folder)
	if err != nil {
		return stageError("setup", err)
	}

	var snapshot *fixtureSnapshot
	if version == "" {
		snapshot, err = loadSnapshot(folder)
		if err != nil {
			return stageError("snapshot", err)
		}
	}
	base := envDefault("COMPOSE_PROJECT_NAME", "braidplane-community")
	if !composeName.MatchString(base) {
		return stageError("setup", xerror.ValidationFailed().Detail("invalid COMPOSE_PROJECT_NAME"))
	}
	apiPort, err := parsePort(envDefault("SERVER_PORT", "3001"))
	if err != nil {
		return stageError("setup", err)
	}
	checkout, err := os.Getwd()
	if err != nil {
		return stageError("setup", err)
	}
	hash := sha256.Sum256([]byte(checkout + "\x00" + base + "\x00" + folder))
	fixtureProject := fmt.Sprintf("pipeline-fixture-%x", hash[:10])
	stateDir, err := filepath.Abs(filepath.Join(".worktree", "pipeline-fixtures", fixtureProject))
	if err != nil {
		return stageError("setup", err)
	}
	if err = os.MkdirAll(stateDir, 0o700); err != nil {
		return stageError("setup", err)
	}
	// #nosec G304 -- the path is inside the command-owned state directory.
	lock, err := os.OpenFile(filepath.Join(stateDir, "lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return stageError("setup", err)
	}
	defer func() { _ = lock.Close() }()
	// #nosec G115 -- the open file descriptor fits the platform int.
	if err = unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return stageError("setup", xerror.Wrapf("lock fixture: %w", err))
	}

	jar, err := cookiejar.New(nil)
	if err != nil {
		return stageError("setup", err)
	}
	client := &coreAPI{
		base: fmt.Sprintf("http://127.0.0.1:%d", apiPort),
		http: &http.Client{
			Jar:           jar,
			Transport:     &http.Transport{},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
			Timeout:       45 * time.Second,
		},
	}
	defer client.http.CloseIdleConnections()
	if err = client.request(ctx, http.MethodGet, "/readyz", nil, nil); err != nil {
		return stageError("setup", xerror.Wrapf("check task dev API on port %d: %w", apiPort, err))
	}
	identity, err := loadIdentity(ctx, stateDir, base, snapshot)
	if err != nil {
		return stageError("setup", err)
	}
	client.identity = identity
	if err = client.login(ctx); err != nil {
		return stageError("setup", err)
	}
	providers, err := startProviders(ctx, stateDir, fixtureProject)
	if err != nil {
		return stageError("setup", err)
	}

	selectedHash := version
	snapshotState := "selected"
	var commit string
	if snapshot != nil {
		var reused bool
		commit, reused, err = providers.publish(ctx, snapshot)
		if err != nil {
			return stageError("snapshot", err)
		}
		snapshotState = "created"
		if reused {
			snapshotState = "reused"
		}
	}
	if err = client.setupProject(ctx, providers); err != nil {
		return stageError("setup", err)
	}
	if snapshot != nil {
		selectedHash, err = client.importSnapshot(ctx, commit)
		if err != nil {
			return stageError("import", err)
		}
	}
	selected, err := client.version(ctx, selectedHash)
	if err != nil {
		return stageError("import", err)
	}
	if snapshot != nil && selected.branch != snapshot.branch {
		return stageError("import", xerror.ValidationFailed().Detail("imported version does not pin the requested fixture ref"))
	}
	// The guarded Git reader resolves a branch name. Verify the retained ref before admitting the run.
	if err = providers.verifyRef(ctx, selected.branch, selected.commit); err != nil {
		return stageError("snapshot", err)
	}
	if err = client.bind(ctx, selected); err != nil {
		return stageError("setup", err)
	}
	deployment, reused, err := client.deploy(ctx, selectedHash)
	if err != nil {
		return stageError("deployment", err)
	}
	deploymentState := "updated"
	if reused {
		deploymentState = "reused"
	}
	if _, err = fmt.Fprintf(output, "version=%s fixture_ref=refs/heads/%s snapshot=%s deployment=%s deployment_revision=%d compose_project=%s\n",
		selectedHash, selected.branch, snapshotState, deploymentState, deployment.Revision, fixtureProject); err != nil {
		return stageError("run", err)
	}
	return stageError("run", client.run(ctx, selectedHash, output))
}

func stageError(stage string, err error) error {
	if err == nil {
		return nil
	}
	return xerror.Wrapf("%s: %w", stage, err)
}

func envDefault(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func readJSON(path string, value any) error {
	// #nosec G304 -- callers pass only command-owned state files.
	data, err := os.ReadFile(path)
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	if err := json.Unmarshal(data, value); err != nil {
		return xerror.Wrapf("read %s: %w", filepath.Base(path), err)
	}
	return nil
}

func saveJSON(path string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return saveState(path, data)
}

func saveState(path string, data []byte) error {
	temp, err := os.CreateTemp(filepath.Dir(path), ".state-*")
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	defer func() { _ = os.Remove(temp.Name()) }()
	_, err = temp.Write(data)
	if closeErr := temp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(temp.Name(), path); err != nil {
		return xerror.Unexpected().With(err)
	}
	return nil
}

func stripGitEnv() []string {
	var env []string
	for _, entry := range os.Environ() {
		if !strings.HasPrefix(entry, "GIT_") {
			env = append(env, entry)
		}
	}
	return append(env, "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)
}

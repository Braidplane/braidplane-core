// Command pipeline-fixture runs a synthetic fixture on an owned task dev instance.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"maps"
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

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

const environment = "dev"

type fixtureOptions struct {
	folder, version, ref  string
	organization, project string
	token                 string
}

type deploymentReceipt struct {
	Branch   string
	Revision int64
	Bindings map[string]string
}

func (receipt deploymentReceipt) matches(current deploymentReceipt, revision int64) bool {
	return receipt.Branch == current.Branch && receipt.Revision == revision &&
		maps.Equal(receipt.Bindings, current.Bindings)
}

var (
	hexDigest   = regexp.MustCompile(`^[a-f0-9]{64}$`)
	composeName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*$`)
)

func main() {
	os.Exit(runCLI())
}

func runCLI() int {
	flag.Usage = func() {
		_, _ = fmt.Fprintln(flag.CommandLine.Output(), "usage: task pipeline-fixture -- [--version FULL_SPEC_HASH | --ref FIXTURE_REF] [--organization ORG --project PROJECT] FOLDER")
		flag.PrintDefaults()
	}
	var options fixtureOptions
	flag.StringVar(&options.version, "version", "", "Run an earlier imported Core version.")
	flag.StringVar(&options.ref, "ref", "", "Run a retained fixture ref, including its bindings and run input.")
	flag.StringVar(&options.organization, "organization", "", "Use an existing local organization with BRAIDPLANE_PAT.")
	flag.StringVar(&options.project, "project", "", "Use a dedicated fixture project in the selected organization.")
	flag.Parse()
	if flag.NArg() != 1 || (options.version != "" && (!hexDigest.MatchString(options.version) || options.ref != "")) ||
		(options.ref != "" && !validSnapshotRef(options.ref)) || ((options.organization == "") != (options.project == "")) {
		flag.Usage()
		return 2
	}
	options.folder = flag.Arg(0)
	if options.organization != "" {
		options.token = strings.TrimSpace(os.Getenv("BRAIDPLANE_PAT"))
	}
	// Keep the Core token out of the environment passed to fixture subprocesses.
	if err := os.Unsetenv("BRAIDPLANE_PAT"); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 8*time.Minute)
	defer cancel()
	if err := execute(ctx, options, os.Stdout); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

func execute(ctx context.Context, options fixtureOptions, output io.Writer) error {
	folder, err := filepath.Abs(options.folder)
	if err != nil {
		return stageError("setup", err)
	}
	folder, err = filepath.EvalSymlinks(folder)
	if err != nil {
		return stageError("setup", err)
	}

	var snapshot *fixtureSnapshot
	if options.version == "" && options.ref == "" {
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
	hash := sha256.Sum256([]byte(strings.Join([]string{checkout, base, folder, options.organization, options.project}, "\x00")))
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
		base:      fmt.Sprintf("http://127.0.0.1:%d", apiPort),
		gitSource: fixtureProject + "-git", mySQLSource: fixtureProject + "-mysql",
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
	identity, newIdentity, err := selectIdentity(ctx, stateDir, base, options, snapshot)
	if err != nil {
		return stageError("setup", err)
	}
	client.identity, client.token = identity, options.token
	if err = client.login(ctx); err != nil {
		return stageError("setup", err)
	}
	if newIdentity {
		if err = saveJSON(filepath.Join(stateDir, "identity.json"), identity); err != nil {
			return stageError("setup", err)
		}
	}
	providers, err := startProviders(ctx, stateDir, fixtureProject)
	if err != nil {
		return stageError("setup", err)
	}

	selectedHash := options.version
	snapshotState := "selected"
	var commit string
	if snapshot == nil {
		if selectedHash != "" {
			commit, err = client.versionCommit(ctx, selectedHash)
			if err != nil {
				return stageError("import", err)
			}
		}
		snapshot, err = providers.retainedSnapshot(ctx, options.ref, commit)
		if err != nil {
			return stageError("snapshot", err)
		}
	}
	if snapshot.pipeline.Metadata.Slug != identity.Pipeline {
		return stageError("snapshot", xerror.ValidationFailed().Detail("retained snapshot belongs to a different pipeline"))
	}
	if selectedHash == "" {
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
	if err = client.setupProject(ctx, providers, snapshot); err != nil {
		return stageError("setup", err)
	}
	if selectedHash == "" {
		selectedHash, err = client.importSnapshot(ctx, commit)
		if err != nil {
			return stageError("import", err)
		}
	}
	bindingRevisions, err := client.bind(ctx, snapshot.manifest.Bindings)
	if err != nil {
		return stageError("setup", err)
	}
	receiptPath := filepath.Join(stateDir, "deployment.json")
	var previous deploymentReceipt
	if err = readJSON(receiptPath, &previous); err != nil && !xerror.Is(err, os.ErrNotExist) {
		return stageError("deployment", err)
	}
	current := deploymentReceipt{Branch: snapshot.branch, Bindings: bindingRevisions}
	deployment, reused, err := client.deploy(ctx, selectedHash, snapshot, previous, current)
	if err != nil {
		return stageError("deployment", err)
	}
	if deployment.CurrentResolutionDigest != nil && !reused {
		current.Revision = deployment.Revision
		if err = saveJSON(receiptPath, current); err != nil {
			return stageError("deployment", err)
		}
	}
	deploymentState := "updated"
	if reused {
		deploymentState = "reused"
	}
	if _, err = fmt.Fprintf(output, "version=%s fixture_ref=refs/heads/%s snapshot=%s deployment=%s deployment_revision=%d compose_project=%s organization=%s project=%s\n",
		selectedHash, snapshot.branch, snapshotState, deploymentState, deployment.Revision, fixtureProject, identity.Org, identity.Project); err != nil {
		return stageError("run", err)
	}
	return stageError("run", client.run(ctx, selectedHash, snapshot.manifest.RunInput, output))
}

func selectIdentity(ctx context.Context, stateDir, base string, options fixtureOptions, snapshot *fixtureSnapshot) (fixtureIdentity, bool, error) {
	if options.organization == "" {
		identity, err := loadIdentity(ctx, stateDir, base, snapshot)
		return identity, false, err
	}
	if options.token == "" {
		return fixtureIdentity{}, false, xerror.ValidationFailed().Detail("set BRAIDPLANE_PAT to access the selected local project")
	}
	org, err := slug.New(options.organization)
	if err != nil {
		return fixtureIdentity{}, false, err
	}
	project, err := slug.New(options.project)
	if err != nil {
		return fixtureIdentity{}, false, err
	}
	path := filepath.Join(stateDir, "identity.json")
	identity := fixtureIdentity{Org: org, Project: project}
	err = readJSON(path, &identity)
	if xerror.Is(err, os.ErrNotExist) && snapshot != nil {
		identity.Pipeline = snapshot.pipeline.Metadata.Slug
		return identity, true, nil
	}
	if err != nil {
		if xerror.Is(err, os.ErrNotExist) {
			err = xerror.ValidationFailed().Detail("run the fixture once before selecting an earlier snapshot")
		}
		return identity, false, err
	}
	if identity.Org != org || identity.Project != project || (snapshot != nil && identity.Pipeline != snapshot.pipeline.Metadata.Slug) {
		return identity, false, xerror.ValidationFailed().Detail("the fixture folder already belongs to a different pipeline")
	}
	return identity, false, nil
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
	// Fixture bytes and history must be independent of developer Git attributes and ignores.
	return append(env, "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_ATTR_NOSYSTEM=1",
		"GIT_CONFIG_COUNT=2", "GIT_CONFIG_KEY_0=core.attributesFile", "GIT_CONFIG_VALUE_0="+os.DevNull,
		"GIT_CONFIG_KEY_1=core.excludesFile", "GIT_CONFIG_VALUE_1="+os.DevNull)
}

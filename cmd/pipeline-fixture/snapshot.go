package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/sys/unix"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

const (
	snapshotPrefix   = "fixture-"
	manifestPath     = "fixture.json"
	fixtureDir       = "fixture"
	bindGit          = "@git"
	bindMySQL        = "@mysql"
	pipelineDir      = "pipelines"
	snapshotSpecPath = pipelineDir + "/fixture.pipeline.json"
)

type fixtureManifest struct {
	Pipeline         string                                   `json:"pipeline"`
	Files            []string                                 `json:"files,omitempty"`
	GitReads         map[string]string                        `json:"git_reads,omitempty"`
	TransformSQL     map[string]string                        `json:"transform_sql,omitempty"`
	Bindings         map[string]string                        `json:"bindings,omitempty"`
	MySQLQueries     map[string]string                        `json:"mysql_queries,omitempty"`
	RunInput         map[string]any                           `json:"run_input,omitempty"`
	Compile          *api.PipelineCompilationRequest          `json:"compile,omitempty"`
	ResolutionInputs map[string]api.DeploymentResolutionInput `json:"resolution_inputs,omitempty"`
}

type fixtureSnapshot struct {
	pipeline *spec.Pipeline
	branch   string
	files    []snapshotFile
	manifest fixtureManifest
	mysqlSQL map[string]string
}

type snapshotFile struct {
	path string
	data []byte
}

func loadSnapshot(folder string) (*fixtureSnapshot, error) {
	root, err := os.OpenRoot(folder)
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	defer func() { _ = root.Close() }()
	manifest, err := readFixtureFile(root, manifestPath)
	if err != nil {
		return nil, err
	}
	var declaration fixtureManifest
	decoder := json.NewDecoder(bytes.NewReader(manifest))
	decoder.DisallowUnknownFields()
	decoder.UseNumber()
	if err := decoder.Decode(&declaration); err != nil {
		return nil, xerror.Wrapf("read fixture.json: %w", err)
	}
	if err := decoder.Decode(new(json.RawMessage)); !xerror.Is(err, io.EOF) {
		return nil, xerror.ValidationFailed().Detail("fixture.json must contain one object")
	}
	if declaration.Pipeline == manifestPath || declaration.Pipeline == "" {
		return nil, xerror.ValidationFailed().Detail("fixture.json must declare a pipeline file")
	}
	paths := append([]string{manifestPath, declaration.Pipeline}, declaration.Files...)
	slices.Sort(paths)
	contents := make(map[string][]byte, len(paths))
	files := make([]snapshotFile, 0, len(paths)+1)
	hash := sha256.New()
	// Hash the original inputs and their paths before inserting the branch into the spec.
	total := 0
	for _, path := range slices.Compact(paths) {
		data := manifest
		if path != manifestPath {
			data, err = readFixtureFile(root, path)
			if err != nil {
				return nil, err
			}
		}
		total += len(data)
		if total > 32<<20 {
			return nil, xerror.ValidationFailed().Detail("fixture exceeds 32 MiB")
		}
		contents[path] = data
		files = append(files, snapshotFile{fixtureDir + "/" + path, data})
		hash.Write([]byte(path))
		hash.Write([]byte{0})
		hash.Write(binary.BigEndian.AppendUint64(nil, uint64(len(data))))
		hash.Write(data)
	}

	pipeline, err := spec.Load(declaration.Pipeline, contents[declaration.Pipeline])
	if err != nil {
		return nil, err
	}
	branch := fmt.Sprintf("%s%x", snapshotPrefix, hash.Sum(nil))
	snapshot := &fixtureSnapshot{pipeline: pipeline, branch: branch, files: files, manifest: declaration}
	if err := snapshot.applyFiles(contents); err != nil {
		return nil, err
	}
	generated, err := json.Marshal(pipeline)
	if err != nil {
		return nil, err
	}
	snapshot.files = append(snapshot.files, snapshotFile{snapshotSpecPath, generated})
	return snapshot, nil
}

func (snapshot *fixtureSnapshot) applyFiles(contents map[string][]byte) error {
	if _, err := slug.New(snapshot.pipeline.Metadata.Slug.String()); err != nil {
		return xerror.Wrapf("invalid pipeline slug: %w", err)
	}
	steps := make(map[string]*spec.Step, len(snapshot.pipeline.Steps))
	refs := make(map[string]bool)
	for i := range snapshot.pipeline.Steps {
		step := &snapshot.pipeline.Steps[i]
		steps[step.Slug.String()] = step
		if step.Query != nil {
			refs[step.Query.DataSourceSlug.String()] = true
		}
		if step.Sink != nil {
			refs[step.Sink.DataSourceSlug.String()] = true
		}
	}
	for ref := range refs {
		if _, exists := snapshot.manifest.Bindings[ref]; !exists {
			return xerror.ValidationFailed().Detailf("declare a binding for data source ref %q", ref)
		}
	}
	for ref, target := range snapshot.manifest.Bindings {
		if _, err := slug.New(ref); err != nil || !refs[ref] {
			return xerror.ValidationFailed().Detailf("binding names an unknown data source ref %q", ref)
		}
		if _, err := slug.New(target); err != nil && target != bindGit && target != bindMySQL {
			return xerror.ValidationFailed().Detailf("invalid data source for binding %q", ref)
		}
	}
	for _, step := range snapshot.pipeline.Steps {
		if step.Query != nil && snapshot.manifest.Bindings[step.Query.DataSourceSlug.String()] == bindGit &&
			snapshot.manifest.GitReads[step.Slug.String()] == "" {
			return xerror.ValidationFailed().Detailf("step %q must declare its @git input in git_reads", step.Slug)
		}
		if step.Sink != nil && snapshot.manifest.Bindings[step.Sink.DataSourceSlug.String()] == bindGit {
			return xerror.ValidationFailed().Detailf("step %q must bind its Git sink to a separate Core data source", step.Slug)
		}
	}
	declaredFile := func(path string) ([]byte, bool) {
		data, exists := contents[path]
		return data, exists && path != manifestPath && path != snapshot.manifest.Pipeline
	}
	for name, path := range snapshot.manifest.GitReads {
		step := steps[name]
		if step == nil || step.Query == nil || step.Query.OperationType != "git" ||
			step.Query.OperationRef != "" || len(step.Query.OperationInline) == 0 ||
			snapshot.manifest.Bindings[step.Query.DataSourceSlug.String()] != bindGit {
			return xerror.ValidationFailed().Detailf("git_reads step %q must be an inline Git read bound to @git", name)
		}
		switch step.Query.OperationInline["operation"] {
		case nil, "", "read":
		default:
			return xerror.ValidationFailed().Detailf("git_reads step %q must read a file", name)
		}
		if _, exists := declaredFile(path); !exists {
			return xerror.ValidationFailed().Detailf("declare Git read file %q in files", path)
		}
		if strings.Contains(path, "{{") {
			return xerror.ValidationFailed().Detailf("Git read file %q must have a literal path", path)
		}
		step.Query.OperationInline["branch"] = snapshot.branch
		step.Query.OperationInline["path"] = fixtureDir + "/" + path
	}
	for name, path := range snapshot.manifest.TransformSQL {
		step := steps[name]
		data, exists := declaredFile(path)
		if step == nil || step.Transform == nil || !exists {
			return xerror.ValidationFailed().Detailf("transform_sql step %q must name a transform and a declared SQL file", name)
		}
		step.Transform.SQL = string(data)
	}
	if len(snapshot.manifest.MySQLQueries) > 0 && !snapshot.usesMySQL() {
		return xerror.ValidationFailed().Detail("mysql_queries requires an @mysql binding")
	}
	snapshot.mysqlSQL = make(map[string]string, len(snapshot.manifest.MySQLQueries))
	for name, path := range snapshot.manifest.MySQLQueries {
		data, exists := declaredFile(path)
		if _, err := slug.New(name); err != nil || !exists {
			return xerror.ValidationFailed().Detailf("mysql_queries entry %q must name a saved query slug and a declared SQL file", name)
		}
		snapshot.mysqlSQL[name] = string(data)
	}
	return nil
}

func (snapshot *fixtureSnapshot) usesMySQL() bool {
	for _, target := range snapshot.manifest.Bindings {
		if target == bindMySQL {
			return true
		}
	}
	return false
}

func readFixtureFile(root *os.Root, path string) ([]byte, error) {
	if !fs.ValidPath(path) || path == "." || strings.Contains(path, "\\") {
		return nil, xerror.Wrapf("invalid fixture path %q", path)
	}
	for _, part := range strings.Split(strings.ToLower(path), "/") {
		switch part {
		case ".git", ".gitattributes", ".gitignore", ".gitmodules":
			return nil, xerror.ValidationFailed().Detailf("Git control path %q cannot be a fixture file", path)
		}
	}
	file, err := root.OpenFile(path, os.O_RDONLY|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	defer func() { _ = file.Close() }()
	info, err := file.Stat()
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	if !info.Mode().IsRegular() {
		return nil, xerror.Wrapf("fixture path %q must be a regular file", path)
	}
	const limit = 8 << 20
	data, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	if len(data) > limit {
		return nil, xerror.Wrapf("fixture path %q exceeds 8 MiB", path)
	}
	return data, nil
}

func (snapshot *fixtureSnapshot) commit(ctx context.Context, dir string) (string, error) {
	git := func(args ...string) (string, error) {
		// #nosec G204 -- callers only pass fixed Git commands to build a snapshot.
		command := exec.CommandContext(ctx, "git", args...)
		command.Dir = dir
		command.Env = append(stripGitEnv(),
			"GIT_AUTHOR_DATE=2000-01-01T00:00:00Z", "GIT_COMMITTER_DATE=2000-01-01T00:00:00Z",
			"GIT_AUTHOR_NAME=Braidplane Fixture", "GIT_COMMITTER_NAME=Braidplane Fixture",
			"GIT_AUTHOR_EMAIL=fixture@example.test", "GIT_COMMITTER_EMAIL=fixture@example.test")
		return commandOutput(command)
	}
	if _, err := git("init", "--template=", "--object-format=sha1", "--initial-branch=main"); err != nil {
		return "", err
	}
	for _, file := range snapshot.files {
		path := filepath.Join(dir, file.path)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			return "", xerror.Unexpected().With(err)
		}
		if err := os.WriteFile(path, file.data, 0o600); err != nil {
			return "", xerror.Unexpected().With(err)
		}
	}
	if _, err := git("add", "--", fixtureDir, pipelineDir); err != nil {
		return "", err
	}
	if _, err := git("commit", "--no-gpg-sign", "-m", "Local pipeline fixture snapshot"); err != nil {
		return "", err
	}
	return git("rev-parse", "HEAD")
}

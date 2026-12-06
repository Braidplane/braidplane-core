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
	"strings"

	"golang.org/x/sys/unix"

	"github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

const (
	snapshotPrefix   = "fixture-"
	csvPath          = "fixture/input.csv"
	pipelineDir      = "pipelines"
	snapshotSpecPath = pipelineDir + "/fixture.pipeline.json"
)

type fixtureManifest struct {
	Pipeline string `json:"pipeline"`
	CSV      string `json:"csv"`
	SQL      string `json:"sql"`
}

type fixtureSnapshot struct {
	pipeline slug.Slug
	branch   string
	files    []snapshotFile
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
	manifest, err := readFixtureFile(root, "fixture.json")
	if err != nil {
		return nil, err
	}
	var paths fixtureManifest
	decoder := json.NewDecoder(bytes.NewReader(manifest))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&paths); err != nil {
		return nil, xerror.Wrapf("read fixture.json: %w", err)
	}
	if err := decoder.Decode(new(json.RawMessage)); !xerror.Is(err, io.EOF) {
		return nil, xerror.ValidationFailed().Detail("fixture.json must contain one object")
	}
	sourceExt := strings.ToLower(filepath.Ext(paths.Pipeline))
	if sourceExt != ".yaml" && sourceExt != ".yml" && sourceExt != ".json" ||
		strings.ToLower(filepath.Ext(paths.CSV)) != ".csv" || strings.ToLower(filepath.Ext(paths.SQL)) != ".sql" {
		return nil, xerror.ValidationFailed().Detail("declare one YAML or JSON pipeline, one CSV and one SQL file in fixture.json")
	}
	files := []snapshotFile{{"fixture/fixture.json", manifest}}
	for _, path := range []struct{ source, destination string }{
		{paths.Pipeline, "fixture/pipeline" + sourceExt},
		{paths.CSV, csvPath},
		{paths.SQL, "fixture/transform.sql"},
	} {
		data, err := readFixtureFile(root, path.source)
		if err != nil {
			return nil, err
		}
		files = append(files, snapshotFile{path.destination, data})
	}

	pipeline, err := spec.Load(paths.Pipeline, files[1].data)
	if err != nil {
		return nil, err
	}
	query, transform, _, err := fixtureSteps(pipeline)
	if err != nil {
		return nil, err
	}
	hash := sha256.New()
	// Keep the generated spec out of its own ref hash. Length framing preserves file boundaries.
	for _, file := range files {
		hash.Write([]byte(file.path))
		hash.Write([]byte{0})
		hash.Write(binary.BigEndian.AppendUint64(nil, uint64(len(file.data))))
		hash.Write(file.data)
	}
	branch := fmt.Sprintf("%s%x", snapshotPrefix, hash.Sum(nil))
	query.OperationInline["branch"] = branch
	query.OperationInline["path"] = csvPath
	transform.SQL = string(files[3].data)
	generated, err := json.Marshal(pipeline)
	if err != nil {
		return nil, err
	}
	files = append(files, snapshotFile{snapshotSpecPath, generated})
	return &fixtureSnapshot{pipeline.Metadata.Slug, branch, files}, nil
}

func readFixtureFile(root *os.Root, path string) ([]byte, error) {
	if !fs.ValidPath(path) || path == "." || strings.Contains(path, "\\") {
		return nil, xerror.Wrapf("invalid fixture path %q", path)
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

func fixtureSteps(pipeline *spec.Pipeline) (*spec.QueryRef, *spec.TransformSpec, *spec.SinkSpec, error) {
	steps := pipeline.Steps
	if len(steps) != 3 || steps[0].Kind != "query" || steps[1].Kind != "transform" || steps[2].Kind != "sink" ||
		steps[0].Query == nil || steps[1].Transform == nil || steps[2].Sink == nil {
		return nil, nil, nil, xerror.ValidationFailed().Detail("fixture pipeline requires a Git CSV query, SQL transform and MySQL sink in that order")
	}
	query, transform, sink := steps[0].Query, steps[1].Transform, steps[2].Sink
	for _, value := range []slug.Slug{pipeline.Metadata.Slug, query.DataSourceSlug, sink.DataSourceSlug} {
		if _, err := slug.New(value.String()); err != nil {
			return nil, nil, nil, xerror.Wrapf("invalid pipeline or binding slug: %w", err)
		}
	}
	if query.DataSourceSlug == sink.DataSourceSlug {
		return nil, nil, nil, xerror.ValidationFailed().Detail("fixture pipeline requires distinct Git and MySQL binding slugs")
	}
	if query.OperationType != "git" || query.OperationRef != "" || query.OperationInline["type"] != "git" ||
		query.OperationInline["operation"] != "read" || query.OperationInline["format"] != "csv" ||
		sink.OperationType != "sql" || sink.OperationRef != sinkQuery || len(sink.OperationInline) != 0 {
		return nil, nil, nil, xerror.Wrapf("use an inline Git CSV read and saved SQL sink %s", sinkQuery)
	}
	return query, transform, sink, nil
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
	if _, err := git("add", "--", "fixture", pipelineDir); err != nil {
		return "", err
	}
	if _, err := git("commit", "--no-gpg-sign", "-m", "Local pipeline fixture snapshot"); err != nil {
		return "", err
	}
	return git("rev-parse", "HEAD")
}

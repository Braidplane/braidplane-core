package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
)

func TestFixtureSnapshot(t *testing.T) {
	folder := copyExampleFixture(t)
	require.NoError(t, os.WriteFile(filepath.Join(folder, "unlisted.txt"), []byte("outside snapshot"), 0o600))
	first, err := loadSnapshot(folder)
	require.NoError(t, err)
	dir := t.TempDir()
	firstCommit, err := first.commit(t.Context(), dir)
	require.NoError(t, err)

	pipeline, err := spec.Load(snapshotSpecPath, first.files[len(first.files)-1].data)
	require.NoError(t, err)
	require.Equal(t, first.branch, pipeline.Steps[0].Query.OperationInline["branch"])
	require.Equal(t, csvPath, pipeline.Steps[0].Query.OperationInline["path"])
	require.Equal(t, "SELECT sku, UPPER(label) AS label FROM input\n", pipeline.Steps[1].Transform.SQL)
	tree := exec.CommandContext(t.Context(), "git", "-C", dir, "ls-tree", "-r", "--name-only", "HEAD")
	names, err := tree.Output()
	require.NoError(t, err)
	require.Equal(t, "fixture/fixture.json\nfixture/input.csv\nfixture/pipeline.yaml\nfixture/transform.sql\npipelines/fixture.pipeline.json\n", string(names))
	source, err := os.ReadFile(filepath.Join(folder, "pipeline.yaml"))
	require.NoError(t, err)
	require.Contains(t, string(source), "path: input.csv")
	require.NotContains(t, string(source), first.branch)

	second, err := loadSnapshot(folder)
	require.NoError(t, err)
	sameCommit, err := second.commit(t.Context(), t.TempDir())
	require.NoError(t, err)
	require.Equal(t, first.branch, second.branch)
	require.Equal(t, firstCommit, sameCommit)

	require.NoError(t, os.WriteFile(filepath.Join(folder, "input.csv"), []byte("sku,label\nALPHA,changed\n"), 0o600))
	changed, err := loadSnapshot(folder)
	require.NoError(t, err)
	require.NotEqual(t, first.branch, changed.branch)
	require.NoError(t, os.WriteFile(filepath.Join(folder, "transform.sql"), []byte("SELECT sku, label FROM input\n"), 0o600))
	changedSQL, err := loadSnapshot(folder)
	require.NoError(t, err)
	require.NotEqual(t, changed.branch, changedSQL.branch)
}

func TestFixtureRejectsEscapingFile(t *testing.T) {
	folder := copyExampleFixture(t)
	outside := filepath.Join(t.TempDir(), "outside.csv")
	require.NoError(t, os.WriteFile(outside, []byte("outside"), 0o600))
	require.NoError(t, os.Remove(filepath.Join(folder, "input.csv")))
	require.NoError(t, os.Symlink(outside, filepath.Join(folder, "input.csv")))
	_, err := loadSnapshot(folder)
	require.ErrorContains(t, err, "input.csv")
}

func copyExampleFixture(t *testing.T) string {
	t.Helper()
	folder := t.TempDir()
	for _, name := range []string{"fixture.json", "pipeline.yaml", "input.csv", "transform.sql"} {
		data, err := os.ReadFile(filepath.Join("..", "..", "examples", "pipelines", "local-fixture", name))
		require.NoError(t, err)
		// #nosec G703 -- name comes from the fixed fixture file list.
		require.NoError(t, os.WriteFile(filepath.Join(folder, name), data, 0o600))
	}
	return folder
}

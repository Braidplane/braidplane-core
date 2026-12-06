package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
)

func TestFixtureSnapshot(t *testing.T) {
	t.Setenv("GIT_DIR", filepath.Join(t.TempDir(), "unrelated"))
	config := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", config)
	require.NoError(t, os.Mkdir(filepath.Join(config, "git"), 0o700))
	writeFixtureTestFile(t, config, "git/attributes", "*.csv text eol=lf\n")
	writeFixtureTestFile(t, config, "git/ignore", "*.sql\n")
	folder := copyExampleFixture(t)
	csv := "sku,label\r\nALPHA,alpha\r\nBETA,beta\r\n"
	writeFixtureTestFile(t, folder, "input.csv", csv)
	require.NoError(t, os.WriteFile(filepath.Join(folder, "unlisted.txt"), []byte("outside snapshot"), 0o600))
	first, err := loadSnapshot(folder)
	require.NoError(t, err)
	dir := t.TempDir()
	firstCommit, err := first.commit(t.Context(), dir)
	require.NoError(t, err)

	pipeline, err := spec.Load(snapshotSpecPath, first.files[len(first.files)-1].data)
	require.NoError(t, err)
	require.Equal(t, first.branch, pipeline.Steps[0].Query.OperationInline["branch"])
	require.Equal(t, "fixture/input.csv", pipeline.Steps[0].Query.OperationInline["path"])
	require.Equal(t, "SELECT sku, UPPER(label) AS label FROM input\n", pipeline.Steps[1].Transform.SQL)
	tree := exec.CommandContext(t.Context(), "git", "-C", dir, "ls-tree", "-r", "--name-only", "HEAD")
	tree.Env = stripGitEnv()
	names, err := tree.Output()
	require.NoError(t, err)
	require.Equal(t, "fixture/fixture.json\nfixture/input.csv\nfixture/pipeline.yaml\nfixture/transform.sql\nfixture/upsert-products.sql\npipelines/fixture.pipeline.json\n", string(names))
	show := exec.CommandContext(t.Context(), "git", "-C", dir, "show", "HEAD:fixture/input.csv")
	show.Env = stripGitEnv()
	stored, err := show.Output()
	require.NoError(t, err)
	require.Equal(t, csv, string(stored))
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

func TestQueryOnlyFixture(t *testing.T) {
	folder := t.TempDir()
	manifest := `{
	  "pipeline": "read.yaml", "files": ["records.json", "other.txt"],
	  "git_reads": {"read": "records.json"}, "bindings": {"records": "@git"},
	  "run_input": {"limit": 9007199254740993}
	}`
	writeFixtureTestFile(t, folder, "fixture.json", manifest)
	writeFixtureTestFile(t, folder, "records.json", `[{"name":"synthetic"}]`)
	writeFixtureTestFile(t, folder, "other.txt", "declared support file")
	writeFixtureTestFile(t, folder, "read.yaml", `metadata:
  slug: query-only
  name: Query only
steps:
  - slug: read
    kind: query
    query:
      data_source_ref: records
      operation_type: git
      operation_inline:
        type: git
        format: json
`)
	snapshot, err := loadSnapshot(folder)
	require.NoError(t, err)
	require.Len(t, snapshot.pipeline.Steps, 1)
	require.False(t, snapshot.usesMySQL())
	require.Equal(t, "fixture/records.json", snapshot.pipeline.Steps[0].Query.OperationInline["path"])
	require.Equal(t, snapshot.branch, snapshot.pipeline.Steps[0].Query.OperationInline["branch"])
	require.Equal(t, json.Number("9007199254740993"), snapshot.manifest.RunInput["limit"])

	writeFixtureTestFile(t, folder, "fixture.json", strings.Replace(manifest, `"records.json", `, "", 1))
	_, err = loadSnapshot(folder)
	require.ErrorContains(t, err, "declare Git read file")

	writeFixtureTestFile(t, folder, "{{runtime.input.path}}.json", `[{"name":"synthetic"}]`)
	writeFixtureTestFile(t, folder, "fixture.json", strings.ReplaceAll(manifest, "records.json", "{{runtime.input.path}}.json"))
	_, err = loadSnapshot(folder)
	require.ErrorContains(t, err, "literal path")
}

func TestCommandOutputIgnoresSuccessfulStderr(t *testing.T) {
	command := exec.CommandContext(t.Context(), "sh", "-c", "printf stdout; printf warning >&2")
	output, err := commandOutput(command)
	require.NoError(t, err)
	require.Equal(t, "stdout", output)
}

func TestDeploymentReceiptChecksBindingRevisions(t *testing.T) {
	receipt := deploymentReceipt{Branch: "fixture-abc", Revision: 3, Bindings: map[string]string{"source": "first"}}
	require.True(t, receipt.matches(deploymentReceipt{Branch: receipt.Branch, Bindings: receipt.Bindings}, 3))
	require.False(t, receipt.matches(deploymentReceipt{Branch: receipt.Branch, Bindings: map[string]string{"source": "after-rebinding"}}, 3))
}

func TestFixtureWithoutDataSources(t *testing.T) {
	folder := t.TempDir()
	writeFixtureTestFile(t, folder, "fixture.json", `{"pipeline":"input.yaml"}`)
	writeFixtureTestFile(t, folder, "input.yaml", `metadata: {slug: input-only, name: Input only}
steps:
  - slug: input
    kind: input
    input:
      output_contract: {representation: json}
`)
	snapshot, err := loadSnapshot(folder)
	require.NoError(t, err)
	require.Empty(t, snapshot.manifest.Bindings)
	require.False(t, snapshot.usesMySQL())
}

func writeFixtureTestFile(t *testing.T, folder, filename, content string) {
	t.Helper()
	// #nosec G703 -- test callers use fixed filenames under t.TempDir.
	require.NoError(t, os.WriteFile(filepath.Join(folder, filename), []byte(content), 0o600))
}

func copyExampleFixture(t *testing.T) string {
	t.Helper()
	folder := t.TempDir()
	for _, name := range []string{"fixture.json", "pipeline.yaml", "input.csv", "transform.sql", "upsert-products.sql"} {
		data, err := os.ReadFile(filepath.Join("..", "..", "examples", "pipelines", "local-fixture", name))
		require.NoError(t, err)
		// #nosec G703 -- name comes from the fixed fixture file list.
		require.NoError(t, os.WriteFile(filepath.Join(folder, name), data, 0o600))
	}
	return folder
}

package ci_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestGoModuleCacheLifecycle(t *testing.T) {
	data, err := os.ReadFile("../.github/workflows/ci.yml")
	if err != nil {
		t.Fatal(err)
	}
	var workflow struct {
		Jobs map[string]struct {
			Steps []struct {
				ID   string         `yaml:"id"`
				If   string         `yaml:"if"`
				Name string         `yaml:"name"`
				Uses string         `yaml:"uses"`
				With map[string]any `yaml:"with"`
			} `yaml:"steps"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal(data, &workflow); err != nil {
		t.Fatal(err)
	}
	for _, job := range []string{"verify", "go-e2e", "browser"} {
		t.Run(job, func(t *testing.T) {
			steps := workflow.Jobs[job].Steps
			restore, workload, save := -1, -1, -1
			workloadNames := map[string]string{"verify": "Generate and run the selected verification check", "go-e2e": "Run every Go E2E package on disposable fixtures", "browser": "Run the selected runtime suite on disposable fixtures"}
			for i, step := range steps {
				switch {
				case step.ID == "go-modules":
					restore = i
					key, _ := step.With["key"].(string)
					if step.With["path"] != "~/go/pkg/mod" || !strings.Contains(key, "'go.mod', 'go.sum', 'tools/go.mod', 'tools/go.sum'") || strings.Contains(key, "github.sha") || !strings.Contains(step.If, "!inputs.cold_cache") {
						t.Fatal("module cache must be dependency-keyed and disabled for cold runs")
					}
				case step.Name == workloadNames[job]:
					workload = i
				case step.With["key"] == "${{ steps.go-modules.outputs.cache-primary-key }}":
					save = i
					if step.With["path"] != "~/go/pkg/mod" || !strings.Contains(step.If, "!inputs.cold_cache") || !strings.Contains(step.If, "!cancelled()") || !strings.Contains(step.If, "cache-hit != 'true'") {
						t.Fatal("module cache save must respect cold runs and save on failure")
					}
					if job == "go-e2e" && !strings.Contains(step.If, "matrix.shard == 0") {
						t.Fatal("only one e2e shard should save the module cache")
					}
				}
			}
			if restore < 0 || workload <= restore || save <= workload {
				t.Fatal("module cache must restore before the workload and save afterward")
			}
		})
	}
}

func TestGoBuildAndLintCacheWriters(t *testing.T) {
	data, err := os.ReadFile("../.github/workflows/ci.yml")
	if err != nil {
		t.Fatal(err)
	}
	var workflow struct {
		Jobs map[string]struct {
			Steps []struct {
				ID, If, Uses string
				With         map[string]any
			}
		}
	}
	if err := yaml.Unmarshal(data, &workflow); err != nil {
		t.Fatal(err)
	}
	writers := map[string]int{}
	for name, job := range workflow.Jobs {
		for _, step := range job.Steps {
			if step.ID == "cache-1" && (name == "verify" || name == "go-e2e" || name == "browser") {
				if !strings.HasPrefix(step.Uses, "actions/cache/restore@") || !strings.Contains(step.If, "!inputs.cold_cache") || step.With["restore-keys"] == nil {
					t.Fatalf("%s must retain warm restores and a cold-cache bypass", name)
				}
			}
			if !strings.HasPrefix(step.Uses, "actions/cache/save@") {
				continue
			}
			path := fmt.Sprint(step.With["path"])
			if !strings.Contains(path, "~/.cache/braidplane/go\n") && path != "~/.cache/braidplane/golangci-lint" {
				continue
			}
			if name != "verify" || !strings.Contains(step.If, "github.ref == 'refs/heads/main'") ||
				!strings.Contains(step.If, "!inputs.cold_cache") || !strings.Contains(step.If, "!cancelled()") || !strings.Contains(step.If, "cache-hit != 'true'") {
				t.Fatalf("%s: build/lint caches must have one main writer respecting cold, canceled and exact-hit runs", name)
			}
			check := "test"
			if path == "~/.cache/braidplane/golangci-lint" {
				check = "lint"
			}
			if !strings.Contains(step.If, "matrix.check == '"+check+"'") {
				t.Fatalf("%s cache must have only the %s matrix writer", path, check)
			}
			writers[fmt.Sprint(step.With["key"])]++
		}
	}
	if !reflect.DeepEqual(writers, map[string]int{"${{ steps.cache-1.outputs.cache-primary-key }}": 1, "${{ steps.lint-cache.outputs.cache-primary-key }}": 1}) {
		t.Fatalf("expected one Go build writer and one lint writer: %v", writers)
	}
}

func TestRuntimeAndContainerCoverage(t *testing.T) {
	data, err := os.ReadFile("../.github/workflows/ci.yml")
	if err != nil {
		t.Fatal(err)
	}
	var workflow struct {
		Jobs map[string]struct {
			Name     string
			Needs    []string
			If       any
			Strategy struct{ Matrix map[string][]string }
			Env      map[string]string
			Steps    []struct {
				Name, Run       string
				Uses            string
				If              any
				ContinueOnError bool `yaml:"continue-on-error"`
				With            map[string]any
			}
		}
	}
	if err := yaml.Unmarshal(data, &workflow); err != nil {
		t.Fatal(err)
	}
	verify := workflow.Jobs["verify"]
	if !reflect.DeepEqual(verify.Strategy.Matrix["check"], []string{"lint", "test"}) || verify.Env["VERIFY_CHECK"] != "${{ matrix.check }}" {
		t.Fatal("verification must split lint and tests with separate matrix results")
	}
	workload := false
	for _, step := range verify.Steps {
		if step.Name == "Generate and run the selected verification check" {
			workload = true
			if step.If != nil || step.ContinueOnError || !strings.Contains(step.Run, `task migrate-run generate build-css "$VERIFY_CHECK"`) ||
				!strings.Contains(step.Run, `if [ "$VERIFY_CHECK" = test ]; then`) || !strings.Contains(step.Run, "task build-go") || strings.Contains(step.Run, "task ci") {
				t.Fatal("each check must generate, run its selected task and retain executable builds in the test job")
			}
		}
	}
	if !workload {
		t.Fatal("verification workload is missing")
	}
	runtime := workflow.Jobs["browser"]
	if runtime.Name != "${{ matrix.suite }}" || !reflect.DeepEqual(runtime.Strategy.Matrix["suite"], []string{"browser", "bruno"}) {
		t.Fatal("browser and Bruno must run as independent required jobs")
	}
	for _, name := range []string{"go-e2e", "browser"} {
		job := workflow.Jobs[name]
		if !reflect.DeepEqual(job.Needs, []string{"verify"}) || job.If != nil {
			t.Fatalf("%s must wait for successful verify before starting runtime checks", name)
		}
	}
	for _, name := range []string{"docs", "containers"} {
		if len(workflow.Jobs[name].Needs) != 0 {
			t.Fatalf("%s must remain independent of verify", name)
		}
	}
	builders, targets := 0, []string{}
	for _, step := range workflow.Jobs["containers"].Steps {
		if strings.HasPrefix(step.Uses, "docker/setup-buildx-action@") {
			builders++
		}
		if strings.HasPrefix(step.Uses, "docker/build-push-action@") {
			if builders != 1 || step.If != nil || step.ContinueOnError || step.With["load"] != true || step.With["push"] != nil {
				t.Fatal("all image targets must build locally on one shared builder without skipped failures")
			}
			targets = append(targets, fmt.Sprint(step.With["target"]))
		}
	}
	if builders != 1 || !reflect.DeepEqual(targets, []string{"backend", "frontend", "migrate", "cli"}) {
		t.Fatal("every image target must build using the same builder")
	}
	if !reflect.DeepEqual(workflow.Jobs["community-gate"].Needs, []string{"verify", "go-e2e", "docs", "browser", "containers"}) {
		t.Fatal("the required gate must include both runtime matrix results and every container build")
	}
}

func TestCommunityConcurrency(t *testing.T) {
	data, err := os.ReadFile("../.github/workflows/ci.yml")
	if err != nil {
		t.Fatal(err)
	}
	var workflow struct {
		Concurrency map[string]any `yaml:"concurrency"`
	}
	if err := yaml.Unmarshal(data, &workflow); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"group":              "community-${{ github.workflow }}-${{ github.event_name }}-${{ github.event.pull_request.number || github.ref }}",
		"cancel-in-progress": "${{ github.event_name == 'pull_request' }}",
	}
	if !reflect.DeepEqual(workflow.Concurrency, want) {
		t.Fatalf("PRs should cancel stale runs; running main and dispatch should finish: %v", workflow.Concurrency)
	}
}

func TestReleaseSigningCredentialLifecycle(t *testing.T) {
	data, err := os.ReadFile("../.github/workflows/core-release.yml")
	if err != nil {
		t.Fatal(err)
	}
	var workflow struct {
		Jobs map[string]struct {
			Steps []struct{ Name, Run, If string }
		}
	}
	if err := yaml.Unmarshal(data, &workflow); err != nil {
		t.Fatal(err)
	}
	steps := map[string]string{}
	for _, step := range workflow.Jobs["publish"].Steps {
		steps[step.Name] = step.Run
		if step.Name == "Remove signing credentials" && step.If != "${{ always() && steps.prepare_paths.outcome == 'success' }}" {
			t.Fatal("signing credentials must be removed after failure")
		}
	}
	t.Run("Docker and pinned attestation resolver share credentials", func(t *testing.T) {
		dir := t.TempDir()
		envFile := filepath.Join(dir, "env")
		cmd := exec.CommandContext(t.Context(), "bash", "-e", "-c", steps["Set temporary paths"])
		cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME"), "RUNNER_TEMP=" + dir, "GITHUB_ENV=" + envFile}
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("prepare paths: %v: %s", err, output)
		}
		contents, err := os.ReadFile(envFile)
		if err != nil {
			t.Fatal(err)
		}
		home, err := os.UserHomeDir()
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(contents), "DOCKER_CONFIG="+filepath.Join(home, ".docker")+"\n") {
			t.Fatal("pinned actions/attest resolves credentials only from the default Docker config")
		}
		if strings.TrimSpace(steps["Remove signing credentials"]) != "docker logout ghcr.io" {
			t.Fatal("cleanup must remove GHCR credentials while preserving other registry entries")
		}
	})
	for _, allSigned := range []bool{false, true} {
		t.Run(fmt.Sprintf("missing bundle, all signed=%t", allSigned), func(t *testing.T) {
			dir := t.TempDir()
			available := filepath.Join(dir, "available.json")
			payload := []byte(`{"synthetic":true}`)
			if err := os.WriteFile(available, payload, 0o600); err != nil {
				t.Fatal(err)
			}
			cmd := exec.CommandContext(t.Context(), "bash", "-e", "-c", steps["Retain signature bundles"])
			cmd.Env = []string{
				"PATH=" + os.Getenv("PATH"), "RELEASE_OUTPUT=" + dir,
				fmt.Sprintf("ALL_SIGNED=%t", allSigned), "BACKEND_PROVENANCE=" + filepath.Join(dir, "missing.json"), "BACKEND_SBOM=" + available,
			}
			output, err := cmd.CombinedOutput()
			if allSigned {
				if err == nil {
					t.Fatal("a claimed complete signature set must reject a missing file")
				}
				return
			}
			if err != nil {
				t.Fatalf("retain partial evidence: %v: %s", err, output)
			}
			retained, err := os.ReadFile(filepath.Join(dir, "signatures/BACKEND_SBOM.sigstore.json"))
			if err != nil || string(retained) != string(payload) {
				t.Fatalf("available bundle was not retained: %v", err)
			}
		})
	}
}

// This is a regression contract, not a sandbox for candidate-controlled scripts.
func TestCommunityWorkflowTrustBoundary(t *testing.T) {
	files := map[string]string{}
	for _, pattern := range []string{"../.github/workflows/*", "../.github/actions/*/action.yml"} {
		paths, err := filepath.Glob(pattern)
		if err != nil {
			t.Fatal(err)
		}
		for _, path := range paths {
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			files[filepath.ToSlash(strings.TrimPrefix(path, "../"))] = string(data)
		}
	}
	if err := communityBoundary(files); err != nil {
		t.Fatal(err)
	}

	for _, change := range []struct{ name, path, from, to string }{
		{"pages PR upload", ".github/workflows/docs-pages.yml", "github.event_name == 'push'", "true"},
		{"pages disabled guard", ".github/workflows/docs-pages.yml", "vars.CORE_PAGES_ENABLED == 'true'", "true"},
		{"pages validation bypass", ".github/workflows/docs-pages.yml", "needs: build", "needs: []"},
		{"pages build write", ".github/workflows/docs-pages.yml", "contents: read", "contents: write"},
		{"pages deployment checkout", ".github/workflows/docs-pages.yml", "actions/deploy-pages@", "actions/checkout@"},
		{"privileged event", ".github/workflows/ci.yml", "  pull_request:", "  pull_request_target:"},
		{"labels privileged event", ".github/workflows/release-labels.yml", "  pull_request:", "  pull_request_target:"},
		{"labels missing removal event", ".github/workflows/release-labels.yml", ", unlabeled", ""},
		{"labels write token", ".github/workflows/release-labels.yml", "pull-requests: read", "pull-requests: write"},
		{"labels persistent runner", ".github/workflows/release-labels.yml", "runs-on: ubuntu-24.04", "runs-on: self-hosted"},
		{"labels ignored failure", ".github/workflows/release-labels.yml", "    timeout-minutes: 2", "    continue-on-error: true\n    timeout-minutes: 2"},
		{"persistent runner", ".github/workflows/ci.yml", "runs-on: ubuntu-24.04", "runs-on: [self-hosted, braidplane-ci]"},
		{"job write token", ".github/workflows/ci.yml", "    timeout-minutes: 30", "    permissions: {contents: write}\n    timeout-minutes: 30"},
		{"OIDC token", ".github/workflows/ci.yml", "  contents: read", "  contents: read\n  id-token: write"},
		{"persisted checkout", ".github/workflows/ci.yml", "persist-credentials: false", "persist-credentials: true"},
		{"alternate checkout", ".github/workflows/ci.yml", "persist-credentials: false", "persist-credentials: false\n          ref: main"},
		{"deployment environment", ".github/workflows/ci.yml", "    timeout-minutes: 30", "    environment: production\n    timeout-minutes: 30"},
		{"release secret", ".github/workflows/ci.yml", "      GOWORK: 'off'", "      TOKEN: ${{ secrets.RELEASE_TOKEN }}\n      GOWORK: 'off'"},
		{"coverage from PR", ".github/workflows/coverage.yml", "github.event.workflow_run.event == 'push'", "true"},
		{"coverage on failed run", ".github/workflows/coverage.yml", "github.event.workflow_run.conclusion == 'success'", "true"},
		{"coverage wrong run", ".github/workflows/coverage.yml", "github.event.workflow_run.id", "github.run_id"},
		{"coverage incomplete", ".github/workflows/coverage.yml", "unit,0,1,2,3,4", "unit,0,1,2,3"},
		{"coverage arbitrary artifact", ".github/workflows/ci.yml", "runner.temp }}/coverage.out", "runner.temp }}/**"},
		{"artifact upload", ".github/workflows/ci.yml", "actions/cache/save@", "actions/upload-artifact@"},
		{"release cache", ".github/workflows/ci.yml", "key: community-go-", "key: release-go-"},
		{"cached home", ".github/workflows/ci.yml", "~/go/pkg/mod", "~/"},
		{"image publication", ".github/workflows/ci.yml", "          load: true", "          push: true\n          load: true"},
		{"release build cache", ".github/workflows/ci.yml", "scope=community-", "scope=release-"},
		{"composite secret", ".github/actions/cache-fixture-images/action.yml", "        CACHE_ENABLED:", "        TOKEN: ${{ secrets.RELEASE_TOKEN }}\n        CACHE_ENABLED:"},
		{"composite release cache", ".github/actions/cache-fixture-images/action.yml", "key: community-fixture-", "key: release-fixture-"},
		{"release missing source history", ".github/workflows/core-release.yml", "          fetch-depth: 0\n", "          fetch-depth: 1\n"},
		{"release lossy queue", ".github/workflows/core-release.yml", "queue: max", "queue: single"},
		{"planner lossy queue", ".github/workflows/core-release-plan.yml", "queue: max", "queue: single"},
		{"promotion lossy queue", ".github/workflows/core-release-promote.yml", "queue: max", "queue: single"},
		{"promotion automatic trigger", ".github/workflows/core-release-promote.yml", "  workflow_dispatch:", "  push:\n  workflow_dispatch:"},
		{"promotion signing authority", ".github/workflows/core-release-promote.yml", "      packages: read", "      packages: read\n      id-token: write"},
		{"promotion unavailable job context", ".github/workflows/core-release-promote.yml", "    env:\n      GH_TOKEN: ${{ github.token }}", "    env:\n      DOCKER_CONFIG: ${{ runner.temp }}/core-promotion-docker\n      GH_TOKEN: ${{ github.token }}"},
		{"promotion no environment", ".github/workflows/core-release-promote.yml", "    environment: core-release", "    environment: unprotected"},
		{"promotion skipped verification", ".github/workflows/core-release-promote.yml", "      - name: Verify RC and publish stable release\n", "      - name: Verify RC and publish stable release\n        if: false\n"},
		{"release plan fork event", ".github/workflows/core-release-plan.yml", "  workflow_run:", "  pull_request_target:\n  workflow_run:"},
		{"release plan untrusted CI", ".github/workflows/core-release-plan.yml", "github.event.workflow_run.event == 'push'", "true"},
		{"release plan requires tip", ".github/workflows/core-release-plan.yml", "github.event.workflow_run.conclusion == 'success'", "github.event.workflow_run.conclusion == 'success' && github.event.workflow_run.head_sha == github.sha"},
		{"release plan source write", ".github/workflows/core-release-plan.yml", "    permissions:\n      contents: read", "    permissions:\n      contents: write"},
		{"release plan credential", ".github/workflows/core-release-plan.yml", "persist-credentials: false", "persist-credentials: true"},
		{"release plan candidate checkout", ".github/workflows/core-release-plan.yml", "fetch-depth: 0", "fetch-depth: 0\n          ref: ${{ github.event.pull_request.head.sha }}"},
		{"release plan signing", ".github/workflows/core-release-plan.yml", "      actions: write", "      actions: write\n      id-token: write"},
		{"release plan package access", ".github/workflows/core-release-plan.yml", "      actions: write", "      actions: write\n      packages: write"},
		{"release plan cache", ".github/workflows/core-release-plan.yml", "    steps:", "    steps:\n      - uses: actions/cache/restore@55cc8345863c7cc4c66a329aec7e433d2d1c52a9"},
		{"release metadata missing token", ".github/workflows/core-release.yml", "        id: candidate\n        env:\n          GH_TOKEN: ${{ github.token }}\n", "        id: candidate\n        env:\n"},
		{"release empty approval", ".github/workflows/core-release.yml", "needs.prepare.outputs.approval_sha256 != '' && ", ""},
		{"release no-candidate upload", ".github/workflows/core-release.yml", "        if: ${{ steps.candidate.outputs.ready == 'true' }}", "        if: always()"},
		{"release verification skipped", ".github/workflows/core-release.yml", "      - name: Verify every subject and complete release identity\n", "      - name: Verify every subject and complete release identity\n        if: false\n"},
		{"release reservation ignored", ".github/workflows/core-release.yml", "      - name: Reserve immutable release identity\n", "      - name: Reserve immutable release identity\n        continue-on-error: true\n"},
		{"release push trigger", ".github/workflows/core-release.yml", "  workflow_dispatch:", "  push:\n  workflow_dispatch:"},
		{"release missing environment", ".github/workflows/core-release.yml", "    environment: core-release", "    environment: unprotected"},
		{"release unguarded", ".github/workflows/core-release.yml", "vars.CORE_RELEASE_PUBLICATION_ENABLED == 'true'", "true"},
		{"preparation unguarded", ".github/workflows/core-release.yml", "vars.CORE_RELEASE_PREPARATION_ENABLED == 'true'", "true"},
		{"preparation write token", ".github/workflows/core-release.yml", "permissions:\n      contents: read", "permissions:\n      contents: write"},
		{"preparation missing CI admission", ".github/workflows/core-release.yml", "name: Admit successful main CI", "name: Skip CI admission"},
		{"preparation skipped CI admission", ".github/workflows/core-release.yml", "      - name: Admit successful main CI\n", "      - name: Admit successful main CI\n        if: false\n"},
		{"preparation ignored CI failure", ".github/workflows/core-release.yml", "      - name: Admit successful main CI\n", "      - name: Admit successful main CI\n        continue-on-error: true\n"},
		{"preparation build after failure", ".github/workflows/core-release.yml", "      - name: Prepare candidate OCI archives\n", "      - name: Prepare candidate OCI archives\n        if: always()\n"},
		{"release unconditional", ".github/workflows/core-release.yml", "github.event.repository.visibility == 'public' && vars.CORE_RELEASE_PUBLICATION_ENABLED == 'true'", "true"},
		{"release checkout credential", ".github/workflows/core-release.yml", "persist-credentials: false", "persist-credentials: true"},
		{"release wrong attestation", ".github/workflows/core-release.yml", "sboms/backend.spdx.json", "sboms/frontend.spdx.json"},
		{"release foreign artifact", ".github/workflows/core-release.yml", "name: core-release-candidate\n          path: ${{ runner.temp }}/core-release-candidate\n", "name: other-candidate\n          path: ${{ runner.temp }}/core-release-candidate\n"},
	} {
		t.Run(change.name, func(t *testing.T) {
			mutated := map[string]string{}
			for path, source := range files {
				mutated[path] = source
			}
			if !strings.Contains(mutated[change.path], change.from) {
				t.Fatalf("mutation no longer applies: %q", change.from)
			}
			mutated[change.path] = strings.Replace(mutated[change.path], change.from, change.to, 1)
			if err := communityBoundary(mutated); err == nil {
				t.Fatal("unsafe workflow change was accepted")
			}
		})
	}
	t.Run("preparation before CI admission", func(t *testing.T) {
		var release map[string]any
		if err := yaml.Unmarshal([]byte(files[".github/workflows/core-release.yml"]), &release); err != nil {
			t.Fatal(err)
		}
		steps := release["jobs"].(map[string]any)["prepare"].(map[string]any)["steps"].([]any)
		if steps[1].(map[string]any)["name"] != "Admit successful main CI" || steps[2].(map[string]any)["name"] != "Prepare candidate OCI archives" {
			t.Fatal("update the mutation for the reviewed preparation sequence")
		}
		steps[1], steps[2] = steps[2], steps[1]
		if err := releaseBoundary(release); err == nil {
			t.Fatal("candidate build before CI admission was accepted")
		}
	})
}

func communityBoundary(files map[string]string) error {
	allowedFiles := map[string]bool{
		".github/workflows/docs-pages.yml":                 true,
		".github/workflows/ci.yml":                         true,
		".github/workflows/coverage.yml":                   true,
		".github/workflows/core-release.yml":               true,
		".github/workflows/core-release-plan.yml":          true,
		".github/workflows/core-release-promote.yml":       true,
		".github/workflows/release-labels.yml":             true,
		".github/actions/cache-fixture-images/action.yml":  true,
		".github/actions/prepare-hosted-runner/action.yml": true,
	}
	if len(files) != len(allowedFiles) {
		return fmt.Errorf("workflow/action inventory changed; review its trust allocation")
	}
	for path, source := range files {
		if !allowedFiles[path] {
			return fmt.Errorf("unreviewed workflow/action: %s", path)
		}
		var document map[string]any
		if err := yaml.Unmarshal([]byte(source), &document); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		if path == ".github/workflows/coverage.yml" {
			if err := coverageBoundary(document); err != nil {
				return err
			}
			continue
		}
		if path == ".github/workflows/docs-pages.yml" {
			if err := pagesBoundary(document); err != nil {
				return fmt.Errorf("%s: %w", path, err)
			}
			continue
		}
		if path == ".github/workflows/release-labels.yml" {
			if err := releaseLabelsBoundary(document); err != nil {
				return fmt.Errorf("%s: %w", path, err)
			}
			continue
		}
		if path == ".github/workflows/core-release-plan.yml" {
			if err := releasePlanBoundary(document); err != nil {
				return fmt.Errorf("%s: %w", path, err)
			}
			continue
		}
		if path == ".github/workflows/core-release.yml" {
			if err := releaseBoundary(document); err != nil {
				return fmt.Errorf("%s: %w", path, err)
			}
			continue
		}
		if path == ".github/workflows/core-release-promote.yml" {
			if err := promotionBoundary(document); err != nil {
				return fmt.Errorf("%s: %w", path, err)
			}
			continue
		}
		if path == ".github/workflows/ci.yml" {
			events, ok := document["on"].(map[string]any)
			_, pullRequest := events["pull_request"]
			_, dispatch := events["workflow_dispatch"]
			if !ok || len(events) != 3 || !pullRequest || !dispatch || !reflect.DeepEqual(events["push"], map[string]any{"branches": []any{"main"}}) {
				return fmt.Errorf("community execution is limited to pull_request, main push and manual dispatch")
			}
			if !reflect.DeepEqual(document["permissions"], map[string]any{"contents": "read"}) {
				return fmt.Errorf("community events and default read-only token must remain explicit")
			}
			jobs, ok := document["jobs"].(map[string]any)
			if !ok || len(jobs) == 0 {
				return fmt.Errorf("missing community jobs")
			}
			for name, value := range jobs {
				job, ok := value.(map[string]any)
				if !ok || job["runs-on"] != "ubuntu-24.04" || job["uses"] != nil || job["environment"] != nil {
					return fmt.Errorf("%s must run directly on a disposable hosted VM without deployment environment", name)
				}
			}
		}
		if err := checkCommunityNode(document); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
	}
	return nil
}

func coverageArtifact(step map[string]any) error {
	const main = "github.event_name == 'push' && github.ref == 'refs/heads/main' && github.repository == 'Braidplane/braidplane-core'"
	for name, extra := range map[string]string{"unit": "matrix.check == 'test' && ", "${{ matrix.shard }}": ""} {
		if reflect.DeepEqual(step, map[string]any{
			"name": "Retain Go coverage", "uses": "actions/upload-artifact@cf430e030ddbb5b0abf93d22962f4752f3646cd9",
			"if": "${{ " + extra + main + " }}",
			"with": map[string]any{
				"name": "go-coverage-" + name, "path": "${{ runner.temp }}/coverage.out",
				"if-no-files-found": "error", "retention-days": 1, "overwrite": true,
			},
		}) {
			return nil
		}
	}
	return fmt.Errorf("only main-push Go coverage profiles may be retained")
}

func coverageBoundary(document map[string]any) error {
	type node = map[string]any
	const sha = "${{ github.event.workflow_run.head_sha }}"
	if len(document) != 4 || !reflect.DeepEqual(document["permissions"], node{}) ||
		!reflect.DeepEqual(document["on"], node{"workflow_run": node{
			"workflows": []any{"Community core"}, "branches": []any{"main"}, "types": []any{"completed"},
		}}) {
		return fmt.Errorf("coverage must follow main CI with no default permissions")
	}
	if !reflect.DeepEqual(document["jobs"], node{"publish": node{
		"if":      "${{ github.repository == 'Braidplane/braidplane-core' && github.event.workflow_run.head_repository.full_name == github.repository && github.event.workflow_run.event == 'push' && github.event.workflow_run.conclusion == 'success' }}",
		"runs-on": "ubuntu-24.04", "timeout-minutes": 10,
		"permissions": node{"contents": "read", "actions": "read", "id-token": "write"},
		"steps": []any{
			node{"uses": "actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1", "with": node{"ref": sha, "persist-credentials": false}},
			node{"uses": "actions/download-artifact@9000827ccba6bdab643e8b6fd33ac0654aef8333", "with": node{
				"github-token": "${{ github.token }}", "run-id": "${{ github.event.workflow_run.id }}",
				"pattern": "go-coverage-*", "path": "${{ runner.temp }}/profiles",
			}},
			node{"name": "Require unit coverage and all five E2E shards", "run": `python3 scripts/go_coverage.py coverage.out "$RUNNER_TEMP"/profiles/go-coverage-{unit,0,1,2,3,4}/coverage.out`},
			node{"uses": "codecov/codecov-action@303a32d7a59b442fa8d48b6a1cc6825c09c847a5", "with": node{
				"use_oidc": true, "version": "v11.3.2", "override_commit": sha, "override_branch": "main",
				"files": "coverage.out", "disable_search": true, "plugins": "noop", "fail_ci_if_error": true,
			}},
		},
	}}) {
		return fmt.Errorf("only successful Core main CI may publish its combined Go profile via OIDC")
	}
	return nil
}

func pagesBoundary(document map[string]any) error {
	type node = map[string]any
	const publish = "${{ github.event_name == 'push' && github.ref == 'refs/heads/main' && github.repository == 'Braidplane/braidplane-core' && vars.CORE_PAGES_ENABLED == 'true' }}"
	if !reflect.DeepEqual(document["on"], node{"pull_request": nil, "push": node{"branches": []any{"main"}}}) ||
		!reflect.DeepEqual(document["permissions"], node{"contents": "read"}) ||
		!reflect.DeepEqual(document["concurrency"], node{"group": "core-pages-${{ github.ref }}", "cancel-in-progress": false}) || len(document) != 5 {
		return fmt.Errorf("Pages requires read-only validation on PRs and main pushes")
	}
	jobs, _ := document["jobs"].(node)
	if len(jobs) != 2 || !reflect.DeepEqual(jobs["build"], node{
		"runs-on": "ubuntu-24.04", "timeout-minutes": 15,
		"steps": []any{
			node{"uses": "actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1", "with": node{"persist-credentials": false}},
			node{"run": "bash scripts/docs-check.sh --pages"},
			node{"if": publish, "uses": "actions/upload-pages-artifact@fc324d3547104276b827a68afc52ff2a11cc49c9", "with": node{"path": "out/pages/braidplane-core"}},
		},
	}) {
		return fmt.Errorf("Pages must validate before uploading only the trusted project site")
	}
	if !reflect.DeepEqual(jobs["deploy"], node{
		"needs": "build", "if": publish, "runs-on": "ubuntu-24.04", "timeout-minutes": 10,
		"permissions": node{"pages": "write", "id-token": "write"},
		"environment": node{"name": "github-pages", "url": "${{ steps.deployment.outputs.page_url }}"},
		"steps":       []any{node{"id": "deployment", "uses": "actions/deploy-pages@368f82528645a54fb793d4d04e342629a3f51346"}},
	}) {
		return fmt.Errorf("only the gated Pages deployment may receive write and OIDC permissions")
	}
	return nil
}

func releaseLabelsBoundary(document map[string]any) error {
	if !reflect.DeepEqual(document["on"], map[string]any{"pull_request": map[string]any{
		"types": []any{"opened", "reopened", "synchronize", "labeled", "unlabeled"},
	}}) || !reflect.DeepEqual(document["permissions"], map[string]any{"contents": "read", "pull-requests": "read"}) {
		return fmt.Errorf("release labels must use PR events and read-only contents/PR access")
	}
	jobs, _ := document["jobs"].(map[string]any)
	job, _ := jobs["release-labels"].(map[string]any)
	if len(jobs) != 1 || job["name"] != "Release labels" || job["runs-on"] != "ubuntu-24.04" ||
		job["timeout-minutes"] != 2 || job["if"] != nil || job["continue-on-error"] != nil ||
		job["uses"] != nil || job["environment"] != nil || job["permissions"] != nil {
		return fmt.Errorf("release labels must run as one required hosted check without deployment access")
	}
	// Only this workflow may read PR metadata in addition to repository contents.
	for key, value := range document {
		if key == "permissions" {
			continue
		}
		if err := checkCommunityNode(value); err != nil {
			return err
		}
	}
	return nil
}

func TestReleaseLabelsCheck(t *testing.T) {
	data, err := os.ReadFile("../.github/workflows/release-labels.yml")
	if err != nil {
		t.Fatal(err)
	}
	var workflow struct {
		Jobs map[string]struct{ Steps []struct{ Run, Shell string } }
	}
	if err := yaml.Unmarshal(data, &workflow); err != nil {
		t.Fatal(err)
	}
	steps := workflow.Jobs["release-labels"].Steps
	if len(steps) != 2 || steps[1].Run == "" || steps[1].Shell != "bash" {
		t.Fatal("expected checkout followed by label validation with bash pipefail")
	}
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "gh"), []byte("#!/bin/sh\nprintf '%s' \"$SYNTHETIC_PR\"\nexit \"$SYNTHETIC_API_EXIT\"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, labels      string
		apiFailure, valid bool
	}{
		{"patch", `["release:patch"]`, false, true},
		{"minor", `["release:minor", "enhancement"]`, false, true},
		{"breaking", `["release:breaking"]`, false, true},
		{"none", `["release:none"]`, false, true},
		{"security", `["release:patch", "release:security"]`, false, true},
		{"missing", `[]`, false, false},
		{"conflicting", `["release:patch", "release:minor"]`, false, false},
		{"unknown", `["release:patch", "release:major"]`, false, false},
		{"security only", `["release:security"]`, false, false},
		{"security none", `["release:none", "release:security"]`, false, false},
		{"API failure", `["release:patch"]`, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Execute the workflow command with synthetic metadata and no network.
			var labels []string
			if err := yaml.Unmarshal([]byte(tc.labels), &labels); err != nil {
				t.Fatal(err)
			}
			objects := make([]string, len(labels))
			for i, label := range labels {
				objects[i] = fmt.Sprintf(`{"name":%q}`, label)
			}
			payload := fmt.Sprintf(`{"number":1,"title":"Synthetic fix","labels":[%s]}`, strings.Join(objects, ","))
			cmd := exec.CommandContext(t.Context(), "bash", "-eo", "pipefail", "-c", steps[1].Run)
			cmd.Dir = ".."
			exit := "0"
			if tc.apiFailure {
				exit = "1"
			}
			cmd.Env = append(os.Environ(), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"),
				"GITHUB_REPOSITORY=synthetic/core", "PR_NUMBER=1", "GH_TOKEN=synthetic",
				"SYNTHETIC_PR="+payload, "SYNTHETIC_API_EXIT="+exit)
			output, err := cmd.CombinedOutput()
			if (err == nil) != tc.valid {
				t.Fatalf("valid=%v, error=%v: %s", tc.valid, err, output)
			}
		})
	}
}

// Automatic preparation may dispatch candidates only after exact main CI;
// it must never execute a contribution checkout or acquire signing authority.
func releasePlanBoundary(document map[string]any) error {
	if !reflect.DeepEqual(document["on"], map[string]any{"workflow_run": map[string]any{"workflows": []any{"Community core"}, "types": []any{"completed"}}}) ||
		!reflect.DeepEqual(document["permissions"], map[string]any{"contents": "read"}) ||
		!reflect.DeepEqual(document["concurrency"], map[string]any{"group": "core-release-plan", "cancel-in-progress": false, "queue": "max"}) {
		return fmt.Errorf("candidate automation requires serialized main CI completion events")
	}
	jobs, ok := document["jobs"].(map[string]any)
	if !ok || len(jobs) != 1 {
		return fmt.Errorf("release preparation job inventory changed")
	}
	job, ok := jobs["prepare-plan"].(map[string]any)
	expected := map[string]any{
		"if":      "${{ github.ref == 'refs/heads/main' && github.event.repository.visibility == 'public' && github.event.workflow_run.event == 'push' && github.event.workflow_run.head_branch == 'main' && github.event.workflow_run.head_repository.full_name == github.repository && github.event.workflow_run.conclusion == 'success' && vars.CORE_RELEASE_PREPARATION_ENABLED == 'true' }}",
		"runs-on": "ubuntu-24.04", "timeout-minutes": 10,
		"permissions": map[string]any{"contents": "read", "pull-requests": "read", "actions": "write"},
		"steps": []any{
			map[string]any{"uses": "actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1", "with": map[string]any{"persist-credentials": false, "fetch-depth": 0}},
			map[string]any{"name": "Prepare candidate after successful main CI", "env": map[string]any{"GH_TOKEN": "${{ github.token }}"}, "run": `python3 -m scripts.prepare_core_release "$GITHUB_WORKSPACE"`},
		},
	}
	if !ok || !reflect.DeepEqual(job, expected) {
		return fmt.Errorf("release preparation must use trusted main code without signing, publication, secrets or caches")
	}
	return nil
}

func promotionBoundary(document map[string]any) error {
	events, _ := document["on"].(map[string]any)
	if len(events) != 1 || events["workflow_dispatch"] == nil ||
		!reflect.DeepEqual(document["permissions"], map[string]any{"contents": "read"}) ||
		!reflect.DeepEqual(document["concurrency"], map[string]any{"group": "core-release-candidate", "cancel-in-progress": false, "queue": "max"}) {
		return fmt.Errorf("stable promotion requires manual dispatch and shared release serialization")
	}
	jobs, _ := document["jobs"].(map[string]any)
	job, _ := jobs["promote"].(map[string]any)
	if len(jobs) != 1 || job["uses"] != nil || job["runs-on"] != "ubuntu-24.04" || job["environment"] != "core-release" ||
		job["if"] != "${{ github.ref == 'refs/heads/main' && github.event.repository.visibility == 'public' && vars.CORE_RELEASE_PUBLICATION_ENABLED == 'true' }}" ||
		!reflect.DeepEqual(job["permissions"], map[string]any{"contents": "write", "actions": "read", "packages": "read"}) ||
		!reflect.DeepEqual(job["env"], map[string]any{"GH_TOKEN": "${{ github.token }}"}) {
		return fmt.Errorf("promotion must use public main, the named environment and no signing authority")
	}
	steps, _ := job["steps"].([]any)
	if len(steps) != 4 {
		return fmt.Errorf("promotion step inventory changed")
	}
	checkout, _ := steps[0].(map[string]any)
	verify, _ := steps[1].(map[string]any)
	evidence, _ := steps[2].(map[string]any)
	cleanup, _ := steps[3].(map[string]any)
	if checkout["uses"] != "actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1" ||
		!reflect.DeepEqual(checkout["with"], map[string]any{"persist-credentials": false, "fetch-depth": 0}) ||
		verify["if"] != nil || verify["continue-on-error"] != nil ||
		!strings.Contains(fmt.Sprint(verify["run"]), `python3 -m scripts.promote_core_release "$RELEASE_CANDIDATE" "$RELEASE_PLATFORM"`) ||
		!reflect.DeepEqual(verify["env"], map[string]any{"CORE_RELEASE_PUBLICATION_AUTHORIZED": "yes", "RELEASE_CANDIDATE": "${{ inputs.candidate }}", "RELEASE_PLATFORM": "${{ inputs.platform }}"}) ||
		evidence["uses"] != "actions/upload-artifact@cf430e030ddbb5b0abf93d22962f4752f3646cd9" || evidence["if"] != "${{ always() }}" ||
		cleanup["if"] != "${{ always() }}" || cleanup["run"] != "docker logout ghcr.io" {
		return fmt.Errorf("promotion must verify immutable RC assets, retain evidence and remove credentials")
	}
	return nil
}

func releaseBoundary(document map[string]any) error {
	if !reflect.DeepEqual(document["concurrency"], map[string]any{"group": "core-release-candidate", "cancel-in-progress": false, "queue": "max"}) {
		return fmt.Errorf("RC publication must serialize with promotion without replacing pending runs")
	}
	events, ok := document["on"].(map[string]any)
	if !ok || len(events) != 1 || events["workflow_dispatch"] == nil {
		return fmt.Errorf("release must be manually dispatched")
	}
	if !reflect.DeepEqual(document["permissions"], map[string]any{"contents": "read"}) {
		return fmt.Errorf("release default permissions must be read-only")
	}
	jobs, ok := document["jobs"].(map[string]any)
	if !ok || len(jobs) != 2 {
		return fmt.Errorf("release job inventory changed")
	}
	attestations := 0
	attestationInputs := map[string]map[string]any{}
	for _, component := range []string{"backend", "frontend", "migrate", "cli", "edge", "postgres"} {
		commonName := fmt.Sprintf("${{ steps.images.outputs.%s_name }}", component)
		commonDigest := fmt.Sprintf("${{ steps.images.outputs.%s_digest }}", component)
		attestationInputs[component+"_provenance"] = map[string]any{
			"subject-name": commonName, "subject-digest": commonDigest, "predicate-type": "https://slsa.dev/provenance/v1",
			"predicate-path": "${{ runner.temp }}/core-release-output/provenance.json", "push-to-registry": true,
		}
		attestationInputs[component+"_sbom"] = map[string]any{
			"subject-name": commonName, "subject-digest": commonDigest,
			"sbom-path": fmt.Sprintf("${{ runner.temp }}/core-release-output/sboms/%s.spdx.json", component), "push-to-registry": true,
		}
	}
	for name, file := range map[string]string{"record": "record.json", "archive": "installation.tar.gz"} {
		attestationInputs[name+"_provenance"] = map[string]any{
			"subject-path": "${{ runner.temp }}/core-release-candidate/" + file, "predicate-type": "https://slsa.dev/provenance/v1",
			"predicate-path": "${{ runner.temp }}/core-release-output/provenance.json",
		}
	}
	for _, name := range []string{"prepare", "publish"} {
		job, ok := jobs[name].(map[string]any)
		condition := "${{ needs.prepare.outputs.approval_sha256 != '' && github.ref == 'refs/heads/main' && github.event.repository.visibility == 'public' && vars.CORE_RELEASE_PUBLICATION_ENABLED == 'true' }}"
		if name == "prepare" {
			condition = "${{ github.ref == 'refs/heads/main' && github.event.repository.visibility == 'public' && vars.CORE_RELEASE_PREPARATION_ENABLED == 'true' }}"
		}
		if !ok || job["uses"] != nil ||
			job["runs-on"] != "${{ inputs.platform == 'linux/arm64' && 'ubuntu-24.04-arm' || 'ubuntu-24.04' }}" ||
			job["if"] != condition {
			return fmt.Errorf("release requires explicitly enabled public-main jobs on hosted runners")
		}
		if name == "prepare" {
			if job["environment"] != nil || !reflect.DeepEqual(job["permissions"], map[string]any{"contents": "read", "pull-requests": "read", "actions": "read"}) {
				return fmt.Errorf("preparation must not receive publication permissions")
			}
		} else if job["environment"] != "core-release" || !reflect.DeepEqual(job["needs"], []any{"prepare"}) ||
			!reflect.DeepEqual(job["permissions"], map[string]any{"contents": "write", "actions": "read", "packages": "write", "id-token": "write", "attestations": "write", "artifact-metadata": "write"}) {
			return fmt.Errorf("publication must follow preparation in the named environment")
		}
		steps, ok := job["steps"].([]any)
		if !ok {
			return fmt.Errorf("release steps missing")
		}
		if env, _ := job["env"].(map[string]any); env["RELEASE_SOURCE"] != "${{ inputs.source_sha }}" {
			return fmt.Errorf("release jobs must use the explicit CI source")
		}
		admission, build := -1, -1
		reservation, publication, verification, lastSignature, prerelease := -1, -1, -1, -1, -1
		for index, item := range steps {
			step, ok := item.(map[string]any)
			if !ok {
				return fmt.Errorf("invalid release step")
			}
			if name == "publish" {
				switch step["name"] {
				case "Re-admit the candidate source before publication":
					admission = index
					if step["if"] != nil || step["continue-on-error"] != nil ||
						!strings.HasPrefix(fmt.Sprint(step["run"]), "python3 -m scripts.admit_core_ci ") ||
						!strings.Contains(fmt.Sprint(step["run"]), "--checkout ") {
						return fmt.Errorf("publication must recheck CI and main reachability")
					}
				case "Reserve immutable release identity":
					reservation = index
				case "Publish the approved candidate by digest":
					publication = index
				case "Verify every subject and complete release identity":
					verification = index
				case "Publish verified RC prerelease":
					prerelease = index
					if step["if"] != nil || step["continue-on-error"] != nil || step["run"] != "python3 -m scripts.publish_core_release \"$CANDIDATE_DIR\" \"$RUNNER_TEMP/core-release-identity\"\n" {
						return fmt.Errorf("RC release must follow successful verification")
					}
				}
				if step["name"] == "Reserve immutable release identity" || step["name"] == "Verify every subject and complete release identity" {
					phase := "reserve"
					if step["name"] == "Verify every subject and complete release identity" {
						phase = "complete"
					}
					if step["if"] != nil || step["continue-on-error"] != nil ||
						!strings.HasPrefix(fmt.Sprint(step["run"]), "python3 -m scripts.core_release_identity "+phase+" ") ||
						!reflect.DeepEqual(step["env"], map[string]any{"CORE_RELEASE_PUBLICATION_AUTHORIZED": "yes", "APPROVED_SHA256": "${{ needs.prepare.outputs.approval_sha256 }}"}) {
						return fmt.Errorf("release identity must bind the approved candidate and verify all signatures")
					}
				}
			}
			if name == "prepare" {
				switch step["name"] {
				case "Admit successful main CI":
					admission = index
					if step["if"] != nil || step["continue-on-error"] != nil ||
						!reflect.DeepEqual(step["env"], map[string]any{"GH_TOKEN": "${{ github.token }}", "CI_RUN_ID": "${{ inputs.ci_run_id }}", "CI_ATTEMPT": "${{ inputs.ci_attempt }}"}) ||
						!strings.HasPrefix(fmt.Sprint(step["run"]), "python3 -m scripts.admit_core_ci ") {
						return fmt.Errorf("preparation must admit exact main CI using the read-only token")
					}
				case "Prepare candidate OCI archives":
					build = index
					if step["if"] != nil || step["id"] != "candidate" ||
						!reflect.DeepEqual(step["env"], map[string]any{"GH_TOKEN": "${{ github.token }}", "RELEASE_VERSION": "${{ inputs.version }}", "RELEASE_PLATFORM": "${{ inputs.platform }}", "RELEASE_EDGE": "${{ inputs.edge }}", "RELEASE_POSTGRES": "${{ inputs.postgres }}"}) {
						return fmt.Errorf("preparation must stop after failed CI admission and authenticate metadata reads")
					}
				}
			}
			if name == "prepare" && (step["name"] == "Show candidate identity" || step["name"] == "Retain candidate artifacts") && step["if"] != "${{ steps.candidate.outputs.ready == 'true' }}" {
				return fmt.Errorf("no-release changes must not retain or publish a candidate")
			}
			if step["name"] == "Retain signature bundles" && step["if"] != "${{ always() && steps.publish_candidate.outcome == 'success' }}" {
				return fmt.Errorf("available signature bundles must be retained after signing failure")
			}
			if uses, ok := step["uses"].(string); ok {
				switch uses {
				case "actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1":
					with, _ := step["with"].(map[string]any)
					if !reflect.DeepEqual(with, map[string]any{"persist-credentials": false, "fetch-depth": 0}) {
						return fmt.Errorf("release checkout must retain source history and discard its credential")
					}
				case "actions/attest@1e69f48acb82d1966a394da916b4c1698aa569d6":
					if name != "publish" {
						return fmt.Errorf("preparation must not sign artifacts")
					}
					id, _ := step["id"].(string)
					inputs, exists := attestationInputs[id]
					if !exists || !reflect.DeepEqual(step["with"], inputs) {
						return fmt.Errorf("unreviewed attestation subject or predicate: %s", id)
					}
					delete(attestationInputs, id)
					attestations++
					lastSignature = index
				case "actions/upload-artifact@cf430e030ddbb5b0abf93d22962f4752f3646cd9":
					if name == "publish" && step["if"] != "${{ always() && steps.prepare_paths.outcome == 'success' }}" {
						return fmt.Errorf("publication evidence must be retained after failure")
					}
				case "actions/download-artifact@9000827ccba6bdab643e8b6fd33ac0654aef8333":
					if name != "publish" {
						return fmt.Errorf("preparation must not consume uploaded artifacts")
					}
					if !reflect.DeepEqual(step["with"], map[string]any{"name": "core-release-candidate", "path": "${{ runner.temp }}/core-release-candidate"}) {
						return fmt.Errorf("publication must download the candidate from this run")
					}
				default:
					return fmt.Errorf("unreviewed release action: %s", uses)
				}
			}
		}
		if name == "publish" && (admission < 0 || reservation <= admission || publication <= reservation || verification <= lastSignature || lastSignature <= publication || prerelease <= verification) {
			return fmt.Errorf("publication must reserve identity before copying and verify after signing")
		}
		if name == "prepare" && (admission < 0 || build <= admission) {
			return fmt.Errorf("preparation must admit main CI before building")
		}
	}
	if attestations != 14 || len(attestationInputs) != 0 {
		return fmt.Errorf("release attestation count changed")
	}
	return nil
}

func checkCommunityNode(value any) error {
	switch node := value.(type) {
	case map[string]any:
		if permissions, exists := node["permissions"]; exists {
			p, ok := permissions.(map[string]any)
			if !ok || (len(p) != 0 && !reflect.DeepEqual(p, map[string]any{"contents": "read"})) {
				return fmt.Errorf("only contents-read or empty permissions are allowed")
			}
		}
		if uses, ok := node["uses"].(string); ok {
			if uses == "actions/upload-artifact@cf430e030ddbb5b0abf93d22962f4752f3646cd9" {
				return coverageArtifact(node)
			}
			action := strings.Split(uses, "@")[0]
			allowed := map[string]bool{
				"actions/checkout": true, "actions/cache/restore": true, "actions/cache/save": true,
				"docker/setup-buildx-action": true, "docker/build-push-action": true,
				"./.github/actions/cache-fixture-images": true, "./.github/actions/prepare-hosted-runner": true,
			}
			if !allowed[action] || (!strings.HasPrefix(action, "./") && !regexp.MustCompile(`@[0-9a-f]{40}$`).MatchString(uses)) {
				return fmt.Errorf("unreviewed or unpinned action: %s", uses)
			}
			inputs, _ := node["with"].(map[string]any)
			if action == "actions/checkout" && (inputs["persist-credentials"] != false || inputs["ref"] != nil || inputs["repository"] != nil || inputs["token"] != nil) {
				return fmt.Errorf("checkout must use the candidate and discard its credential")
			}
			if action == "docker/build-push-action" && (inputs["load"] != true || inputs["push"] != nil) {
				return fmt.Errorf("community images must only be loaded locally")
			}
			if action == "docker/build-push-action" {
				for _, key := range []string{"cache-from", "cache-to"} {
					cache, _ := inputs[key].(string)
					if !strings.Contains(cache, "scope=community-") {
						return fmt.Errorf("Buildx caches must stay in the community namespace")
					}
				}
			}
			if strings.HasPrefix(action, "actions/cache/") {
				allowedPaths := map[string]bool{
					"~/go/pkg/mod": true, "~/.cache/braidplane/go": true, "${{ runner.temp }}/bin": true,
					"~/.cache/braidplane/node": true, "~/.cache/braidplane/npm": true,
					"~/.cache/braidplane/golangci-lint": true, "~/.cache/ms-playwright": true,
					"~/.cache/pip": true, "${{ runner.temp }}/community-fixture-images.tar": true,
				}
				paths, _ := inputs["path"].(string)
				for _, path := range strings.Split(strings.TrimSpace(paths), "\n") {
					if !allowedPaths[strings.TrimSpace(path)] {
						return fmt.Errorf("unreviewed cache path: %s", path)
					}
				}
				for _, key := range []string{"key", "restore-keys"} {
					text, _ := inputs[key].(string)
					for _, line := range strings.Split(strings.TrimSpace(text), "\n") {
						if line != "" && !strings.HasPrefix(line, "community-") && !regexp.MustCompile(`^\$\{\{ steps\.[a-z0-9-]+\.outputs\.cache-primary-key \}\}$`).MatchString(line) {
							return fmt.Errorf("cache must stay in the community namespace: %s", line)
						}
					}
				}
			}
		}
		for key, child := range node {
			if key == "secrets" {
				return fmt.Errorf("community jobs must not receive secrets")
			}
			if err := checkCommunityNode(child); err != nil {
				return err
			}
		}
	case []any:
		for _, child := range node {
			if err := checkCommunityNode(child); err != nil {
				return err
			}
		}
	case string:
		if regexp.MustCompile(`\bsecrets\s*[.\[]`).MatchString(node) {
			return fmt.Errorf("community workflows/actions must not reference secrets")
		}
	}
	return nil
}

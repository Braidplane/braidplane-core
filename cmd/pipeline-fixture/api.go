package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

type coreAPI struct {
	base     string
	http     *http.Client
	identity fixtureIdentity
	csrf     string
}

type selectedVersion struct {
	branch, commit   string
	gitRef, mySQLRef slug.Slug
}

type apiError struct {
	status  int
	message string
}

func (err *apiError) Error() string { return err.message }

func isMissing(err error) bool {
	var response *apiError
	return xerror.As(err, &response) && response.status == http.StatusNotFound
}

func (client *coreAPI) request(ctx context.Context, method, path string, body, result any) error {
	var payload []byte
	if body != nil {
		var err error
		payload, err = json.Marshal(body)
		if err != nil {
			return err
		}
	}
	request, err := http.NewRequestWithContext(ctx, method, client.base+path, bytes.NewReader(payload))
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if client.csrf != "" && method != http.MethodGet {
		request.Header.Set("X-CSRF-Token", client.csrf)
	}
	response, err := client.http.Do(request)
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	defer func() { _ = response.Body.Close() }()
	if token := response.Header.Get("X-CSRF-Token"); token != "" {
		client.csrf = token
	}
	decoder := json.NewDecoder(io.LimitReader(response.Body, 16<<20))
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		message := fmt.Sprintf("%s %s returned HTTP %d", method, path, response.StatusCode)
		var failure api.ErrorResponse
		if decoder.Decode(&failure) == nil && failure.Error.Message != "" {
			message += ": " + failure.Error.Code + " " + failure.Error.Message
			if detail := failure.Error.DetailedError; detail != nil {
				message += " (" + *detail + ")"
			}
		}
		return &apiError{response.StatusCode, message}
	}
	if result == nil {
		return nil
	}
	if err = decoder.Decode(result); err != nil {
		return xerror.Wrapf("decode %s %s: %w", method, path, err)
	}
	return nil
}

func (client *coreAPI) login(ctx context.Context) error {
	if err := client.request(ctx, http.MethodPost, "/api/sessions", map[string]string{
		"email": client.identity.Email, "password": client.identity.Password,
	}, nil); err != nil {
		return err
	}
	if err := client.request(ctx, http.MethodGet, "/api/users/profile", nil, nil); err != nil {
		return err
	}
	if client.csrf == "" {
		return xerror.ValidationFailed().Detail("owner session did not receive a CSRF token")
	}
	return nil
}

func (client *coreAPI) orgPath() string {
	return "/api/organizations/" + client.identity.Org.String()
}

func (client *coreAPI) projectPath() string {
	return client.orgPath() + "/projects/" + client.identity.Project.String()
}

func (client *coreAPI) pipelinePath() string {
	return client.projectPath() + "/pipelines/" + client.identity.Pipeline.String()
}

func (client *coreAPI) envPath() string {
	return client.projectPath() + "/environments/" + environment
}

func (client *coreAPI) setupProject(ctx context.Context, providers *fixtureProviders) error {
	const database = "braidplane"
	sources := client.orgPath() + "/data-sources"
	var sourcesList api.DataSourceListResponse
	if err := client.request(ctx, http.MethodGet, sources, nil, &sourcesList); err != nil {
		return err
	}
	if sourcesList.HasMore {
		return xerror.ValidationFailed().Detail("unexpected data sources in the synthetic organization")
	}
	bySlug := make(map[string]api.DataSource)
	for _, source := range sourcesList.DataSources {
		bySlug[source.Slug] = source
	}
	if source, exists := bySlug[gitSource]; exists {
		config, err := source.Config.AsGitConfig()
		if err != nil || config.RepoUrl != providers.gitURL || !source.IsActive || source.ReadOnly {
			return xerror.ValidationFailed().Detail("saved Git connection differs from the owned fixture")
		}
	} else if err := client.request(ctx, http.MethodPost, sources, map[string]any{
		"name": "Fixture Git", "slug": gitSource, "type": "git",
		"config":      map[string]any{"repo_url": providers.gitURL, "default_branch": "main", "allow_private_hosts": true},
		"credentials": providers.credentials,
	}, nil); err != nil {
		return err
	}
	if source, exists := bySlug[mySQLSource]; exists {
		config, err := source.Config.AsMySQLConfig()
		if err != nil || config.Host != "127.0.0.1" || config.Port != providers.ports.MySQL ||
			config.Database != database || !source.IsActive || source.ReadOnly {
			return xerror.ValidationFailed().Detail("saved MySQL connection differs from the owned fixture")
		}
	} else if err := client.request(ctx, http.MethodPost, sources, map[string]any{
		"name": "Fixture MySQL", "slug": mySQLSource, "type": "mysql",
		"config":      map[string]any{"host": "127.0.0.1", "port": providers.ports.MySQL, "database": database, "allow_private_hosts": true},
		"credentials": map[string]string{"username": "braidplane", "password": "braidplanepass"},
	}, nil); err != nil {
		return err
	}

	const sql = `INSERT INTO fixture_rows (sku, label)
SELECT sku, label FROM input
ON DUPLICATE KEY UPDATE label = VALUES(label)`
	queries := sources + "/" + mySQLSource + "/queries"
	var saved api.QueryListResponse
	if err := client.request(ctx, http.MethodGet, queries, nil, &saved); err != nil {
		return err
	}
	switch {
	case !saved.HasMore && len(saved.Queries) == 0:
		if err := client.request(ctx, http.MethodPost, queries, map[string]any{
			"name": "Upsert fixture rows", "slug": sinkQuery,
			"query_statement": map[string]string{"type": "mysql", "sql": sql},
		}, nil); err != nil {
			return err
		}
	case !saved.HasMore && len(saved.Queries) == 1 && saved.Queries[0].Slug == sinkQuery:
		statement, err := saved.Queries[0].QueryStatement.AsMySQLStatement()
		if err != nil || statement.Sql != sql {
			return xerror.ValidationFailed().Detail("saved MySQL sink differs from the fixture upsert")
		}
	default:
		return xerror.ValidationFailed().Detail("unexpected queries on the fixture MySQL connection")
	}

	var project api.Project
	if err := client.request(ctx, http.MethodGet, client.projectPath(), nil, &project); err != nil {
		return err
	}
	if backend := project.PipelineBackend; backend != nil {
		if backend.DataSourceSlug != gitSource || backend.TrackedBranch != "main" || backend.PipelineDir != pipelineDir {
			return xerror.ValidationFailed().Detail("project backend differs from the owned fixture")
		}
		return nil
	}
	if err := client.request(ctx, http.MethodPost, sources+"/"+gitSource+"/test-connection", nil, nil); err != nil {
		return err
	}
	return client.request(ctx, http.MethodPut, client.projectPath()+"/pipeline-backend", api.SetProjectPipelineBackendRequest{
		DataSourceSlug: gitSource, Mode: "adopt_existing", TrackedBranch: "main", PipelineDir: pipelineDir,
	}, nil)
}

func (client *coreAPI) importSnapshot(ctx context.Context, commit string) (string, error) {
	path := client.projectPath() + "/pipelines:reconcile"
	req := api.PipelineReconcileRequest{}
	slugs := []api.Slug{client.identity.Pipeline.String()}
	req.PipelineSlugs = &slugs
	dryRun := true
	req.DryRun = &dryRun
	readReport := func() (api.PipelineReconcileResponse, error) {
		var report api.PipelineReconcileResponse
		err := client.request(ctx, http.MethodPost, path, req, &report)
		if err == nil && len(report.Failures) > 0 {
			failure := report.Failures[0]
			err = xerror.Wrapf("Git reconcile %s: %s", failure.Stage, failure.Message)
		}
		return report, err
	}
	preview, err := readReport()
	if err != nil {
		return "", err
	}
	if preview.Source.Commit == nil || *preview.Source.Commit != commit ||
		preview.Source.Ref == nil || *preview.Source.Ref != "refs/heads/main" ||
		preview.Source.Repo == nil || preview.Source.DataSourceSlug == nil ||
		*preview.Source.DataSourceSlug != gitSource {
		return "", xerror.ValidationFailed().Detail("Git reconcile preview did not resolve the owned snapshot")
	}
	dryRun = false
	req.ExpectedSource = &api.PipelineReconcileExpectedSource{
		Commit: commit, Ref: *preview.Source.Ref, Repo: *preview.Source.Repo, DataSourceSlug: gitSource,
	}
	report, err := readReport()
	if err != nil {
		return "", err
	}
	if len(report.Synced) != 1 || report.Synced[0].PipelineSlug != client.identity.Pipeline.String() ||
		report.Synced[0].SourcePath != snapshotSpecPath || !hexDigest.MatchString(report.Synced[0].SpecHash) {
		return "", xerror.ValidationFailed().Detail("Git reconciliation did not import the fixture pipeline")
	}
	return report.Synced[0].SpecHash, nil
}

func (client *coreAPI) version(ctx context.Context, hash string) (selectedVersion, error) {
	var version struct {
		Spec     spec.Pipeline `json:"spec"`
		SpecHash string        `json:"spec_hash"`
		Commit   string        `json:"git_commit_sha"`
	}
	if err := client.request(ctx, http.MethodGet, client.pipelinePath()+"/versions/"+hash, nil, &version); err != nil {
		return selectedVersion{}, err
	}
	query, _, sink, err := fixtureSteps(&version.Spec)
	if err != nil {
		return selectedVersion{}, err
	}
	branch, _ := query.OperationInline["branch"].(string)
	digest, hasPrefix := strings.CutPrefix(branch, snapshotPrefix)
	if !hasPrefix || !hexDigest.MatchString(digest) || query.OperationInline["path"] != csvPath ||
		len(version.Commit) != 40 || version.SpecHash != hash || version.Spec.Metadata.Slug != client.identity.Pipeline {
		return selectedVersion{}, xerror.ValidationFailed().Detail("version was not imported from a fixture snapshot")
	}
	return selectedVersion{branch, version.Commit, query.DataSourceSlug, sink.DataSourceSlug}, nil
}

func (client *coreAPI) bind(ctx context.Context, selected selectedVersion) error {
	var current api.DataSourceBindingListResponse
	if err := client.request(ctx, http.MethodGet, client.envPath()+"/data-source-bindings", nil, &current); err != nil {
		return err
	}
	if current.HasMore {
		return xerror.ValidationFailed().Detail("unexpected number of bindings in the fixture project")
	}
	targets := make(map[string]string)
	for _, binding := range current.DataSourceBindings {
		if binding.PipelineSlug == client.identity.Pipeline.String() {
			targets[binding.DataSourceRefSlug] = binding.DataSourceSlug
		}
	}
	base := client.pipelinePath() + "/environments/" + environment + "/data-source-bindings/"
	for _, binding := range []struct {
		logical slug.Slug
		target  string
	}{{selected.gitRef, gitSource}, {selected.mySQLRef, mySQLSource}} {
		if targets[binding.logical.String()] == binding.target {
			continue
		}
		path := base + binding.logical.String()
		if err := client.request(ctx, http.MethodPut, path, map[string]string{
			"data_source_slug": binding.target, "protected_environment_confirmation": environment,
		}, nil); err != nil {
			return err
		}
	}
	return nil
}

func (client *coreAPI) deploy(ctx context.Context, version string) (api.PipelineDeployment, bool, error) {
	path := client.envPath() + "/pipelines/" + client.identity.Pipeline.String()
	var deployment api.PipelineDeployment
	if err := client.request(ctx, http.MethodGet, path+"/deployment", nil, &deployment); !isMissing(err) && err != nil {
		return deployment, false, err
	}
	if deployment.CurrentVersionSpecHash == version {
		return deployment, true, nil
	}
	var preview api.PipelineDeploymentPreview
	if err := client.request(ctx, http.MethodPost, path+"/deployment:preview",
		api.PipelineDeploymentPreviewRequest{SpecHash: version}, &preview); err != nil {
		return deployment, false, err
	}
	if preview.CandidateSpecHash != version || preview.PreviewDigest == "" {
		return deployment, false, xerror.ValidationFailed().Detail("deployment preview did not select the fixture version")
	}
	err := client.request(ctx, http.MethodPost, path+":deploy", map[string]any{
		"spec_hash": version, "expected_current_spec_hash": preview.CurrentSpecHash,
		"expected_revision": preview.DeploymentRevision, "preview_digest": preview.PreviewDigest,
		"protected_environment_confirmation": environment,
	}, &deployment)
	if err == nil && deployment.CurrentVersionSpecHash != version {
		err = xerror.ValidationFailed().Detail("deployment did not select the fixture version")
	}
	return deployment, false, err
}

func (client *coreAPI) run(ctx context.Context, version string, output io.Writer) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	var id [10]byte
	rand.Read(id[:])
	runID := "fixture-" + hex.EncodeToString(id[:])
	path := client.envPath() + "/pipelines/" + client.identity.Pipeline.String()
	var record api.PipelineRunRecord
	err := client.request(ctx, http.MethodPost, path+":execute", map[string]string{
		"run_slug": runID, "protected_environment_confirmation": environment,
	}, &record)
	if err != nil {
		return xerror.Wrapf("submit run %s: %w", runID, err)
	}
	if _, err = fmt.Fprintf(output, "run_id=%s\n", runID); err != nil {
		return xerror.Unexpected().With(err)
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		if record.Metadata.RunSlug != runID || record.Metadata.PipelineVersionSpecHash != version {
			return xerror.Wrapf("run %s did not record the selected fixture version", runID)
		}
		switch record.Metadata.Status {
		case api.PipelineRunMetadataStatusSucceeded:
			if _, err := fmt.Fprintln(output, "status=succeeded"); err != nil {
				return xerror.Unexpected().With(err)
			}
			return nil
		case api.PipelineRunMetadataStatusFailed, api.PipelineRunMetadataStatusCanceled:
			if failure := record.Timeline.Failure; failure != nil {
				return xerror.Wrapf("%s %s at step %s: %s", runID, record.Metadata.Status, failure.Step, failure.Error)
			}
			return xerror.Wrapf("%s %s", runID, record.Metadata.Status)
		case api.PipelineRunMetadataStatusQueued, api.PipelineRunMetadataStatusRunning:
		default:
			return xerror.Wrapf("run %s returned unexpected status %q", runID, record.Metadata.Status)
		}
		select {
		case <-ctx.Done():
			return xerror.Wrapf("wait for run %s (inspect it before retrying): %w", runID, ctx.Err())
		case <-ticker.C:
		}
		if err := client.request(ctx, http.MethodGet, client.envPath()+"/runs/"+runID, nil, &record); err != nil {
			return xerror.Wrapf("inspect run %s: %w", runID, err)
		}
	}
}

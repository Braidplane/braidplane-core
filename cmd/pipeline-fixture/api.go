package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"time"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

type coreAPI struct {
	base        string
	http        *http.Client
	identity    fixtureIdentity
	token       string
	gitSource   string
	mySQLSource string
	csrf        string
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
	if client.token != "" {
		request.Header.Set("Authorization", "Bearer "+client.token)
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
	if client.token != "" {
		return client.request(ctx, http.MethodGet, client.projectPath(), nil, nil)
	}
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

func (client *coreAPI) setupProject(ctx context.Context, providers *fixtureProviders, snapshot *fixtureSnapshot) error {
	var project api.Project
	if err := client.request(ctx, http.MethodGet, client.projectPath(), nil, &project); err != nil {
		return err
	}
	if backend := project.PipelineBackend; backend != nil &&
		(backend.DataSourceSlug != client.gitSource || backend.TrackedBranch != "main" || backend.PipelineDir != pipelineDir) {
		return xerror.ValidationFailed().Detail("project already has a different pipeline backend")
	}
	if project.PipelineBackend == nil {
		var existing api.PipelineListResponse
		if err := client.request(ctx, http.MethodGet, client.projectPath()+"/pipelines", nil, &existing); err != nil {
			return err
		}
		if len(existing.Pipelines) > 0 {
			return xerror.ValidationFailed().Detail("choose a dedicated fixture project without existing pipelines")
		}
	}

	sources := client.orgPath() + "/data-sources"
	bySlug := make(map[string]api.DataSource)
	for cursor := ""; ; {
		var page api.DataSourceListResponse
		if err := client.request(ctx, http.MethodGet, pagePath(sources, cursor), nil, &page); err != nil {
			return err
		}
		for _, source := range page.DataSources {
			bySlug[source.Slug] = source
		}
		if !page.HasMore {
			break
		}
		if page.NextCursor == nil || *page.NextCursor == cursor {
			return xerror.Unexpected().Detail("data source pagination did not advance")
		}
		cursor = *page.NextCursor
	}
	for ref, target := range snapshot.manifest.Bindings {
		if target == bindGit || target == bindMySQL {
			continue
		}
		source, exists := bySlug[target]
		if target == client.gitSource {
			return xerror.ValidationFailed().Detailf("binding %s must use @git for the scratch repository", ref)
		}
		if !exists || !source.IsActive {
			return xerror.ValidationFailed().Detailf("binding %s needs an active Core data source %s", ref, target)
		}
		if config, err := source.Config.AsGitConfig(); err == nil && config.RepoUrl == providers.gitURL {
			return xerror.ValidationFailed().Detailf("binding %s must use @git for the scratch repository", ref)
		}
	}
	if source, exists := bySlug[client.gitSource]; exists {
		config, err := source.Config.AsGitConfig()
		if err != nil || config.RepoUrl != providers.gitURL || source.ReadOnly ||
			config.BasePath != nil && *config.BasePath != "" || config.DefaultBranch == nil || *config.DefaultBranch != "main" {
			return xerror.ValidationFailed().Detail("saved Git connection differs from the owned fixture")
		}
		if !source.IsActive {
			if err := client.request(ctx, http.MethodPost, sources+"/"+client.gitSource+"/test-connection", nil, nil); err != nil {
				return err
			}
		}
	} else if err := client.request(ctx, http.MethodPost, sources, map[string]any{
		"name": "Fixture Git", "slug": client.gitSource, "type": "git",
		"config":      map[string]any{"repo_url": providers.gitURL, "default_branch": "main", "allow_private_hosts": true},
		"credentials": providers.credentials,
	}, nil); err != nil {
		return err
	}
	if snapshot.usesMySQL() {
		if err := client.setupMySQL(ctx, providers, snapshot.mysqlSQL, bySlug); err != nil {
			return err
		}
	}
	if project.PipelineBackend != nil {
		return nil
	}
	if err := client.request(ctx, http.MethodPost, sources+"/"+client.gitSource+"/test-connection", nil, nil); err != nil {
		return err
	}
	return client.request(ctx, http.MethodPut, client.projectPath()+"/pipeline-backend", api.SetProjectPipelineBackendRequest{
		DataSourceSlug: client.gitSource, Mode: "adopt_existing", TrackedBranch: "main", PipelineDir: pipelineDir,
	}, nil)
}

func (client *coreAPI) setupMySQL(ctx context.Context, providers *fixtureProviders, declarations map[string]string, sources map[string]api.DataSource) error {
	const database = "braidplane"
	if err := providers.startMySQL(ctx); err != nil {
		return xerror.Wrapf("start MySQL fixture: %w", err)
	}
	sourcePath := client.orgPath() + "/data-sources"
	if source, exists := sources[client.mySQLSource]; exists {
		config, err := source.Config.AsMySQLConfig()
		if err != nil || config.Host != "127.0.0.1" || config.Port != providers.ports.MySQL ||
			config.Database != database || source.ReadOnly {
			return xerror.ValidationFailed().Detail("saved MySQL connection differs from the owned fixture")
		}
		if !source.IsActive {
			if err := client.request(ctx, http.MethodPost, sourcePath+"/"+client.mySQLSource+"/test-connection", nil, nil); err != nil {
				return err
			}
		}
	} else if err := client.request(ctx, http.MethodPost, sourcePath, map[string]any{
		"name": "Fixture MySQL", "slug": client.mySQLSource, "type": "mysql",
		"config":      map[string]any{"host": "127.0.0.1", "port": providers.ports.MySQL, "database": database, "allow_private_hosts": true},
		"credentials": map[string]string{"username": "braidplane", "password": "braidplanepass"},
	}, nil); err != nil {
		return err
	}
	if len(declarations) == 0 {
		return nil
	}
	queries := sourcePath + "/" + client.mySQLSource + "/queries"
	saved := make(map[string]api.Query)
	for cursor := ""; ; {
		var page api.QueryListResponse
		if err := client.request(ctx, http.MethodGet, pagePath(queries, cursor), nil, &page); err != nil {
			return err
		}
		for _, query := range page.Queries {
			saved[query.Slug] = query
		}
		if !page.HasMore {
			break
		}
		if page.NextCursor == nil || *page.NextCursor == cursor {
			return xerror.Unexpected().Detail("saved query pagination did not advance")
		}
		cursor = *page.NextCursor
	}
	for name, sql := range declarations {
		if query, exists := saved[name]; exists {
			statement, err := query.QueryStatement.AsMySQLStatement()
			if err != nil || statement.Sql != sql {
				return xerror.ValidationFailed().Detailf("MySQL query %s changed; use a new slug to keep earlier fixture versions reproducible", name)
			}
			continue
		}
		if err := client.request(ctx, http.MethodPost, queries, map[string]any{
			"name": name, "slug": name, "query_statement": map[string]string{"type": "mysql", "sql": sql},
		}, nil); err != nil {
			return err
		}
	}
	return nil
}

func pagePath(path, cursor string) string {
	path += "?limit=100"
	if cursor != "" {
		path += "&cursor=" + url.QueryEscape(cursor)
	}
	return path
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
		*preview.Source.DataSourceSlug != client.gitSource {
		return "", xerror.ValidationFailed().Detail("Git reconcile preview did not resolve the owned snapshot")
	}
	dryRun = false
	req.ExpectedSource = &api.PipelineReconcileExpectedSource{
		Commit: commit, Ref: *preview.Source.Ref, Repo: *preview.Source.Repo, DataSourceSlug: client.gitSource,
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

func (client *coreAPI) versionCommit(ctx context.Context, hash string) (string, error) {
	var version api.PipelineVersion
	if err := client.request(ctx, http.MethodGet, client.pipelinePath()+"/versions/"+hash, nil, &version); err != nil {
		return "", err
	}
	if version.GitCommitSha == nil || len(*version.GitCommitSha) != 40 || version.SpecHash != hash {
		return "", xerror.ValidationFailed().Detail("version was not imported from a fixture snapshot")
	}
	return *version.GitCommitSha, nil
}

func (client *coreAPI) bind(ctx context.Context, bindings map[string]string) (map[string]string, error) {
	if len(bindings) == 0 {
		return map[string]string{}, nil
	}
	targets := make(map[string]api.DataSourceBinding)
	for cursor := ""; ; {
		var page api.DataSourceBindingListResponse
		if err := client.request(ctx, http.MethodGet, pagePath(client.envPath()+"/data-source-bindings", cursor), nil, &page); err != nil {
			return nil, err
		}
		for _, binding := range page.DataSourceBindings {
			if binding.PipelineSlug == client.identity.Pipeline.String() {
				targets[binding.DataSourceRefSlug] = binding
			}
		}
		if !page.HasMore {
			break
		}
		if page.NextCursor == nil || *page.NextCursor == cursor {
			return nil, xerror.Unexpected().Detail("binding pagination did not advance")
		}
		cursor = *page.NextCursor
	}
	base := client.pipelinePath() + "/environments/" + environment + "/data-source-bindings/"
	revisions := make(map[string]string, len(bindings))
	for _, ref := range slices.Sorted(maps.Keys(bindings)) {
		target := bindings[ref]
		switch target {
		case bindGit:
			target = client.gitSource
		case bindMySQL:
			target = client.mySQLSource
		}
		binding := targets[ref]
		if binding.DataSourceSlug != target {
			if err := client.request(ctx, http.MethodPut, base+ref, map[string]string{
				"data_source_slug": target, "protected_environment_confirmation": environment,
			}, &binding); err != nil {
				return nil, err
			}
		}
		if binding.DataSourceSlug != target || binding.UpdatedAt.IsZero() {
			return nil, xerror.Unexpected().Detailf("Core did not return the current revision for binding %s", ref)
		}
		revisions[ref] = binding.UpdatedAt.UTC().Format(time.RFC3339Nano)
	}
	return revisions, nil
}

func (client *coreAPI) deploy(ctx context.Context, version string, snapshot *fixtureSnapshot, previous, current deploymentReceipt) (api.PipelineDeployment, bool, error) {
	path := client.envPath() + "/pipelines/" + client.identity.Pipeline.String()
	var deployment api.PipelineDeployment
	if err := client.request(ctx, http.MethodGet, path+"/deployment", nil, &deployment); !isMissing(err) && err != nil {
		return deployment, false, err
	}
	compiled := snapshot.manifest.Compile != nil || len(snapshot.manifest.ResolutionInputs) > 0 ||
		snapshot.pipeline.UsesArtifactHandoff() || snapshot.pipeline.UsesContractComposition()
	if deployment.CurrentVersionSpecHash == version && ((!compiled && deployment.CurrentResolutionDigest == nil) ||
		(compiled && deployment.CurrentResolutionDigest != nil && previous.matches(current, deployment.Revision))) {
		return deployment, true, nil
	}
	input := api.PipelineDeploymentPreviewRequest{SpecHash: version}
	if compiled {
		var plan api.PipelineCompiledPlan
		compile := snapshot.manifest.Compile
		if compile == nil {
			compile = &api.PipelineCompilationRequest{}
		}
		if err := client.request(ctx, http.MethodPost, client.pipelinePath()+"/versions/"+version+
			"/compiled-plans?environment_slug="+environment, compile, &plan); err != nil {
			return deployment, false, err
		}
		if plan.SpecHash != version || plan.Digest == "" || !plan.AdmissionEnabled {
			return deployment, false, xerror.ValidationFailed().Detail("Core did not compile an admissible fixture version")
		}
		input.CompiledPlanDigest = &plan.Digest
	}
	if snapshot.manifest.ResolutionInputs != nil {
		input.ResolutionInputs = &snapshot.manifest.ResolutionInputs
	}
	var preview api.PipelineDeploymentPreview
	if err := client.request(ctx, http.MethodPost, path+"/deployment:preview", input, &preview); err != nil {
		return deployment, false, err
	}
	if preview.CandidateSpecHash != version || preview.PreviewDigest == "" {
		return deployment, false, xerror.ValidationFailed().Detail("deployment preview did not select the fixture version")
	}
	confirmation := environment
	err := client.request(ctx, http.MethodPost, path+":deploy", api.PipelineDeploymentRequest{
		SpecHash: version, ExpectedCurrentSpecHash: preview.CurrentSpecHash, ExpectedRevision: &preview.DeploymentRevision,
		PreviewDigest: &preview.PreviewDigest, ProtectedEnvironmentConfirmation: &confirmation,
		CompiledPlanDigest: input.CompiledPlanDigest, ResolutionInputs: input.ResolutionInputs,
	}, &deployment)
	if err == nil && deployment.CurrentVersionSpecHash != version {
		err = xerror.ValidationFailed().Detail("deployment did not select the fixture version")
	}
	return deployment, false, err
}

func (client *coreAPI) run(ctx context.Context, version string, input map[string]any, output io.Writer) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	var id [10]byte
	rand.Read(id[:])
	runID := "fixture-" + hex.EncodeToString(id[:])
	path := client.envPath() + "/pipelines/" + client.identity.Pipeline.String()
	var record api.PipelineRunRecord
	confirmation := environment
	request := api.ExecutePipelineRequest{RunSlug: &runID, ProtectedEnvironmentConfirmation: &confirmation}
	if input != nil {
		request.Input = &input
	}
	err := client.request(ctx, http.MethodPost, path+":execute", request, &record)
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

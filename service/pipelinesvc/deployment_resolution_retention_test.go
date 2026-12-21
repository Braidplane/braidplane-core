package pipelinesvc

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/odcs"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres/compiledplans"
	"github.com/Braidplane/braidplane-core/postgres/deploymentresolutions"
	repo "github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcerefssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

type retainedPlanResolver struct {
	fakeDataSourceRefResolver
	revision string
}

func (r *retainedPlanResolver) ResolvePipelineDataSourceRefs(_ context.Context, _, _, _ slug.Slug, p *pipelinespec.Pipeline) (*datasourcerefssvc.ResolvedPipeline, error) {
	resolved := testPipelineSpec()
	resolved.Steps[0].Query.DataSourceSlug = "warehouse"
	return &datasourcerefssvc.ResolvedPipeline{Pipeline: resolved, Resolutions: []model.ResolvedPipelineDataSourceRef{{PipelineSlug: p.Metadata.Slug, RefSlug: p.Steps[0].Query.DataSourceSlug, DataSourceSlug: "warehouse", BindingRevision: r.revision}}}, nil
}

func (r *retainedPlanResolver) PreviewPipelineDataSourceRefs(ctx context.Context, org, project, env slug.Slug, _, p *pipelinespec.Pipeline, _ bool, _ *slug.Slug) (*datasourcerefssvc.ResolvedPipeline, error) {
	return r.ResolvePipelineDataSourceRefs(ctx, org, project, env, p)
}

func TestDeploymentResolution_PreviewPersistAndRevalidate(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	spec := testPipelineSpec()
	pipeline := spec.Metadata.Slug
	step := spec.Steps[0]
	authored := mustJSON(t, spec)
	raw, compiledID, err := contractplan.Compile(contractplan.Input{
		Source:   contractplan.Source{Commit: strings.Repeat("a", 40), Path: "pipelines/users.json"},
		Authored: authored, Operations: []contractplan.Operation{{Step: step.Slug, Role: "query", DataSource: step.Query.DataSourceSlug, Slug: step.Query.OperationRef, Revision: "v1", Content: json.RawMessage(`{"data":{"statement":"{\"sql\":\"SELECT 1\"}"},"parameters":[]}`)}},
	})
	require.NoError(t, err)
	compiled, err := contractplan.Read(raw, compiledID)
	require.NoError(t, err)
	version := &repo.PipelineVersion{PipelineSlug: pipeline, SpecHash: compiled.AuthoredSpecHash, SpecJSONB: authored}
	var stored []byte
	var digest string
	var writes int
	db := &pipelineStorageFixtureDB{query: func(sql string, args []any) pgx.Row {
		return pipelineStorageFixtureRow(func(dst []any) error {
			switch {
			case strings.Contains(sql, "FindPipelineCompiledPlan"):
				require.Equal(t, compiledID, args[3])
				*(dst[0].(*string)) = pipeline.String()
				*(dst[1].(*string)) = compiledID
				*(dst[2].(*string)) = compiled.AuthoredSpecHash
				*(dst[3].(*int32)) = contractplan.FormatVersion
				*(dst[4].(*[]byte)) = raw
				return nil
			case strings.Contains(sql, "CreatePipelineDeploymentResolution"):
				writes++
				require.Equal(t, false, args[2])
				require.Equal(t, compiledID, args[4])
				if stored != nil {
					return pgx.ErrNoRows
				}
				digest = args[0].(string)
				stored = append([]byte(nil), args[1].([]byte)...)
			case strings.Contains(sql, "FindPipelineDeploymentResolution"):
				require.Equal(t, []any{slug.Slug("org"), slug.Slug("project"), slug.Slug("dev"), pipeline.String(), digest}, args)
			default:
				t.Fatal("unexpected repository call")
			}
			*(dst[0].(*string)) = digest
			*(dst[1].(*[]byte)) = stored
			return nil
		})
	}}
	resolver := &retainedPlanResolver{revision: "v1"}
	source := &datasourcessvc.DataSource{IsActive: true, Type: model.DataSourceTypePostgres, Config: []byte(`{"host":"localhost","port":5432,"database":"fixture"}`), Credential: &credentialssvc.CredentialMetadata{Status: credentialssvc.CredentialStatusActive}}
	svc := service{
		txm: fakePipelineStoreTxManager{tx: db}, compiledPlans: compiledplans.NewRepository(), resolutions: deploymentresolutions.NewRepository(), dataSourceRefResolver: resolver,
		dataSourceService: &fakeDataSourceService{findBySlugFn: func(_ context.Context, org, id slug.Slug) (*datasourcessvc.DataSource, error) {
			require.Equal(t, slug.Slug("org"), org)
			require.Equal(t, slug.Slug("warehouse"), id)
			return source, nil
		}},
		pipelineStore: &fakeServicePipelineStore{
			findVersionBySpecHashFn: func(_ context.Context, _, _, id slug.Slug, hash string) (*repo.PipelineVersion, error) {
				require.Equal(t, pipeline, id)
				require.Equal(t, version.SpecHash, hash)
				return version, nil
			},
			findDeploymentFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*repo.PipelineDeployment, error) {
				return nil, ErrPipelineDeploymentNotFound
			},
		},
	}
	revision := int64(0)
	req := DeployPipelineRequest{SpecHash: version.SpecHash, CompiledPlanDigest: &compiledID, ExpectedRevision: &revision}
	var reviewed bool
	req.PreviewAccess = func(_ context.Context, id, op slug.Slug, retained bool) error {
		require.Equal(t, slug.Slug("warehouse"), id)
		if op != "" {
			require.Equal(t, step.Query.OperationRef, op)
			require.True(t, retained)
			reviewed = true
		}
		return nil
	}
	preview, err := svc.PreviewDeployment(ctx, "org", "project", "dev", pipeline, req)
	require.NoError(t, err)
	require.True(t, reviewed)
	require.Equal(t, "no_deployment", preview.CurrentTargetsStatus)
	require.Len(t, preview.Changes, 1)
	require.Equal(t, "added", preview.Changes[0].Kind)
	require.NotEmpty(t, preview.Digest)
	require.Zero(t, writes)
	for range 2 {
		id, err := svc.resolveDeployment(ctx, db, "org", "project", "dev", version, req, false)
		require.NoError(t, err)
		require.NotEmpty(t, id)
		require.Equal(t, digest, id)
	}
	require.Equal(t, 2, writes)
	snapshot := &model.PipelineCompletionSnapshot{PipelineSlug: pipeline, VersionHash: version.SpecHash, ResolutionDigest: digest, Materialization: stored}
	validate := func() error { return svc.ValidateCompletionExecutionContext(ctx, "org", "project", "dev", snapshot) }
	require.NoError(t, validate())
	snapshot.ArtifactHandoff = &model.PipelineArtifactHandoff{DownstreamQueryStepSlug: step.Slug}
	require.ErrorIs(t, validate(), errArtifactBinding)
	snapshot.ArtifactHandoff = nil
	original := stored
	stored = []byte("corrupt")
	require.ErrorIs(t, validate(), deploymentplan.ErrInvalid)
	_, err = svc.resolveDeployment(ctx, db, "org", "project", "dev", version, req, false)
	require.ErrorIs(t, err, deploymentplan.ErrInvalid, "duplicate insert must verify existing bytes")
	require.Equal(t, 3, writes)
	stored = original
	snapshot.Materialization = []byte("different")
	require.ErrorIs(t, validate(), deploymentplan.ErrInvalid)
	snapshot.Materialization = stored
	resolver.revision = "v2"
	require.ErrorIs(t, validate(), deploymentplan.ErrInvalid)
	resolver.revision = "v1"
	source.IsActive = false
	require.ErrorIs(t, validate(), deploymentplan.ErrInvalid)
	require.Equal(t, 3, writes, "revalidation must never replace a retained plan")
}

func TestDeploymentResolution_RejectsInconsistentSelectionBeforeStorage(t *testing.T) {
	t.Parallel()
	digest := ptrString("retained")
	inputs := map[string]odcs.ResolutionValue{"region": {Value: "west", Revision: "1"}}
	for _, tc := range []struct {
		name string
		req  DeployPipelineRequest
		want error
	}{
		{"refresh without delegation", DeployPipelineRequest{ResolveCurrentRuntimeInputs: true}, ErrDeploymentPreviewDenied},
		{"authority without rollback", DeployPipelineRequest{RefreshRuntimeInputAuthority: true}, deploymentplan.ErrInvalid},
		{"inputs without template", DeployPipelineRequest{ResolutionInputs: inputs}, deploymentplan.ErrInvalid},
		{"replace pinned input", DeployPipelineRequest{ResolutionDigest: digest, ResolutionInputs: inputs}, deploymentplan.ErrInvalid},
		{"missing revision", DeployPipelineRequest{CompiledPlanDigest: digest}, deploymentplan.ErrInvalid},
		{"invalid version", DeployPipelineRequest{}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := service{}
			id, err := svc.resolveDeployment(t.Context(), &fakeDBTX{}, "org", "project", "dev", &repo.PipelineVersion{SpecJSONB: []byte("{")}, tc.req, false)
			require.Empty(t, id)
			if tc.want != nil {
				require.ErrorIs(t, err, tc.want)
			} else {
				require.Error(t, err)
			}
		})
	}
}

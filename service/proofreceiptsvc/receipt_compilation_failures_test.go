package proofreceiptsvc

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/datasources"
	pipelinesrepo "github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/postgres/proofreceipts"
	"github.com/Braidplane/braidplane-core/service/datasourcerefssvc"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/stretchr/testify/require"
)

type receiptFixtureError string

func (e receiptFixtureError) Error() string { return string(e) }

type receiptWriteFailure struct {
	*fakeReceiptRepository
	stage          string
	err            error
	evidenceWrites int
}

func (r *receiptWriteFailure) LockTarget(_ context.Context, _ postgres.DBTX, key string) error {
	if (r.stage == "retention lock" && key == "proof-retention:acme") || (r.stage == "candidate lock" && key == "acme:4:7") {
		return r.err
	}
	return nil
}

func (r *receiptWriteFailure) LockSource(context.Context, postgres.DBTX, slug.Slug, slug.Slug) error {
	switch r.stage {
	case "source lock":
		return r.err
	case "target removed":
		r.targetErr = r.err
	case "mapping replaced":
		next := *r.target
		next.MappingID++
		r.target = &next
	}
	return nil
}

func (r *receiptWriteFailure) CreateEvidence(ctx context.Context, db postgres.DBTX, target *proofreceipts.CandidateTarget, p proofreceipts.EvidenceParams) (*proofreceipts.Evidence, error) {
	r.evidenceWrites++
	if r.stage == "evidence" {
		return nil, r.err
	}
	return r.fakeReceiptRepository.CreateEvidence(ctx, db, target, p)
}

func (r *receiptWriteFailure) FindLatestForCandidate(ctx context.Context, db postgres.DBTX, org, candidate slug.Slug) (*proofreceipts.Receipt, error) {
	if r.stage == "history" || (r.stage == "locked history" && r.evidenceWrites > 0) {
		return nil, r.err
	}
	return r.fakeReceiptRepository.FindLatestForCandidate(ctx, db, org, candidate)
}

func (r *receiptWriteFailure) FindLatest(ctx context.Context, db postgres.DBTX, target *proofreceipts.CandidateTarget, key string, delegated bool) (*proofreceipts.LatestReceipt, error) {
	if r.stage == "predecessor" {
		return nil, r.err
	}
	return r.fakeReceiptRepository.FindLatest(ctx, db, target, key, delegated)
}

func (r *receiptWriteFailure) Create(ctx context.Context, db postgres.DBTX, target *proofreceipts.CandidateTarget, p proofreceipts.CreateReceiptParams) (*proofreceipts.Receipt, error) {
	if r.stage == "receipt" {
		return nil, r.err
	}
	return r.fakeReceiptRepository.Create(ctx, db, target, p)
}

func TestReceiptCompilationStopsAtFailedWriteBoundary(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name           string
		evidenceWrites int
	}{
		{"history", 0}, {"retention lock", 0}, {"source lock", 0}, {"candidate lock", 0}, {"target removed", 0}, {"mapping replaced", 0}, {"evidence", 1}, {"locked history", 1}, {"predecessor", 1}, {"receipt", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, repo, _, _, _ := newOperationalFixture(t)
			repo.target.CompareDeployed = tc.name == "locked history"
			failure := &receiptWriteFailure{fakeReceiptRepository: repo, stage: tc.name, err: receiptFixtureError(tc.name)}
			s.base.repo = failure
			want := failure.err
			if tc.name == "mapping replaced" {
				want = proofreceipts.ErrReceiptNotFound
			}
			got, err := s.Compile(t.Context(), "acme", "candidate-1")
			require.ErrorIs(t, err, want)
			require.Nil(t, got)
			require.Equal(t, tc.evidenceWrites, failure.evidenceWrites)
			require.Empty(t, repo.created)
		})
	}
}

type receiptInputFailure struct{ err error }

func (f receiptInputFailure) ResolveRuntimeSecrets(context.Context, slug.Slug, slug.Slug) ([]model.RuntimeSecretValue, error) {
	return nil, f.err
}

func (f receiptInputFailure) ResolvePipelineDataSourceRefs(context.Context, slug.Slug, slug.Slug, slug.Slug, *pipelinespec.Pipeline) (*datasourcerefssvc.ResolvedPipeline, error) {
	return nil, f.err
}

func (f receiptInputFailure) Validate(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug, *pipelinespec.Pipeline) (*pipelinesvc.PipelineValidationResult, error) {
	return nil, f.err
}

func (f receiptInputFailure) FindByDataSourceSlug(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*datasources.SchemaMetadata, error) {
	return nil, f.err
}

type receiptDeploymentChange struct {
	deploymentReader
	reads      int
	failAt     int
	versionErr error
	err        error
}

func (r *receiptDeploymentChange) FindDeployment(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*pipelinesrepo.PipelineDeployment, error) {
	r.reads++
	if r.reads == r.failAt {
		return nil, r.err
	}
	return r.deployment, nil
}

func (r *receiptDeploymentChange) FindVersionBySpecHash(ctx context.Context, db postgres.DBTX, org, project, pipeline slug.Slug, hash string) (*pipelinesrepo.PipelineVersion, error) {
	if r.versionErr != nil {
		return nil, r.versionErr
	}
	return r.deploymentReader.FindVersionBySpecHash(ctx, db, org, project, pipeline, hash)
}

func TestReceiptCompilationRejectsUnavailableInputs(t *testing.T) {
	t.Parallel()
	for _, stage := range []string{"pipeline", "validation", "bindings", "secrets", "schema", "invalid schema", "deployment", "version", "locked deployment", "removed deployment"} {
		t.Run(stage, func(t *testing.T) {
			s, repo, _, _, now := newOperationalFixture(t)
			repo.target.CompareDeployed = true
			f := receiptInputFailure{receiptFixtureError(stage)}
			deployment := &receiptDeploymentChange{deploymentReader: deploymentReader{deployment: &pipelinesrepo.PipelineDeployment{Revision: 1, DeployedAt: now, PipelineSourcePath: repo.target.PipelinePath, CurrentVersionSpecHash: repo.target.SpecHash}}, err: f.err}
			s.base.deployments = deployment
			switch stage {
			case "pipeline":
				repo.target.CanonicalSpec = json.RawMessage("{")
			case "validation":
				s.base.validator = f
			case "bindings":
				s.base.bindings = f
			case "secrets":
				s.base.secrets = f
			case "schema":
				s.base.schemas = f
			case "invalid schema":
				s.base.schemas = schemaReader{metadata: &datasources.SchemaMetadata{SchemaData: json.RawMessage("{")}}
			case "version":
				deployment.versionErr = f.err
			case "deployment":
				deployment.failAt = 1
			case "locked deployment":
				deployment.failAt = 2
			case "removed deployment":
				deployment.failAt = 2
				deployment.err = pipelinesrepo.ErrPipelineDeploymentNotFound
			}
			got, err := s.Compile(t.Context(), "acme", "candidate-1")
			switch stage {
			case "pipeline":
				require.ErrorContains(t, err, "load proof candidate pipeline")
			case "invalid schema":
				var syntax *json.SyntaxError
				require.ErrorAs(t, err, &syntax)
			case "removed deployment":
				require.ErrorIs(t, err, xerror.ExecutionUnavailable())
			default:
				require.ErrorIs(t, err, f.err)
			}
			require.Nil(t, got)
			require.Empty(t, repo.created)
		})
	}
}

func TestReceiptLiveReuseRequiresCurrentDeployment(t *testing.T) {
	t.Parallel()
	s, repo, _, _, _ := newOperationalFixture(t)
	repo.target.CompareDeployed = true
	repo.stored.Value.Candidate.CompilerVersion = LiveCompilerVersion
	repo.stored.Value.DeployedCompatibility = &model.ProofDeployedCompatibility{PipelineSlug: "orders"}
	got, err := s.Compile(t.Context(), "acme", "candidate-1")
	require.NoError(t, err)
	require.Same(t, repo.stored, got)
	failure := receiptFixtureError("deployment lookup")
	s.base.deployments = &receiptDeploymentChange{failAt: 1, err: failure}
	got, err = s.Compile(t.Context(), "acme", "candidate-1")
	require.ErrorIs(t, err, failure)
	require.Nil(t, got)
	require.Empty(t, repo.created)
}

func TestReceiptDriftUsesValidationOutcomeAndSafeLocations(t *testing.T) {
	t.Parallel()
	validation := &pipelinesvc.PipelineValidationResult{Valid: true, ImpactReport: &pipelinesvc.DriftImpactReport{}}
	deployed := &pipelinesrepo.PipelineDeployment{CurrentVersionSpecHash: "previous"}
	claim := deploymentClaim(deployed, validation, "current", model.ProofEvidenceReference{}, time.Unix(1, 0))
	require.Equal(t, model.ProofVerdictPassed, claim.Verdict)
	validation.Valid = false
	for _, field := range []string{"steps[private", "steps[-1].query"} {
		validation.Diagnostics = []pipelinesvc.PipelineValidationDiagnostic{{Code: "PIPELINE_INVALID_INPUT", Field: field}}
		claim = deploymentClaim(deployed, validation, "current", model.ProofEvidenceReference{}, time.Unix(1, 0))
		require.Equal(t, model.ProofVerdictFailed, claim.Verdict)
		require.Len(t, claim.Diagnostics, 1)
		require.Contains(t, claim.Diagnostics[0].Summary, "spec")
		require.NotContains(t, claim.Diagnostics[0].Summary, field)
	}
}

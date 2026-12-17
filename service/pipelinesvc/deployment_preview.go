package pipelinesvc

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/connector/s3"
	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/jsonvalue"
	pipelinevars "github.com/Braidplane/braidplane-core/pkg/pipeline/runtime"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	pipelinevalidate "github.com/Braidplane/braidplane-core/pkg/pipeline/validate"
	"github.com/Braidplane/braidplane-core/pkg/resourcescope"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	pipelinesrepo "github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/postgres/proofreceipts"
	"github.com/Braidplane/braidplane-core/postgres/queries"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcerefssvc"
)

var (
	ErrDeploymentPreviewStale            = xerror.New(xerror.KindAlreadyExists, "PIPELINE_DEPLOYMENT_PREVIEW_STALE", "Deployment targets changed. Review a new preview before deploying.")
	ErrDelegatedDeploymentReviewRequired = xerror.New(xerror.KindForbidden, "DELEGATED_DEPLOYMENT_REVIEW_REQUIRED", "Confirm a flat deployment with an exact preview digest and revision.")
	ErrDeploymentArtifactUnavailable     = xerror.New(xerror.KindUnavailable, "DEPLOYMENT_ARTIFACT_UNAVAILABLE", "Artifact handoff is unavailable on this installation.")
	ErrDeploymentPreviewDenied           = xerror.New(xerror.KindForbidden, "PIPELINE_DEPLOYMENT_TARGET_FORBIDDEN", "Access to a deployment target or operation is denied.")
	ErrDeploymentPreviewUnavailable      = xerror.New(xerror.KindInvalidInput, "PIPELINE_DEPLOYMENT_PREVIEW_UNAVAILABLE", "The selected deployment targets could not be resolved.")
)

// DeploymentPreviewAccess is supplied by the transport and runs in the deployment transaction.
type DeploymentPreviewAccess func(ctx context.Context, dataSource, operation slug.Slug, retained bool) error

type PipelineDeploymentPreview struct {
	CandidateSpecHash, CurrentSpecHash, Digest, CurrentTargetsStatus string
	DeploymentRevision                                               int64
	Targets                                                          []DeploymentPreviewTarget
	Changes                                                          []DeploymentPreviewChange
	ReferenceExpansions                                              []datasourcerefssvc.ReviewedRefExpansion
}

type DeploymentPreviewTarget struct {
	Step, LogicalRef, DataSource, Operation                slug.Slug
	Role, DataSourceType, OperationType, OperationRevision string
}

type DeploymentPreviewChange struct {
	Kind          string
	Before, After *DeploymentPreviewTarget
}

type deploymentPreviewState struct {
	Target                          DeploymentPreviewTarget
	BindingRevision                 string
	SourceRevision                  int64
	SourceCreatedAt                 time.Time
	ConfigDigest, DeclarationDigest string
}

type deploymentPreviewCandidate struct {
	plan                  *deploymentplan.Plan
	authored              *pipelinespec.Pipeline
	resolved              *datasourcerefssvc.ResolvedPipeline
	targets               []deploymentPreviewState
	refSyncRequired       bool
	reviewedRefExpansions []datasourcerefssvc.ReviewedRefExpansion
	proof                 *deploymentPreviewProof
}

type deploymentPreviewProof struct {
	SourceID int64
	Receipt  model.ProofReceipt
}

type deploymentPreviewComparison struct {
	Status  string
	Targets []deploymentPreviewState
}

func (s *service) PreviewDeployment(ctx context.Context, org, project, environment, pipeline slug.Slug, req DeployPipelineRequest) (*PipelineDeploymentPreview, error) {
	if req.PreviewAccess == nil || (authorization.DelegatedSource(ctx) == "" && req.ProofReceiptSlug != nil) {
		return nil, ErrDeploymentPreviewDenied
	}
	return postgres.InTx(postgres.WithConsistentSnapshot(ctx), s.txm, func(ctx context.Context, db postgres.DBTX) (*PipelineDeploymentPreview, error) {
		version, err := s.deploymentVersion(ctx, org, project, pipeline, req.SpecHash)
		if err != nil {
			return nil, err
		}
		current, err := s.pipelineStore.FindDeployment(ctx, org, project, environment, pipeline)
		if err != nil && !xerror.Is(err, ErrPipelineDeploymentNotFound) {
			return nil, err
		}
		preview := &PipelineDeploymentPreview{CandidateSpecHash: version.SpecHash}
		if current != nil {
			preview.CurrentSpecHash, preview.DeploymentRevision = current.CurrentVersionSpecHash, current.Revision
		}
		req.ExpectedRevision = &preview.DeploymentRevision
		candidate, err := s.deploymentPreviewCandidate(ctx, db, org, project, environment, version, req, true)
		if err != nil {
			return nil, previewResolutionError(err)
		}
		if err := s.bindReviewedDeploymentProof(ctx, db, ExecutionScope{Org: org, Project: project, Environment: environment, Pipeline: pipeline}, version, current, req, candidate); err != nil {
			return nil, err
		}
		baseline, err := s.deploymentPreviewBaseline(ctx, db, org, project, environment, pipeline, current, req)
		if err != nil {
			return nil, err
		}
		preview.Digest, err = candidate.digest(org, project, environment, version, req, baseline)
		if err != nil {
			return nil, err
		}
		preview.ReferenceExpansions = candidate.reviewedRefExpansions
		preview.Targets = make([]DeploymentPreviewTarget, 0, len(candidate.targets))
		for _, state := range candidate.targets {
			preview.Targets = append(preview.Targets, state.Target)
		}
		preview.Changes = []DeploymentPreviewChange{}
		preview.CurrentTargetsStatus = baseline.Status
		if preview.CurrentTargetsStatus != "unavailable" {
			preview.Changes = deploymentPreviewChanges(baseline.Targets, candidate.targets)
		}
		return preview, nil
	})
}

func (s *service) deploymentVersion(ctx context.Context, org, project, pipeline slug.Slug, hash string) (*pipelinesrepo.PipelineVersion, error) {
	hash = strings.TrimSpace(hash)
	if hash == "" {
		return nil, xerror.InvalidRequired(xerror.PipelineVersion)
	}
	version, err := s.pipelineStore.FindVersionBySpecHash(ctx, org, project, pipeline, hash)
	if xerror.Is(err, pipelinesrepo.ErrPipelineVersionNotFound) {
		return s.findVersionByShortSpecHash(ctx, org, project, pipeline, hash)
	}
	return version, err
}

func deploymentVersionPipeline(version *pipelinesrepo.PipelineVersion, req DeployPipelineRequest) (*pipelinespec.Pipeline, error) {
	if req.CompiledPlanDigest != nil || req.ResolutionDigest != nil {
		return pipelineFromJSON(version.SpecJSONB)
	}
	return pipelineFromVersion(version)
}

func (s *service) deploymentPreviewCandidate(ctx context.Context, db postgres.DBTX, org, project, env slug.Slug, version *pipelinesrepo.PipelineVersion, req DeployPipelineRequest, previewRefSync bool) (*deploymentPreviewCandidate, error) {
	authored, err := deploymentVersionPipeline(version, req)
	if err != nil {
		return nil, err
	}
	if err := pipelinevalidate.Validate(authored); err != nil {
		return nil, err
	}

	candidate := &deploymentPreviewCandidate{authored: authored}
	resolveRefs := func(executable *pipelinespec.Pipeline) (*datasourcerefssvc.ResolvedPipeline, error) {
		if !previewRefSync || s.dataSourceRefResolver == nil {
			return s.resolveDeploymentRefs(ctx, org, project, env, executable)
		}
		resolved, err := s.dataSourceRefResolver.PreviewPipelineDataSourceRefs(ctx, org, project, env, authored, executable, req.PreviewDigest != nil, req.ProtectedEnvironmentConfirmation)
		if resolved != nil {
			candidate.refSyncRequired = resolved.RefSyncRequired
			candidate.reviewedRefExpansions = resolved.ReviewedRefExpansions
		}
		return resolved, err
	}
	plan, err := s.prepareDeploymentResolution(ctx, db, org, project, env, version, req, false, resolveRefs)
	if err != nil {
		return nil, err
	}
	candidate.plan = plan
	if plan != nil {
		candidate.targets, err = s.deploymentPreviewTargets(ctx, db, org, project, env, plan.Pipeline, plan.Targets, plan, req)
		if err == nil && plan.Pipeline.UsesArtifactHandoff() && authorization.DelegatedSource(ctx) != "" {
			digest, err := s.reviewArtifactQualificationDigest(ctx, db, plan)
			if err != nil {
				return nil, err
			}
			// Older resolutions can be reviewed against current qualified storage.
			// A resolution that already pins qualification must still match it.
			if plan.ArtifactQualificationDigest != "" && plan.ArtifactQualificationDigest != digest {
				return nil, ErrDeploymentPreviewDenied
			}
			plan.ArtifactQualificationDigest = digest
		}
		return candidate, err
	}
	if err := lockDeploymentPreviewVariables(ctx, db, org, authored, req); err != nil {
		return nil, err
	}
	resolved, err := resolveRefs(authored)
	if err != nil {
		return nil, err
	}
	if resolved == nil || resolved.Pipeline == nil {
		return nil, ErrDeploymentPreviewUnavailable
	}
	candidate.resolved = resolved
	candidate.targets, err = s.deploymentPreviewTargets(ctx, db, org, project, env, resolved.Pipeline, previewFlatBindings(resolved), nil, req)
	return candidate, err
}

func lockDeploymentPreviewVariables(ctx context.Context, db postgres.DBTX, org slug.Slug, pipeline *pipelinespec.Pipeline, req DeployPipelineRequest) error {
	if req.PreviewDigest == nil || len(pipelinevars.EnvironmentKeys(pipeline)) == 0 {
		return nil
	}
	_, err := dbgen.New(db).LockDeploymentPreviewRuntimeVariables(ctx, org)
	return err
}

func previewFlatBindings(resolved *datasourcerefssvc.ResolvedPipeline) []deploymentplan.Target {
	targets := make([]deploymentplan.Target, 0, len(resolved.Resolutions))
	for _, step := range resolved.Pipeline.Steps {
		operation := deploymentStepOperationFor(step)
		if operation.source == "" {
			continue
		}
		if len(targets) >= len(resolved.Resolutions) {
			return nil
		}
		binding := resolved.Resolutions[len(targets)]
		targets = append(targets, deploymentplan.Target{
			Step: step.Slug, Role: operation.role, DataSource: binding.DataSourceSlug,
			Reference: binding.RefSlug, BindingRevision: binding.BindingRevision,
		})
	}
	return targets
}

type deploymentStepOperation struct {
	role, family      string
	source, operation slug.Slug
	declaration       any
}

func deploymentStepOperationFor(step pipelinespec.Step) deploymentStepOperation {
	if query := step.Query; query != nil {
		return deploymentStepOperation{"query", query.OperationType, query.DataSourceSlug, query.OperationRef, query}
	}
	if sink := step.Sink; sink != nil {
		return deploymentStepOperation{"sink", sink.OperationType, sink.DataSourceSlug, sink.OperationRef, sink}
	}
	return deploymentStepOperation{}
}

func (s *service) deploymentPreviewTargets(ctx context.Context, db postgres.DBTX, org, project, environment slug.Slug, pipeline *pipelinespec.Pipeline, bindings []deploymentplan.Target, plan *deploymentplan.Plan, req DeployPipelineRequest) ([]deploymentPreviewState, error) {
	type key struct {
		step slug.Slug
		role string
	}
	byStep := make(map[key]deploymentplan.Target, len(bindings))
	for _, binding := range bindings {
		byStep[key{binding.Step, binding.Role}] = binding
	}
	operations := map[key]contractplan.Operation{}
	if plan != nil {
		compiled, err := contractplan.Read(plan.CompiledPlan, plan.CompiledDigest)
		if err != nil {
			return nil, err
		}
		for _, operation := range compiled.Operations {
			operations[key{operation.Step, operation.Role}] = operation
		}
	}
	var targets []deploymentPreviewState
	for _, step := range pipeline.Steps {
		operation := deploymentStepOperationFor(step)
		if operation.source == "" {
			continue
		}
		stepKey := key{step.Slug, operation.role}
		binding, exists := byStep[stepKey]
		if !exists || binding.DataSource != operation.source {
			return nil, ErrDeploymentPreviewUnavailable
		}
		if plan != nil && req.PreviewDigest != nil && authorization.DelegatedSource(ctx) != "" {
			if _, err := dbgen.New(db).LockReviewedCompiledDeploymentCredential(ctx, dbgen.LockReviewedCompiledDeploymentCredentialParams{
				OrgSlug: org, DataSourceSlug: binding.DataSource,
			}); err != nil {
				return nil, err
			}
		}
		pin, pinned := operations[stepKey]
		state, err := s.deploymentPreviewTarget(ctx, db, org, project, environment, pipeline.Metadata.Slug, binding, operation, pin, pinned, req)
		if err != nil {
			return nil, err
		}
		targets = append(targets, state)
	}
	return targets, nil
}

func (s *service) deploymentPreviewTarget(ctx context.Context, db postgres.DBTX, org, project, environment, pipeline slug.Slug, binding deploymentplan.Target, operation deploymentStepOperation, pin contractplan.Operation, pinned bool, req DeployPipelineRequest) (deploymentPreviewState, error) {
	if err := req.PreviewAccess(ctx, binding.DataSource, "", false); err != nil {
		return deploymentPreviewState{}, err
	}
	if pinned {
		operation.operation = pin.Slug
	}
	delegatedPin := pinned && authorization.DelegatedSource(ctx) != ""
	if operation.operation != "" {
		if err := req.PreviewAccess(ctx, binding.DataSource, operation.operation, pinned && !delegatedPin); err != nil {
			return deploymentPreviewState{}, err
		}
	}
	if req.PreviewDigest != nil {
		locked, err := dbgen.New(db).LockDeploymentPreviewBinding(ctx, dbgen.LockDeploymentPreviewBindingParams{
			OrgSlug: org, ProjectSlug: project, EnvironmentSlug: environment,
			PipelineSlug: pipeline, ReferenceSlug: binding.Reference,
		})
		if err != nil {
			return deploymentPreviewState{}, err
		}
		if locked.Slug != binding.DataSource {
			return deploymentPreviewState{}, ErrDeploymentPreviewStale
		}
	}
	ds, err := s.dataSourceService.FindBySlug(ctx, org, binding.DataSource)
	if err != nil {
		return deploymentPreviewState{}, err
	}
	var operationRevision string
	if req.PreviewDigest != nil && operation.operation != "" && (!pinned || delegatedPin) {
		_, err := dbgen.New(db).LockDeploymentPreviewOperation(ctx, dbgen.LockDeploymentPreviewOperationParams{
			OrgSlug: org, DataSourceSlug: binding.DataSource, OperationSlug: operation.operation,
		})
		if err != nil {
			return deploymentPreviewState{}, err
		}
	}
	if delegatedPin {
		saved, err := queries.New().FindSnapshot(ctx, db, org, binding.DataSource, operation.operation)
		if err != nil {
			return deploymentPreviewState{}, err
		}
		if !previewOperationMatchesSnapshot(pin, saved, ds.Config) {
			return deploymentPreviewState{}, ErrDeploymentPreviewDenied
		}
	}
	if pinned {
		operationRevision = pin.Revision
	} else if operation.operation != "" {
		saved, err := s.queryExecutor.FindBySlug(ctx, org, binding.DataSource, operation.operation)
		if err != nil {
			return deploymentPreviewState{}, err
		}
		operationRevision = saved.UpdatedAt.UTC().Format(time.RFC3339Nano)
	}
	role := "read"
	if operation.role == "sink" {
		role = "write"
	}
	configDigest := binding.ConfigDigest
	if configDigest == "" {
		// Flat deployments also support sources that cannot be pinned.
		configDigest, _ = connector.PublicConfigDigest(ds.Type, ds.Config)
	}
	raw, err := json.Marshal(operation.declaration)
	if err != nil {
		return deploymentPreviewState{}, err
	}
	family := operation.family
	if family == "" {
		family = ds.Type.String()
	}
	return deploymentPreviewState{
		Target: DeploymentPreviewTarget{
			Step: binding.Step, LogicalRef: binding.Reference, DataSource: binding.DataSource, Operation: operation.operation,
			Role: role, DataSourceType: ds.Type.String(), OperationType: family, OperationRevision: operationRevision,
		},
		BindingRevision: binding.BindingRevision, SourceRevision: ds.ConnectionRevision, SourceCreatedAt: ds.CreatedAt,
		ConfigDigest: configDigest, DeclarationDigest: fmt.Sprintf("%x/%s", sha256.Sum256(raw), pin.Digest),
	}, nil
}

// A pin contains a logical reference and no saved query row identity.
func previewOperationMatchesSnapshot(pin contractplan.Operation, saved *queries.OperationSnapshot, config json.RawMessage) bool {
	if saved.DataSourceType != pin.DataSourceType || saved.UpdatedAt.UTC().Format(time.RFC3339Nano) != pin.Revision {
		return false
	}
	var snapshot struct {
		Data                  json.RawMessage      `json:"data"`
		Parameters            json.RawMessage      `json:"parameters"`
		ExpectedInputContract json.RawMessage      `json:"expected_input_contract"`
		ExpectedInputRef      json.RawMessage      `json:"expected_input_contract_ref"`
		OutputContract        json.RawMessage      `json:"output_contract"`
		OutputRef             json.RawMessage      `json:"output_contract_ref"`
		ResourceScope         *resourcescope.Scope `json:"resource_scope"`
	}
	if err := json.Unmarshal(pin.Content, &snapshot); err != nil {
		return false
	}
	for _, values := range [][2]json.RawMessage{
		{snapshot.Data, saved.Data},
		{snapshot.Parameters, saved.Parameters},
		{snapshot.ExpectedInputContract, saved.ExpectedInputContract},
		{snapshot.ExpectedInputRef, saved.ExpectedInputContractRef},
		{snapshot.OutputContract, saved.OutputContract},
		{snapshot.OutputRef, saved.OutputContractRef},
	} {
		var retained, live any
		if (len(values[0]) > 0 && jsonvalue.Unmarshal(values[0], &retained) != nil) ||
			(len(values[1]) > 0 && jsonvalue.Unmarshal(values[1], &live) != nil) || !reflect.DeepEqual(retained, live) {
			return false
		}
	}
	return snapshot.ResourceScope == nil ||
		pin.DataSourceType == model.DataSourceTypeS3 && matchesPinnedS3Source(config, *snapshot.ResourceScope)
}

func matchesPinnedS3Source(config json.RawMessage, scope resourcescope.Scope) bool {
	var source s3.Config
	return json.Unmarshal(config, &source) == nil && s3.MatchesResourceScope(source, scope)
}

func (s *service) deploymentPreviewBaseline(ctx context.Context, db postgres.DBTX, org, project, environment, pipeline slug.Slug, current *pipelinesrepo.PipelineDeployment, review DeployPipelineRequest) (deploymentPreviewComparison, error) {
	if current == nil {
		return deploymentPreviewComparison{Status: "no_deployment"}, nil
	}
	baseline, err := s.resolveDeploymentPreviewBaseline(ctx, db, org, project, environment, pipeline, current, review)
	if err != nil {
		if xerror.Is(err, context.Canceled) || xerror.Is(err, context.DeadlineExceeded) {
			return deploymentPreviewComparison{}, err
		}
		// A missing row is represented by the baseline status and compared in the digest.
		if current.CurrentResolutionDigest == nil && review.PreviewDigest != nil && !xerror.Is(err, pgx.ErrNoRows) && xerror.Is(reviewedDeploymentError(err), ErrDeploymentPreviewStale) {
			return deploymentPreviewComparison{}, ErrDeploymentPreviewStale
		}
		// A candidate can be reviewed when the baseline is unavailable.
		return deploymentPreviewComparison{Status: "unavailable"}, nil
	}
	return baseline, nil
}

func (s *service) resolveDeploymentPreviewBaseline(ctx context.Context, db postgres.DBTX, org, project, environment, pipeline slug.Slug, current *pipelinesrepo.PipelineDeployment, review DeployPipelineRequest) (deploymentPreviewComparison, error) {
	req := DeployPipelineRequest{PreviewAccess: review.PreviewAccess}
	if digest := current.CurrentResolutionDigest; digest != nil {
		if authorization.DelegatedSource(ctx) != "" {
			return deploymentPreviewComparison{Status: "unavailable"}, nil
		}
		raw, err := s.resolutions.Find(ctx, db, org, project, environment, pipeline, *digest)
		if err != nil {
			return deploymentPreviewComparison{}, err
		}
		plan, err := deploymentplan.Read(raw, *digest)
		if err != nil || !plan.Matches(org, project, environment, pipeline) {
			return deploymentPreviewComparison{}, deploymentplan.ErrInvalid.With(err)
		}
		targets, err := s.deploymentPreviewTargets(ctx, db, org, project, environment, plan.Pipeline, plan.Targets, plan, req)
		return deploymentPreviewComparison{Status: "pinned", Targets: targets}, err
	}
	version, err := s.pipelineStore.FindVersionBySpecHash(ctx, org, project, pipeline, current.CurrentVersionSpecHash)
	if err != nil {
		return deploymentPreviewComparison{}, err
	}
	req.PreviewDigest = review.PreviewDigest
	baseline, err := s.deploymentPreviewCandidate(ctx, db, org, project, environment, version, req, false)
	if err != nil {
		return deploymentPreviewComparison{}, err
	}
	return deploymentPreviewComparison{Status: "live", Targets: baseline.targets}, nil
}

func (s *service) bindReviewedDeploymentProof(ctx context.Context, db postgres.DBTX, scope ExecutionScope, version *pipelinesrepo.PipelineVersion, current *pipelinesrepo.PipelineDeployment, req DeployPipelineRequest, candidate *deploymentPreviewCandidate) error {
	if authorization.DelegatedSource(ctx) == "" || req.ProofReceiptSlug == nil {
		return nil
	}
	if candidate.plan != nil {
		return ErrProofReceiptLinkMismatch
	}
	if err := authorization.CheckPipelineInputRead(ctx, scope.Org, authorization.Input{
		Resource: model.ResourcePipelines, CheckPurpose: "receipt",
		Target: model.AuthorizationTarget{Kind: "proof_receipts", Slug: *req.ProofReceiptSlug, ProjectSlug: scope.Project, EnvironmentSlug: scope.Environment},
	}); err != nil {
		return err
	}
	receipt, err := s.proofLinks.FindBySlug(ctx, db, scope.Org, scope.Project, scope.Environment, *req.ProofReceiptSlug)
	if xerror.Is(err, proofreceipts.ErrReceiptNotFound) {
		return ErrProofReceiptLinkMismatch
	}
	if err != nil {
		return err
	}
	if receipt.SourceSlug == "" || receipt.SourceID <= 0 {
		return ErrDeploymentPreviewDenied
	}
	if err := authorization.CheckPipelineInputRead(ctx, scope.Org, authorization.Input{
		Resource:         model.ResourceDataSources,
		Target:           model.AuthorizationTarget{Kind: "datasources", Slug: receipt.SourceSlug},
		ExpectedTargetID: fmt.Sprintf("datasources:%d", receipt.SourceID),
	}); err != nil {
		return err
	}
	if receipt.Value.Operational != nil {
		return ErrProofReceiptLinkMismatch
	}
	if comparison := receipt.Value.DeployedCompatibility; comparison != nil {
		if current == nil || comparison.Impact == nil || comparison.PipelineSlug != scope.Pipeline ||
			current.PipelineSourcePath != receipt.Value.Candidate.PipelinePath ||
			!comparison.MatchesDeployment(current.Revision, current.CurrentVersionSpecHash, current.DeployedAt) {
			return ErrProofReceiptLinkMismatch
		}
	}
	if req.PreviewDigest != nil {
		if _, err := dbgen.New(db).LockReviewedDeploymentProof(ctx, dbgen.LockReviewedDeploymentProofParams{
			OrgSlug: scope.Org, ReceiptSlug: *req.ProofReceiptSlug, SourceID: receipt.SourceID,
		}); err != nil {
			return err
		}
	}
	spec, err := s.pipelineStore.FindSpec(ctx, scope.Org, scope.Project, scope.Pipeline)
	if err != nil {
		return err
	}
	binding, err := proofBindingFingerprint(candidate.resolved)
	if err != nil {
		return err
	}
	capability, err := proofCapabilityFingerprint(candidate.authored, candidate.resolved)
	if err != nil {
		return err
	}
	if !proofReceiptMatchesDeployment(receipt, scope.Org, scope.Project, scope.Environment, version, spec, binding, capability) {
		return ErrProofReceiptLinkMismatch
	}
	candidate.proof = &deploymentPreviewProof{SourceID: receipt.SourceID, Receipt: receipt.Value}
	return nil
}

func (candidate *deploymentPreviewCandidate) digest(org, project, environment slug.Slug, version *pipelinesrepo.PipelineVersion, req DeployPipelineRequest, baseline deploymentPreviewComparison) (string, error) {
	type inputRevision struct {
		Key, Type, Revision string
		AuthorityDigest     string `json:"authorityDigest,omitempty"`
	}
	guard := struct {
		Scope                        [4]slug.Slug
		Version                      string
		VersionID                    int64
		DeploymentRevision           int64
		Compiled, Rollback           *string
		Executable                   string
		Targets                      []deploymentPreviewState
		Inputs                       []inputRevision
		RefreshRuntimeInputAuthority bool   `json:"refreshRuntimeInputAuthority,omitempty"`
		FreshResolution              string `json:"freshResolution,omitempty"`
		Baseline                     deploymentPreviewComparison
		RefSyncRequired              bool
		ReviewedRefExpansions        []datasourcerefssvc.ReviewedRefExpansion `json:"refExpansions,omitempty"`
		Proof                        *deploymentPreviewProof                  `json:"proof,omitempty"`
		ArtifactQualification        string                                   `json:"artifactQualification,omitempty"`
	}{
		Scope:   [4]slug.Slug{org, project, environment, version.PipelineSlug},
		Version: version.SpecHash, VersionID: version.ID, DeploymentRevision: *req.ExpectedRevision,
		Compiled: req.CompiledPlanDigest, Rollback: req.ResolutionDigest, Targets: candidate.targets, Baseline: baseline,
		RefreshRuntimeInputAuthority: req.RefreshRuntimeInputAuthority,
		RefSyncRequired:              candidate.refSyncRequired, ReviewedRefExpansions: candidate.reviewedRefExpansions, Proof: candidate.proof,
	}
	var inputs []deploymentplan.Input
	if candidate.plan != nil {
		inputs, guard.Executable = candidate.plan.Inputs, candidate.plan.CompiledDigest
		guard.ArtifactQualification = candidate.plan.ArtifactQualificationDigest
		if req.ResolveCurrentRuntimeInputs {
			_, digest, err := deploymentplan.Encode(*candidate.plan)
			if err != nil {
				return "", err
			}
			guard.FreshResolution = digest
		}
	} else {
		inputs = candidate.resolved.Inputs
	}
	for _, input := range inputs {
		guard.Inputs = append(guard.Inputs, inputRevision{input.Key, input.Type.String(), input.Revision, input.AuthorityDigest})
	}
	raw, err := json.Marshal(guard)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("sha256:%x", sha256.Sum256(raw)), nil
}

func confirmAdditionalProtectedReferenceEnvironments(expansions []datasourcerefssvc.ReviewedRefExpansion, confirmations []slug.Slug) error {
	required := make(map[slug.Slug]struct{})
	for _, expansion := range expansions {
		for _, environment := range expansion.AdditionalProtectedEnvironments {
			required[environment] = struct{}{}
		}
	}
	if len(required) != len(confirmations) {
		return datasourcerefssvc.ErrReviewedRefExpansionProtected
	}
	for _, environment := range confirmations {
		if _, ok := required[environment]; !ok {
			return datasourcerefssvc.ErrReviewedRefExpansionProtected
		}
		delete(required, environment)
	}
	return nil
}

func deploymentPreviewChanges(before, after []deploymentPreviewState) []DeploymentPreviewChange {
	type key struct {
		step slug.Slug
		role string
	}
	prior := make(map[key]deploymentPreviewState, len(before))
	for _, state := range before {
		prior[key{state.Target.Step, state.Target.Role}] = state
	}
	changes := []DeploymentPreviewChange{}
	for _, state := range after {
		targetKey := key{state.Target.Step, state.Target.Role}
		old, exists := prior[targetKey]
		delete(prior, targetKey)
		switch {
		case !exists:
			changes = append(changes, DeploymentPreviewChange{Kind: "added", After: &state.Target})
		case old.Target != state.Target || old.ConfigDigest != state.ConfigDigest || old.DeclarationDigest != state.DeclarationDigest:
			changes = append(changes, DeploymentPreviewChange{Kind: "changed", Before: &old.Target, After: &state.Target})
		}
	}
	for _, state := range before {
		if _, removed := prior[key{state.Target.Step, state.Target.Role}]; removed {
			changes = append(changes, DeploymentPreviewChange{Kind: "removed", Before: &state.Target})
		}
	}
	return changes
}

func previewResolutionError(err error) error {
	if xerror.Is(err, datasourcerefssvc.ErrReviewedRefExpansionBindingUnavailable) || xerror.Is(err, ErrDeploymentPreviewDenied) ||
		xerror.Is(err, ErrDeploymentArtifactUnavailable) || xerror.Is(err, ErrProjectEnvironmentNotFound) ||
		xerror.Is(err, context.Canceled) || xerror.Is(err, context.DeadlineExceeded) {
		return err
	}
	var failure *xerror.Error
	if xerror.As(err, &failure) && (failure.Kind() == xerror.KindInternal || failure.Kind() == xerror.KindForbidden) {
		return err
	}
	if diagnostic, ok := datasourcerefssvc.AsResolutionDiagnostic(err); ok {
		if diagnostic.RefExpansionRequiresConfirmation {
			return ErrDeploymentPreviewUnavailable.WithPublicDetail(fmt.Sprintf("Update the contract for reference %s with protected environment confirmation before reviewing again.", diagnostic.DataSourceRefSlug))
		}
		if xerror.Is(err, datasourcerefssvc.ErrDataSourceRefNotFound) || xerror.Is(err, datasourcerefssvc.ErrDataSourceBindingNotFound) {
			return ErrDeploymentPreviewUnavailable.WithPublicDetail(fmt.Sprintf("Set up reference %s before reviewing again. Create it for this pipeline if needed, then bind it to an authorized data source in the selected environment.", diagnostic.DataSourceRefSlug))
		}
		return ErrDeploymentPreviewUnavailable.WithPublicDetail(fmt.Sprintf("Check binding %s for the selected environment.", diagnostic.DataSourceRefSlug))
	}
	return ErrDeploymentPreviewUnavailable
}

func lockDeploymentEnvironment(ctx context.Context, tx postgres.DBTX, org, project, environment slug.Slug) (*model.ProjectEnvironmentProtection, error) {
	row, err := dbgen.New(tx).LockBindingEnvironmentProtection(ctx, dbgen.LockBindingEnvironmentProtectionParams{
		OrgSlug: org, ProjectSlug: project, EnvironmentSlug: environment,
	})
	if err != nil {
		return nil, err
	}
	return &model.ProjectEnvironmentProtection{EnvironmentSlug: row.EnvironmentSlug, Protected: row.Protected}, nil
}

func deploymentPreviewConfirmationError(err error) error {
	err = reviewedDeploymentError(err)
	var failure *xerror.Error
	if xerror.As(err, &failure) {
		kind := failure.Kind()
		if kind == xerror.KindInvalidInput || kind == xerror.KindNotFound || kind == xerror.KindAlreadyExists {
			return ErrDeploymentPreviewStale
		}
	}
	return err
}

func reviewedDeploymentError(err error) error {
	var pgErr *pgconn.PgError
	if xerror.Is(err, ErrPipelineDeploymentConflict) || xerror.Is(err, pgx.ErrNoRows) ||
		xerror.As(err, &pgErr) && (pgErr.Code == "40001" || pgErr.Code == "40P01" || pgErr.Code == "55P03") {
		return ErrDeploymentPreviewStale
	}
	return err
}

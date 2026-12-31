package pipelinesvc

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"

	"github.com/jackc/pgx/v5"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/postgresreceipt"
	pipelineruntimevars "github.com/Braidplane/braidplane-core/pkg/pipeline/runtime"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	pipelinevalidate "github.com/Braidplane/braidplane-core/pkg/pipeline/validate"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	"github.com/Braidplane/braidplane-core/postgres/deploymentresolutions"
	pipelinesrepo "github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcerefssvc"
)

// resolveDeployment never chooses a compiled plan by authored hash. Rollback
// reloads the old bytes and revalidates them without changing any run state.
func (s *service) resolveDeployment(ctx context.Context, db postgres.DBTX, org, project, environment slug.Slug, version *pipelinesrepo.PipelineVersion, req DeployPipelineRequest, revalidateOnly bool) (string, error) {
	resolveRefs := func(pipeline *pipelinespec.Pipeline) (*datasourcerefssvc.ResolvedPipeline, error) {
		return s.resolveDeploymentRefs(ctx, org, project, environment, pipeline)
	}
	plan, err := s.prepareDeploymentResolution(ctx, db, org, project, environment, version, req, revalidateOnly, resolveRefs)
	if err != nil || plan == nil {
		return "", err
	}
	return s.storeDeploymentResolution(ctx, db, org, project, environment, version.PipelineSlug, plan, req, revalidateOnly)
}

func (s *service) resolveDeploymentRefs(ctx context.Context, org, project, environment slug.Slug, pipeline *pipelinespec.Pipeline) (*datasourcerefssvc.ResolvedPipeline, error) {
	if s.dataSourceRefResolver == nil {
		return nil, nil //nolint:nilnil // Older service wiring may omit the resolver.
	}
	return s.dataSourceRefResolver.ResolvePipelineDataSourceRefs(ctx, org, project, environment, pipeline)
}

// deploymentBindings joins each authored reference to its environment binding.
// Several references can select one source, so neither the source slug nor
// the order of the resolutions identifies the reference.
func deploymentBindings(portable *pipelinespec.Pipeline, resolved *datasourcerefssvc.ResolvedPipeline) ([]deploymentplan.Target, error) {
	if portable == nil || resolved == nil || resolved.Pipeline == nil ||
		portable.Metadata.Slug != resolved.Pipeline.Metadata.Slug || len(portable.Steps) != len(resolved.Pipeline.Steps) {
		return nil, deploymentplan.ErrInvalid
	}
	byRef := make(map[slug.Slug]model.ResolvedPipelineDataSourceRef, len(resolved.Resolutions))
	for _, binding := range resolved.Resolutions {
		previous, found := byRef[binding.RefSlug]
		if binding.PipelineSlug != portable.Metadata.Slug || binding.RefSlug == "" || binding.DataSourceSlug == "" || found && previous != binding {
			return nil, deploymentplan.ErrInvalid
		}
		byRef[binding.RefSlug] = binding
	}
	var targets []deploymentplan.Target
	for i, step := range portable.Steps {
		executable := resolved.Pipeline.Steps[i]
		authored, bound := deploymentStepOperationFor(step), deploymentStepOperationFor(executable)
		if step.Slug != executable.Slug || step.Kind != executable.Kind || authored.role != bound.role {
			return nil, deploymentplan.ErrInvalid
		}
		if authored.source == "" && bound.source == "" {
			continue
		}
		binding, found := byRef[authored.source]
		if !found || binding.DataSourceSlug != bound.source {
			return nil, deploymentplan.ErrInvalid
		}
		targets = append(targets, deploymentplan.Target{
			Step: step.Slug, Role: authored.role, Reference: binding.RefSlug,
			DataSource: binding.DataSourceSlug, BindingRevision: binding.BindingRevision,
		})
	}
	return targets, nil
}

func (s *service) storeDeploymentResolution(ctx context.Context, db postgres.DBTX, org, project, environment, pipeline slug.Slug, plan *deploymentplan.Plan, req DeployPipelineRequest, revalidateOnly bool) (string, error) {
	materialization, id, err := deploymentplan.Encode(*plan)
	if err != nil {
		return "", err
	}
	if req.ResolutionDigest != nil && revalidateOnly && id != *req.ResolutionDigest {
		return "", deploymentplan.ErrInvalid
	}
	if !revalidateOnly {
		stored, err := s.resolutions.Create(ctx, db, org, project, environment, pipeline, plan.TemplateDigest, id, materialization)
		if xerror.Is(err, deploymentresolutions.ErrNotFound) {
			stored, err = s.resolutions.Find(ctx, db, org, project, environment, pipeline, id)
		}
		if err != nil {
			return "", err
		}
		if !bytes.Equal(stored, materialization) {
			return "", deploymentplan.ErrInvalid
		}
	}
	return id, nil
}

func (s *service) prepareDeploymentResolution(ctx context.Context, db postgres.DBTX, org, project, environment slug.Slug, version *pipelinesrepo.PipelineVersion, req DeployPipelineRequest, revalidateOnly bool, resolveRefs func(*pipelinespec.Pipeline) (*datasourcerefssvc.ResolvedPipeline, error)) (*deploymentplan.Plan, error) {
	delegated := authorization.DelegatedSource(ctx) != ""
	reviewedRetained := req.ResolutionDigest != nil && delegated && !revalidateOnly
	delegatedRollback := reviewedRetained && !req.ResolveCurrentRuntimeInputs
	if req.ResolveCurrentRuntimeInputs && !delegated {
		return nil, ErrDeploymentPreviewDenied
	}
	if req.ResolveCurrentRuntimeInputs && (req.ResolutionDigest == nil || req.PreviewAccess == nil || revalidateOnly || req.SourceEnvironmentSlug != nil) {
		return nil, deploymentplan.ErrInvalid
	}
	if req.RefreshRuntimeInputAuthority && (!delegatedRollback || req.PreviewAccess == nil) {
		return nil, deploymentplan.ErrInvalid
	}
	if req.CompiledPlanDigest == nil && req.ResolutionDigest == nil {
		if len(req.ResolutionInputs) > 0 {
			return nil, deploymentplan.ErrInvalid
		}
		pipeline, err := pipelineFromVersion(version)
		if err != nil {
			return nil, err
		}
		if postgresreceipt.Enabled(pipeline) {
			return nil, postgresreceipt.ErrDisabled
		}
		if pipeline.UsesArtifactHandoff() {
			return nil, errArtifactHandoffDisabled
		}
		if pipeline.UsesContractComposition() {
			return nil, deploymentplan.ErrInvalid
		}
		return nil, nil //nolint:nilnil // A flat deployment has no compiled plan.
	}
	if req.ResolutionDigest != nil && len(req.ResolutionInputs) > 0 {
		return nil, deploymentplan.ErrInvalid
	}
	if req.ExpectedRevision == nil || req.CompiledPlanDigest != nil && req.ResolutionDigest != nil {
		return nil, deploymentplan.ErrInvalid
	}
	var old *deploymentplan.Plan
	compiledID := req.CompiledPlanDigest
	if req.ResolutionDigest != nil {
		raw, err := s.resolutions.Find(ctx, db, org, project, environment, version.PipelineSlug, *req.ResolutionDigest)
		if err != nil {
			if reviewedRetained && xerror.Is(err, deploymentresolutions.ErrNotFound) {
				return nil, ErrDeploymentPreviewDenied
			}
			return nil, deploymentplan.ErrInvalid.With(err)
		}
		old, err = deploymentplan.Read(raw, *req.ResolutionDigest)
		if err != nil || !old.Matches(org, project, environment, version.PipelineSlug) {
			return nil, deploymentplan.ErrInvalid.With(err)
		}
		if delegatedRollback {
			historicalInputs := slices.ContainsFunc(old.Inputs, func(input deploymentplan.Input) bool { return input.AuthorityDigest == "" })
			if historicalInputs && !req.RefreshRuntimeInputAuthority {
				return nil, ErrDeploymentPreviewDenied
			}
			if !historicalInputs && req.RefreshRuntimeInputAuthority {
				return nil, deploymentplan.ErrInvalid
			}
		}
		compiledID = &old.TemplateDigest
	}
	raw, err := s.reloadCompiledPlan(ctx, db, org, project, version, *compiledID)
	if err != nil {
		return nil, err
	}
	var executableID string
	inputs := req.ResolutionInputs
	if old != nil {
		inputs = old.ResolutionInputs
	}
	if old != nil && !delegatedRollback && !req.ResolveCurrentRuntimeInputs {
		raw, executableID = old.CompiledPlan, old.CompiledDigest
	} else {
		raw, executableID, err = contractplan.Specialize(raw, *compiledID, inputs)
		if err != nil {
			return nil, err
		}
		if delegatedRollback && (executableID != old.CompiledDigest || !bytes.Equal(raw, old.CompiledPlan)) {
			return nil, ErrDeploymentPreviewDenied
		}
	}
	compiled, err := contractplan.Read(raw, executableID)
	if err != nil {
		return nil, err
	}

	reviewingPlan := req.PreviewAccess != nil && !revalidateOnly
	if err := authorizeDeploymentPreviewContractPins(ctx, db, org, project, compiled, req.PreviewDigest != nil, reviewingPlan || revalidateOnly); err != nil {
		return nil, err
	}
	portable, err := compiled.RuntimePipeline()
	if err != nil {
		return nil, err
	}
	if postgresreceipt.Enabled(portable) {
		return nil, postgresreceipt.ErrDisabled
	}
	if portable.UsesArtifactHandoff() {
		if delegated && !reviewingPlan {
			return nil, ErrDeploymentPreviewDenied
		}
		if !delegated {
			if err := requireArtifactGate(ctx, db); err != nil {
				return nil, err
			}
		}
	}
	if err := pipelinevalidate.Validate(portable); err != nil {
		return nil, err
	}
	if err := lockDeploymentPreviewVariables(ctx, db, org, portable, req); err != nil {
		return nil, err
	}
	resolved, err := resolveRefs(portable)
	if err != nil {
		return nil, err
	}
	targets, err := deploymentBindings(portable, resolved)
	if err != nil {
		return nil, err
	}
	plan := deploymentplan.Plan{Targets: targets, TemplateDigest: *compiledID, ResolutionInputs: inputs, Inputs: resolved.Inputs, Organization: org, Project: project, Environment: environment, CompiledDigest: executableID, CompiledPlan: raw, Pipeline: resolved.Pipeline}
	for i := range plan.Inputs {
		// Revalidation must preserve the digest of historical resolutions.
		includeAuthority := delegated && !revalidateOnly || revalidateOnly && old != nil && i < len(old.Inputs) && old.Inputs[i].AuthorityDigest != ""
		if !includeAuthority {
			plan.Inputs[i].AuthorityDigest = ""
		}
	}
	revalidateScopedSource := revalidateOnly && delegated
	for i := range plan.Targets {
		target := &plan.Targets[i]
		if req.PreviewAccess != nil {
			if err := req.PreviewAccess(ctx, target.DataSource, "", false); err != nil {
				return nil, err
			}
		}
		ds, err := s.dataSourceService.FindBySlug(ctx, org, target.DataSource)
		if err != nil || ds == nil || !ds.IsActive || target.Role == "sink" && ds.ReadOnly || (ds.Credential == nil || ds.Credential.Status != credentialssvc.CredentialStatusActive) {
			return nil, deploymentplan.ErrInvalid.With(err)
		}
		for _, operation := range compiled.Operations {
			if operation.Step != target.Step || operation.Role != target.Role {
				continue
			}
			if operation.DataSourceType != model.DataSourceTypeUnknown && operation.DataSourceType != ds.Type {
				return nil, deploymentplan.ErrInvalid
			}
			if revalidateScopedSource {
				var content contractplan.OperationContent
				if err := json.Unmarshal(operation.Content, &content); err != nil ||
					content.ResourceScope != nil && !matchesPinnedS3Source(ds.Config, *content.ResourceScope) {
					return nil, ErrDeploymentPreviewDenied
				}
			}
		}
		target.ConfigDigest, err = connector.PublicConfigDigest(ds.Type, ds.Config)
		if err != nil {
			return nil, deploymentplan.ErrInvalid.With(err)
		}
	}
	if portable.UsesArtifactHandoff() && !delegated {
		if _, err := s.artifactTargetQualifications(ctx, &plan, compiled); err != nil {
			return nil, err
		}
	}
	if old != nil && !req.ResolveCurrentRuntimeInputs {
		plan.ArtifactQualificationDigest = old.ArtifactQualificationDigest
		if revalidateOnly {
			plan.RevalidatedFrom = old.RevalidatedFrom
		} else {
			if !sameExecutableResolution(old, &plan, delegatedRollback, req.RefreshRuntimeInputAuthority) {
				return nil, deploymentplan.ErrInvalid
			}
			plan.RevalidatedFrom = *req.ResolutionDigest
		}
	}
	return &plan, nil
}

func authorizeDeploymentPreviewContractPins(ctx context.Context, db postgres.DBTX, org, project slug.Slug, plan *contractplan.Plan, confirming, allowS3Scope bool) error {
	if authorization.DelegatedSource(ctx) == "" {
		return nil
	}
	checkContract := func(contract, revision slug.Slug, digest string) error {
		if err := authorization.CheckPipelineInputRead(ctx, org, authorization.Input{
			Resource: model.ResourceProjects,
			Target:   model.AuthorizationTarget{Kind: "contracts", Slug: contract, ProjectSlug: project},
		}); err != nil {
			return err
		}
		q := dbgen.New(db)
		params := dbgen.FindODCSRevisionParams{OrgSlug: org, ProjectSlug: project, ContractSlug: contract, RevisionSlug: revision}
		var current string
		var err error
		if confirming {
			current, err = q.LockReviewedODCSRevision(ctx, dbgen.LockReviewedODCSRevisionParams(params))
		} else {
			var row dbgen.OdcsContractRevision
			row, err = q.FindODCSRevision(ctx, params)
			current = row.Digest
		}
		if xerror.Is(err, pgx.ErrNoRows) || err == nil && current != digest {
			return ErrDeploymentPreviewStale
		}
		return err
	}
	for _, pin := range plan.Pins {
		if err := checkContract(pin.ContractSlug, pin.RevisionSlug, pin.Digest); err != nil {
			return err
		}
	}
	if plan.ProjectionInputs != nil {
		for _, input := range plan.ProjectionInputs.Inputs {
			if err := checkContract(slug.Slug(input.Contract), slug.Slug(input.Revision), input.Digest); err != nil {
				return err
			}
		}
	}
	for _, operation := range plan.Operations {
		var content contractplan.OperationContent
		if err := json.Unmarshal(operation.Content, &content); err != nil ||
			content.ResourceScope != nil && (!allowS3Scope || operation.DataSourceType != model.DataSourceTypeS3) {
			return ErrDeploymentPreviewDenied
		}
		for _, pin := range content.ContractPins {
			if err := checkContract(pin.ContractSlug, pin.RevisionSlug, pin.Digest); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *service) reloadCompiledPlan(ctx context.Context, db postgres.DBTX, org, project slug.Slug, version *pipelinesrepo.PipelineVersion, digest string) ([]byte, error) {
	stored, err := s.compiledPlans.Find(ctx, db, org, project, version.PipelineSlug, digest)
	if err != nil {
		return nil, deploymentplan.ErrInvalid.With(err)
	}
	plan, err := contractplan.Read(stored.Materialization, digest)
	if err != nil || stored.Digest != digest || plan.AuthoredSpecHash != version.SpecHash || stored.AuthoredSpecHash != version.SpecHash || stored.FormatVersion != plan.FormatVersion {
		return nil, deploymentplan.ErrInvalid.With(err)
	}
	var authored struct {
		Metadata struct {
			Slug slug.Slug `json:"slug"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal(plan.Authored, &authored); err != nil || authored.Metadata.Slug != version.PipelineSlug {
		return nil, deploymentplan.ErrInvalid.With(err)
	}
	return stored.Materialization, nil
}

func (s *service) executionResolution(ctx context.Context, org, project, environment slug.Slug, version *pipelinesrepo.PipelineVersion, id string, access DeploymentPreviewAccess) ([]byte, error) {
	var raw []byte
	err := s.txm.RunInTx(postgres.WithConsistentSnapshot(ctx), func(ctx context.Context, db postgres.DBTX) error {
		var err error
		raw, err = s.resolutions.Find(ctx, db, org, project, environment, version.PipelineSlug, id)
		if err != nil {
			return deploymentplan.ErrInvalid.With(err)
		}
		// Revalidation must produce the same target identity. It cannot repair
		// missing history from current bindings, operations or catalog content.
		revision := int64(0)
		_, err = s.resolveDeployment(ctx, db, org, project, environment, version, DeployPipelineRequest{ResolutionDigest: &id, ExpectedRevision: &revision, PreviewAccess: access}, true)
		return err
	})
	return raw, err
}

func sameExecutableResolution(old, current *deploymentplan.Plan, delegated, refreshRuntimeInputAuthority bool) bool {
	before, err := json.Marshal(old.Pipeline)
	if err != nil {
		return false
	}
	after, err := json.Marshal(current.Pipeline)
	if err != nil || old.CompiledDigest != current.CompiledDigest || !bytes.Equal(before, after) || len(old.Targets) != len(current.Targets) || len(old.Inputs) != len(current.Inputs) {
		return false
	}
	for _, a := range old.Targets {
		found := false
		for _, b := range current.Targets {
			if a.Step == b.Step && a.Role == b.Role && a.Reference == b.Reference && a.DataSource == b.DataSource &&
				a.ConfigDigest == b.ConfigDigest && (!delegated || a.BindingRevision == b.BindingRevision) {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	for i, a := range old.Inputs {
		b := current.Inputs[i]
		if a.Key != b.Key || a.Type != b.Type || a.Value != b.Value {
			return false
		}
		if delegated && (a.Revision != b.Revision || b.AuthorityDigest == "" ||
			a.AuthorityDigest != b.AuthorityDigest && (!refreshRuntimeInputAuthority || a.AuthorityDigest != "")) {
			return false
		}
	}
	return true
}

func (s *service) queuedPipelineAtAdmission(ctx context.Context, org, project, environment slug.Slug, version *pipelinesrepo.PipelineVersion, resolutionDigest *string) (*pipelinespec.Pipeline, error) {
	if authorization.DelegatedSource(ctx) == "" || resolutionDigest == nil {
		pipeline, _, err := s.executionPipeline(ctx, org, project, environment, version, resolutionDigest, nil)
		return pipeline, err
	}
	// The claimed run revalidates the selected plan before resolving provider credentials.
	raw, err := postgres.InRead(ctx, s.txm, func(ctx context.Context, db postgres.DBTX) ([]byte, error) {
		return s.resolutions.Find(ctx, db, org, project, environment, version.PipelineSlug, *resolutionDigest)
	})
	if err != nil {
		return nil, deploymentplan.ErrInvalid.With(err)
	}
	plan, err := deploymentplan.Read(raw, *resolutionDigest)
	if err != nil || !plan.Matches(org, project, environment, version.PipelineSlug) {
		return nil, deploymentplan.ErrInvalid.With(err)
	}
	if plan.Pipeline.UsesArtifactHandoff() && !authorization.DelegatedOperationInScope(ctx, authorization.OperationPublishPipelineFTPArtifact) {
		return nil, ErrDeploymentPreviewDenied
	}
	return plan.Pipeline, nil
}

// Selected resolutions own executable pins; flat snapshots are only for unselected legacy versions.
func (s *service) executionPipeline(ctx context.Context, org, project, environment slug.Slug, version *pipelinesrepo.PipelineVersion, resolutionDigest *string, access DeploymentPreviewAccess) (*pipelinespec.Pipeline, []byte, error) {
	if resolutionDigest != nil {
		raw, err := s.executionResolution(ctx, org, project, environment, version, *resolutionDigest, access)
		if err != nil {
			return nil, nil, err
		}
		resolution, err := deploymentplan.Read(raw, *resolutionDigest)
		if err != nil {
			return nil, nil, err
		}
		return resolution.Pipeline, raw, nil
	}
	pipeline, err := pipelineFromVersion(version)
	if err != nil {
		return nil, nil, err
	}
	if pipeline.UsesContractComposition() || pipeline.UsesArtifactHandoff() {
		return nil, nil, deploymentplan.ErrInvalid
	}
	return pipeline, nil, nil
}

// ValidateCompletionExecutionContext reuses exact deployment revalidation without
// reading the current deployment pointer or selecting a replacement version.
func (s *service) ValidateCompletionExecutionContext(ctx context.Context, org, project, environment slug.Slug, snapshot *model.PipelineCompletionSnapshot) error {
	version, err := s.pipelineStore.FindVersionBySpecHash(ctx, org, project, snapshot.PipelineSlug, snapshot.VersionHash)
	if err != nil {
		if xerror.Is(err, pipelinesrepo.ErrPipelineVersionNotFound) {
			return deploymentplan.ErrInvalid.With(err)
		}
		return err
	}
	raw, err := s.executionResolution(ctx, org, project, environment, version, snapshot.ResolutionDigest, nil)
	if err != nil {
		return err
	}
	if !bytes.Equal(raw, snapshot.Materialization) {
		return deploymentplan.ErrInvalid
	}
	plan, err := deploymentplan.Read(raw, snapshot.ResolutionDigest)
	if err != nil || !plan.Matches(org, project, environment, snapshot.PipelineSlug) {
		return deploymentplan.ErrInvalid.With(err)
	}
	var artifactQuery slug.Slug
	for _, step := range plan.Pipeline.Steps {
		if step.Input != nil {
			return xerror.InvalidInput(xerror.PipelineTrigger).Detail("completion triggers do not supply event input")
		}
		if step.Query != nil && step.Query.ArtifactInput {
			artifactQuery = step.Slug
		}
		if step.Sink != nil && step.Sink.ArtifactDelivery {
			return deploymentplan.ErrInvalid.Detail("artifact producers cannot run through completion")
		}
	}
	binding := snapshot.ArtifactHandoff
	if binding == nil {
		if artifactQuery != "" {
			return deploymentplan.ErrInvalid.Detail("artifact consumers require an authorized artifact completion")
		}
	} else {
		if artifactQuery == "" || artifactQuery != binding.DownstreamQueryStepSlug || snapshot.ArtifactDeliveryID.IsNil() {
			return errArtifactBinding
		}
		if _, err := s.resolveArtifactRead(ctx, org, snapshot, plan); err != nil {
			return err
		}
	}
	// Completion ordering supplies no generic input mapping.
	if err := pipelineruntimevars.ResolvePipelineInput(plan.Pipeline, nil); err != nil {
		return err
	}
	return nil
}

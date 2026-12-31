package http

import (
	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
)

func delegatedRunRecord(run *pipelinesvc.PipelineRunDetail, status api.PipelineRunMetadata, org slug.Slug) api.PipelineRunRecord {
	// Legacy snapshots do not identify their referenced source, operation, or contract by stable ID.
	timeline := pipelinerun.RunTimeline{
		RunSlug: status.RunSlug, PipelineSlug: slug.Slug(status.PipelineSlug), EnvironmentSlug: slug.Slug(status.EnvironmentSlug),
		Status: string(status.Status), Revision: run.Timeline.Revision, WorkerObservedAt: run.Timeline.WorkerObservedAt,
		CompiledPlanDigest: run.Timeline.CompiledPlanDigest, DeploymentResolutionDigest: run.Timeline.DeploymentResolutionDigest,
		Events: run.Timeline.Events,
	}
	for _, step := range run.Timeline.Snapshots {
		safe := pipelinerun.StepSnapshot{
			Step: step.Step, Kind: step.Kind,
			Input: pipelinerun.StepInputSnapshot{
				OrganizationSlug: org, EnvironmentSlug: timeline.EnvironmentSlug,
				UsesInline: step.Input.UsesInline, SinkReplayStrategy: step.Input.SinkReplayStrategy,
				SinkEffectState: step.Input.SinkEffectState, SinkDeliveryOutcome: step.Input.SinkDeliveryOutcome,
				ParameterKeys: []string{},
			},
		}
		if output := step.Output; output != nil {
			safe.Output = &pipelinerun.StepOutputSnapshot{ResultType: output.ResultType, VendorType: output.VendorType, DurationMs: output.DurationMs}
			if details := output.Details; details != nil {
				safe.Output.Details = &pipelinerun.StepOutputDetails{
					Kind: details.Kind, RowCount: details.RowCount, DocumentCount: details.DocumentCount,
					StatusCode: details.StatusCode, WrittenRows: details.WrittenRows, WrittenBytes: details.WrittenBytes,
				}
			}
		}
		timeline.Snapshots = append(timeline.Snapshots, safe)
	}
	for _, check := range run.Timeline.StructuralChecks {
		timeline.StructuralChecks = append(timeline.StructuralChecks, pipelinerun.StructuralCheck{
			ID: check.ID, Step: check.Step, Origin: check.Origin, Phase: check.Phase,
			Declaration: check.Declaration, ProjectionDigest: check.ProjectionDigest,
			CompiledPlanDigest: check.CompiledPlanDigest, DeploymentResolutionDigest: check.DeploymentResolutionDigest,
			AttemptNumber: check.AttemptNumber, Evaluator: check.Evaluator, Policy: check.Policy,
			Status: check.Status, ReasonCode: check.ReasonCode, StartedAt: check.StartedAt,
			CompletedAt: check.CompletedAt, Evidence: check.Evidence, EvidenceDigest: check.EvidenceDigest,
			Window: pipelinerun.CheckWindow{
				Kind: check.Window.Kind, SourceSteps: check.Window.SourceSteps,
				HasLowerBound: check.Window.HasLowerBound, HasUpperBound: check.Window.HasUpperBound,
			},
		})
	}
	if failure := run.Timeline.Failure; failure != nil {
		timeline.Failure = &pipelinerun.FailureContext{
			Step: failure.Step, At: failure.At, Kind: failure.Kind, Side: failure.Side,
			ReasonCode: failure.ReasonCode, Error: "The run failed.",
		}
	}
	result := api.PipelineRunRecord{
		Metadata: status,
		Timeline: toAPIPipelineRunTimeline(timeline),
		IncrementalDiagnostics: api.PipelineRunIncrementalDiagnostics{
			ReplaySafety: api.PipelineRunReplaySafety{
				Status:      runReplaySafetyStatus(run.IncrementalDiagnostics.ReplaySafety.Status),
				BlockedSink: run.IncrementalDiagnostics.ReplaySafety.BlockedSink,
			},
			Sources: make([]api.PipelineRunIncrementalSourceDiagnostic, 0, len(run.IncrementalDiagnostics.Sources)),
		},
	}
	for _, source := range run.IncrementalDiagnostics.Sources {
		result.IncrementalDiagnostics.Sources = append(result.IncrementalDiagnostics.Sources, api.PipelineRunIncrementalSourceDiagnostic{
			SourceStepSlug: source.SourceStepSlug, CheckpointKind: source.CheckpointKind,
			CommitResult: api.PipelineRunCheckpointCommitResult{
				Status: api.PipelineRunCheckpointStatus(source.CommitResult.Status), BlockedByStep: source.CommitResult.BlockedByStep,
			},
		})
	}
	if composition := run.Composition; composition != nil {
		result.Composition = toAPIRunComposition(&pipelinesvc.RunCompositionInspection{
			AdmissionEnabled: composition.AdmissionEnabled, Status: composition.Status,
			TemplateDigest: composition.TemplateDigest, CompiledPlanDigest: composition.CompiledPlanDigest,
			ResolutionDigest: composition.ResolutionDigest,
		})
	}
	attachReceiptSteps(&result, run.Timeline.ReceiptSteps)
	return result
}

func toAPIRunComposition(value *pipelinesvc.RunCompositionInspection) *api.PipelineRunCompositionInspection {
	if value == nil {
		return nil
	}
	result := &api.PipelineRunCompositionInspection{
		AdmissionEnabled: value.AdmissionEnabled,
		Status:           api.PipelineRunCompositionInspectionStatus(value.Status), TemplateDigest: optionalCheckString(value.TemplateDigest), CompiledPlanDigest: optionalCheckString(value.CompiledPlanDigest), DeploymentResolutionDigest: optionalCheckString(value.ResolutionDigest), SourceCommit: optionalCheckString(value.SourceCommit),
		Pins: []api.PipelineContractPinInspection{}, Operations: []api.PipelineOperationInspection{}, Targets: []api.PipelineTargetInspection{},
	}
	for _, pin := range value.Pins {
		result.Pins = append(result.Pins, api.PipelineContractPinInspection{Step: pin.Step.String(), Port: pin.Port, Origin: api.PipelineContractPinInspectionOrigin(pin.Origin), ContractSlug: pin.Contract.String(), RevisionSlug: pin.Revision.String(), SchemaObjectId: pin.Object, Digest: pin.Digest, CompilerId: pin.Compiler, Representation: pin.Representation, RootShape: pin.RootShape})
	}
	for _, operation := range value.Operations {
		result.Operations = append(result.Operations, api.PipelineOperationInspection{Step: operation.Step.String(), Role: operation.Role, OperationSlug: operation.Operation.String(), Revision: operation.Revision, Digest: operation.Digest, ResourceScope: toAPIResourceScopeIdentity(operation.ResourceScope)})
	}
	for _, target := range value.Targets {
		result.Targets = append(result.Targets, api.PipelineTargetInspection{Step: target.Step.String(), Role: target.Role, Reference: target.Reference.String(), DataSourceSlug: target.DataSource.String(), BindingRevision: target.BindingRevision})
	}
	return result
}

// Rebuild public copy from allowlisted evidence even for delegated reads.
func attachReceiptSteps(record *api.PipelineRunRecord, steps []pipelinerun.ReceiptStep) {
	if len(steps) == 0 {
		return
	}
	report := make([]api.PostgresRecoveryStep, 0, len(steps))
	hints := make(map[string]string, len(steps))
	for _, step := range steps {
		if _, err := slug.New(step.Step.String()); err != nil {
			record.DiagnosticsTruncated = new(true)
			continue
		}
		state := api.PostgresRecoveryStepState(step.State)
		if !state.Valid() || step.Refusal != "" {
			state = api.PostgresRecoveryStepStateBlocked
			step.State = string(state)
		}
		hint := step.Guidance()
		hints[step.Step.String()] = hint
		report = append(report, api.PostgresRecoveryStep{Step: step.Step.String(), State: state, Guidance: hint})
	}
	record.PostgresRecovery = &report
	for i := range record.Timeline.Snapshots {
		snapshot := &record.Timeline.Snapshots[i]
		if hint, ok := hints[snapshot.Step]; ok {
			snapshot.Input.SinkRecoveryHint = &hint
			snapshot.Input.DataSourceSlug = nil
			snapshot.Input.OperationRef = nil
			snapshot.Input.ParameterKeys = []string{}
		}
	}
}

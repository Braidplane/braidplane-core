package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/odcs"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/odcscontractsvc"
)

const (
	mcpCreateODCSRevisionTool  = "create_odcs_revision"
	mcpListODCSRevisionsTool   = "list_odcs_revisions"
	mcpGetODCSRevisionTool     = "get_odcs_revision"
	mcpInspectODCSRevisionTool = "inspect_odcs_revision"
	mcpGetODCSArtifactTool     = "get_odcs_artifact"
)

type mcpODCSPath struct {
	Project  slug.Slug `json:"project_slug"`
	Contract slug.Slug `json:"contract_slug"`
	Revision slug.Slug `json:"revision_slug"`
}

type mcpODCSArgs[Query any] struct {
	Path  mcpODCSPath     `json:"path"`
	Body  json.RawMessage `json:"body"`
	Query Query           `json:"query"`
}

func validateRawMCPArguments(operation string, raw json.RawMessage) error {
	switch operation {
	case "savePipelineDraft":
		return odcs.CheckRequestJSON(raw)
	case "createODCSContract", "updateODCSContract", "createODCSRevision", "previewODCSRevisionImpact", "compilePipelineVersion":
		var args struct {
			Body json.RawMessage `json:"body"`
		}
		if err := json.Unmarshal(raw, &args); err != nil {
			return err
		}
		if operation == "compilePipelineVersion" && len(args.Body) == 0 {
			return nil
		}
		// Check the original body before schema binding normalizes whitespace and JSON keys.
		if len(args.Body) > maxODCSCatalogRequestBytes {
			return odcs.ErrDocument.WithPublicDetail("catalog request exceeds size limit")
		}
		if err := odcs.CheckRequestJSON(args.Body); err != nil {
			return err
		}
		if operation == "createODCSRevision" {
			var revision api.NewODCSRevision
			if err := json.Unmarshal(args.Body, &revision); err != nil {
				return err
			}
			if len(revision.Document) > odcs.MaxDocumentBytes {
				return odcs.ErrDocument.WithPublicDetail("document exceeds 1 MiB")
			}
		}
		return nil
	case "validatePipeline", "deployPipeline":
		return odcs.CheckRequestJSON(raw)
	default:
		return nil
	}
}

func parseMCPODCSArgs[Query any](raw json.RawMessage) (mcpODCSArgs[Query], error) {
	var args mcpODCSArgs[Query]
	if err := json.Unmarshal(raw, &args); err != nil {
		return args, err
	}
	if _, err := slug.New(args.Path.Project.String()); err != nil {
		return args, err
	}
	for _, value := range []slug.Slug{args.Path.Contract, args.Path.Revision} {
		if value != "" {
			if _, err := slug.New(value.String()); err != nil {
				return args, err
			}
		}
	}
	return args, nil
}

func (path mcpODCSPath) invocation(action model.Action, execute func(context.Context, slug.Slug) (any, error)) MCPInvocation {
	target := model.AuthorizationTarget{Kind: "projects", ProjectSlug: path.Project, Slug: path.Project}
	if path.Contract != "" {
		target.Kind, target.Slug = "contracts", path.Contract
	}
	return MCPInvocation{Action: action, Resource: model.ResourceProjects, Target: target, Execute: execute}
}

func (s *server) prepareMCPListODCSContracts(raw json.RawMessage) (MCPInvocation, error) {
	type query struct {
		api.ListODCSContractsParams
		Limit *mcpPageLimit `json:"limit"`
	}
	args, err := parseMCPODCSArgs[query](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	args.Query.ListODCSContractsParams.Limit = (*api.LimitParam)(args.Query.Limit)
	return args.Path.invocation(model.Read, func(ctx context.Context, org slug.Slug) (any, error) {
		return s.listODCSContracts(ctx, org, args.Path.Project, args.Query.ListODCSContractsParams)
	}), nil
}

func (s *server) prepareMCPCreateODCSContract(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPODCSArgs[struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	var body api.NewODCSContract
	if err := decodeODCSBody(context.Background(), args.Body, &body); err != nil {
		return MCPInvocation{}, err
	}
	identity, err := optionalODCSSlug(body.Slug, "Invalid contract slug")
	if err != nil {
		return MCPInvocation{}, err
	}
	return args.Path.invocation(model.Create, func(ctx context.Context, org slug.Slug) (any, error) {
		return s.createODCSContract(ctx, org, args.Path.Project, identity, body)
	}), nil
}

func (s *server) prepareMCPGetODCSContract(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPODCSArgs[struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return path.invocation(model.Read, func(ctx context.Context, org slug.Slug) (any, error) {
		return s.getODCSContract(ctx, org, path.Project, path.Contract)
	}), nil
}

func (s *server) prepareMCPUpdateODCSContract(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPODCSArgs[struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	var body api.UpdateODCSContract
	if err := decodeODCSBody(context.Background(), args.Body, &body); err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return path.invocation(model.Update, func(ctx context.Context, org slug.Slug) (any, error) {
		return s.updateODCSContract(ctx, org, path.Project, path.Contract, body)
	}), nil
}

func (s *server) prepareMCPListODCSRevisions(raw json.RawMessage) (MCPInvocation, error) {
	type query struct {
		api.ListODCSRevisionsParams
		Limit *mcpPageLimit `json:"limit"`
	}
	args, err := parseMCPODCSArgs[query](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	args.Query.ListODCSRevisionsParams.Limit = (*api.LimitParam)(args.Query.Limit)
	path := args.Path
	return path.invocation(model.Read, func(ctx context.Context, org slug.Slug) (any, error) {
		return s.listODCSRevisions(ctx, org, path.Project, path.Contract, args.Query.ListODCSRevisionsParams)
	}), nil
}

func (s *server) prepareMCPCreateODCSRevision(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPODCSArgs[struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	var body api.NewODCSRevision
	if err := decodeODCSBody(context.Background(), args.Body, &body); err != nil {
		return MCPInvocation{}, err
	}
	identity, err := optionalODCSSlug(body.Slug, "Invalid revision slug")
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return path.invocation(model.Create, func(ctx context.Context, org slug.Slug) (any, error) {
		return s.createODCSRevision(ctx, org, path.Project, path.Contract, identity, body)
	}), nil
}

func (s *server) prepareMCPGetODCSRevision(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPODCSArgs[struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return path.invocation(model.Read, func(ctx context.Context, org slug.Slug) (any, error) {
		return s.getODCSRevision(ctx, org, path.Project, path.Contract, path.Revision)
	}), nil
}

func (s *server) prepareMCPInspectODCSRevision(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPODCSArgs[api.InspectODCSRevisionParams](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return path.invocation(model.Read, func(ctx context.Context, org slug.Slug) (any, error) {
		return s.inspectODCSRevision(ctx, org, path.Project, path.Contract, path.Revision, args.Query)
	}), nil
}

func (s *server) prepareMCPImportODCSArtifacts(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPODCSArgs[struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	var body odcsArtifactImportRequest
	if err := decodeODCSBody(context.Background(), args.Body, &body); err != nil {
		return MCPInvocation{}, err
	}
	return args.Path.invocation(model.Create, func(ctx context.Context, org slug.Slug) (any, error) {
		result, preview, err := s.importODCSArtifacts(ctx, org, args.Path.Project, body)
		if err != nil {
			return nil, err
		}
		if preview != nil {
			return mcpODCSImportReceipt{
				Commit: result.Commit, ArtifactCount: preview.ArtifactCount, ArtifactPreview: preview, SourceFingerprint: result.SourceFingerprint,
			}, nil
		}
		return odcsArtifactImportReceipt(result)
	}), nil
}

type mcpODCSImportReceipt struct {
	Commit            string                           `json:"commit"`
	Applied           bool                             `json:"applied"`
	ArtifactCount     int                              `json:"artifact_count"`
	DetailsTruncated  bool                             `json:"details_truncated"`
	SourceRepo        string                           `json:"source_repo,omitempty"`
	SourceFingerprint string                           `json:"source_fingerprint,omitempty"`
	Artifacts         []api.ODCSArtifactImportMCPEntry `json:"artifacts,omitempty"`
	ArtifactPreview   *api.ODCSArtifactPreview         `json:"artifact_preview,omitempty"`
}

func odcsArtifactImportReceipt(result *model.ODCSArtifactImport) (mcpODCSImportReceipt, error) {
	receipt := mcpODCSImportReceipt{
		Applied: result.Applied, Commit: result.Commit, ArtifactCount: len(result.Artifacts), SourceFingerprint: result.SourceFingerprint,
	}
	if len(result.Artifacts) == 0 {
		return receipt, nil
	}
	receipt.SourceRepo = result.Artifacts[0].SourceRepo
	receipt.Artifacts = make([]api.ODCSArtifactImportMCPEntry, 0, len(result.Artifacts))
	for _, artifact := range result.Artifacts {
		receipt.Artifacts = append(receipt.Artifacts, odcsImportEntry(artifact))
	}
	if encoded, err := json.Marshal(receipt); err != nil {
		return mcpODCSImportReceipt{}, err
	} else if len(encoded) > mcpMaxToolResultBytes {
		receipt.Artifacts = nil
		receipt.DetailsTruncated = true
	}
	return receipt, nil
}

func (s *server) prepareMCPGetODCSArtifact(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPODCSArgs[api.GetODCSArtifactParams](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return path.invocation(model.Read, func(ctx context.Context, org slug.Slug) (any, error) {
		return s.getODCSArtifact(ctx, org, path.Project, path.Contract, path.Revision, args.Query)
	}), nil
}

func (s *server) prepareMCPPreviewODCSRevisionImpact(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPODCSArgs[struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	type planSelection struct {
		api.ODCSImpactPlanSelection
		ProjectionInput *mcpInteger `json:"projection_input"`
	}
	var body struct {
		api.ODCSRevisionImpactRequest
		FromPlan *planSelection `json:"from_plan"`
		ToPlan   *planSelection `json:"to_plan"`
	}
	if err := decodeODCSBody(context.Background(), args.Body, &body); err != nil {
		return MCPInvocation{}, err
	}
	selectionToAPI := func(selection *planSelection) *api.ODCSImpactPlanSelection {
		if selection == nil {
			return nil
		}
		if selection.ProjectionInput != nil {
			selection.ODCSImpactPlanSelection.ProjectionInput = new(int(*selection.ProjectionInput))
		}
		return &selection.ODCSImpactPlanSelection
	}
	request := body.ODCSRevisionImpactRequest
	request.FromPlan, request.ToPlan = selectionToAPI(body.FromPlan), selectionToAPI(body.ToPlan)
	impact, err := odcsRevisionImpactRequest(request)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	invocation := path.invocation(model.Read, func(ctx context.Context, org slug.Slug) (any, error) {
		return s.previewODCSRevisionImpact(ctx, org, path.Project, path.Contract, impact)
	})
	invocation.CheckWriteAdmission = true
	invocation.AdditionalChecks = []MCPAdditionalCheck{{
		Target:   model.AuthorizationTarget{Kind: "projects", Slug: path.Project, ProjectSlug: path.Project},
		Resource: model.ResourcePipelines, Purpose: "consumer_inventory", SkipWriteAdmission: true,
	}}
	for _, selection := range []*odcscontractsvc.ImpactPlanSelection{impact.FromPlan, impact.ToPlan} {
		if selection != nil {
			invocation.AdditionalChecks = append(invocation.AdditionalChecks, MCPAdditionalCheck{
				Target:   model.AuthorizationTarget{Kind: "pipelines", Slug: selection.Pipeline, ProjectSlug: path.Project},
				Resource: model.ResourcePipelines,
			})
		}
	}
	return invocation, nil
}

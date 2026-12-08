package http

import (
	"context"
	"encoding/json"
	"math"
	"time"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/reconciliationreportsvc"
)

func (s *server) WithReconciliationReportService(service *reconciliationreportsvc.Service) *Server {
	s.reconciliationReportService = service
	return s
}

func (s *server) prepareMCPReconcilePipelines(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[json.RawMessage, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	var retrieval struct {
		ReportChunk *struct {
			ID       string     `json:"id"`
			Sequence mcpInteger `json:"sequence"`
		} `json:"report_chunk"`
	}
	if err := json.Unmarshal(args.Body, &retrieval); err != nil {
		return MCPInvocation{}, err
	}
	if retrieval.ReportChunk != nil {
		id, err := uuid.FromString(retrieval.ReportChunk.ID)
		if err != nil || id == uuid.Nil {
			return MCPInvocation{}, xerror.InvalidInput(xerror.JSON).Detail("invalid reconciliation report ID")
		}
		sequence := retrieval.ReportChunk.Sequence
		if sequence < 0 || sequence > math.MaxInt32 {
			return MCPInvocation{}, xerror.InvalidInput(xerror.JSON).Detail("invalid reconciliation report chunk sequence")
		}
		return s.prepareMCPReconciliationReportChunk(args.Path, id, int32(sequence)), nil
	}
	var body api.PipelineReconcileRequest
	if err := json.Unmarshal(args.Body, &body); err != nil {
		return MCPInvocation{}, err
	}
	request, err := pipelineReconcileRequestToService(body)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	invocation := path.read("projects", path.Project, func(ctx context.Context, org slug.Slug) (any, error) {
		input, err := mcpAuthorizedInput(ctx)
		if err != nil {
			return nil, err
		}
		if err := chargeMCPOrganizationAbuseControl(ctx, org.String(), "pipeline.git"); err != nil {
			return nil, err
		}
		ctx = authorization.WithOperationReadCapture(ctx, datasourcessvc.ReconcilePipelinesOperation)
		authorizeRead := func(ctx context.Context, resource model.Resource, target model.AuthorizationTarget) error {
			read := input
			read.Action, read.Resource, read.Target = model.Read, resource, target
			_, err := s.authorizeRequest(ctx, read, false)
			return err
		}
		preflight := func(ctx context.Context) error {
			if s.environmentsService == nil || s.dataSourceRefsService == nil || s.queriesService == nil {
				return xerror.ExecutionUnavailable().Detail("reconciliation readiness is unavailable")
			}
			for _, resource := range []model.Resource{model.ResourcePipelines, model.ResourceEnvironments} {
				if err := authorizeRead(ctx, resource, input.Target); err != nil {
					return err
				}
			}
			return authorizeRead(ctx, model.ResourceDataSources, model.AuthorizationTarget{})
		}
		reader := s.readinessOperationReader(org, func(ctx context.Context, target model.AuthorizationTarget) error {
			return authorizeRead(ctx, model.ResourceQueries, target)
		})
		var captured *mcpReconcileResult
		request.CaptureResult = func(ctx context.Context, result *pipelinesvc.ReconcilePipelinesResult) error {
			response := s.reconcilePipelineReport(ctx, org, path.Project, result, func() error { return preflight(ctx) }, reader)
			bounded, retained, err := boundMCPReconcileResult(response)
			if err != nil {
				return err
			}
			if retained != nil {
				defer clear(retained)
				if result == nil || result.Source.DataSourceSlug == nil {
					return xerror.Unexpected().Detail("reconciliation report has no saved source")
				}
				receipt, err := s.reconciliationReportService.Retain(ctx, org, path.Project, *result.Source.DataSourceSlug, retained)
				if err != nil {
					return err
				}
				report := mcpReconciliationReceipt(receipt)
				bounded.Report = &report
			}
			captured = &bounded
			return nil
		}
		_, err = s.reconcilePipelineSource(ctx, org, path.Project, input.UserSlug, reqctx.AuditActor(ctx), request)
		if err != nil {
			return nil, err
		}
		if captured == nil {
			return nil, xerror.Unexpected().Detail("delegated reconciliation did not capture its report")
		}
		return *captured, nil
	})
	invocation.Action = model.Update
	return invocation, nil
}

func (s *server) prepareMCPReconciliationReportChunk(path mcpPipelinePath, id uuid.UUID, sequence int32) MCPInvocation {
	invocation := path.read("projects", path.Project, func(ctx context.Context, org slug.Slug) (any, error) {
		chunk, err := s.reconciliationReportService.Read(ctx, org, path.Project, id, sequence)
		if err != nil {
			return nil, err
		}
		return mcpReconcileChunk{Report: mcpReconciliationReceipt(chunk.Receipt), Sequence: sequence, Bytes: chunk.Bytes}, nil
	})
	invocation.Action, invocation.skipWriteAdmission = model.Update, true
	return invocation
}

type mcpReconcileReport struct {
	ID         string    `json:"id"`
	SizeBytes  int32     `json:"size_bytes"`
	ChunkBytes int       `json:"chunk_bytes"`
	SHA256     string    `json:"sha256"`
	ExpiresAt  time.Time `json:"expires_at"`
}

func mcpReconciliationReceipt(receipt reconciliationreportsvc.Receipt) mcpReconcileReport {
	return mcpReconcileReport{
		ID: receipt.ID.String(), SizeBytes: receipt.SizeBytes, ChunkBytes: reconciliationreportsvc.ChunkBytes,
		SHA256: receipt.SHA256, ExpiresAt: receipt.ExpiresAt,
	}
}

type mcpReconcileChunk struct {
	Report   mcpReconcileReport `json:"report"`
	Sequence int32              `json:"sequence"`
	Bytes    []byte             `json:"bytes"`
}

type mcpReconcileResult struct {
	api.PipelineReconcileResponse
	DetailsTruncated bool                `json:"details_truncated"`
	Report           *mcpReconcileReport `json:"report,omitempty"`
}

func boundMCPReconcileResult(result api.PipelineReconcileResponse) (mcpReconcileResult, []byte, error) {
	out := mcpReconcileResult{PipelineReconcileResponse: result}
	encoded, err := json.Marshal(out)
	if err != nil || len(encoded) <= mcpMaxToolResultBytes {
		return out, nil, err
	}
	out.DetailsTruncated = true
	out.RequestedPipelineSlugs = []api.Slug{}
	out.Synced = []api.PipelineReconcileSyncedPipeline{}
	out.Deleted = []api.PipelineReconcileDeletedPipeline{}
	out.Skipped = []api.PipelineReconcileSkippedPipeline{}
	out.DriftResets = []api.PipelineReconcileDriftReset{}
	out.Failures = []api.PipelineReconcileFailure{}
	return out, encoded, nil
}

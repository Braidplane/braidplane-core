package http

import (
	"bytes"
	"context"
	"encoding/json"
	"io"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/odcs"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/odcscontractsvc"
	"github.com/gofiber/fiber/v3"
)

func parseODCSContractPath(orgParam api.SlugParam, projectParam api.ProjectSlugParam, contractParam api.ContractSlugParam) (slug.Slug, slug.Slug, slug.Slug, error) {
	org, project, err := parseProjectPath(orgParam, projectParam)
	if err != nil {
		return "", "", "", err
	}
	identity, err := slug.New(contractParam)
	if err != nil {
		return "", "", "", apierror.ValidationFailed("Invalid contract slug")
	}
	return org, project, identity, nil
}

// Strict envelopes keep duplicate keys, unknown metadata, and trailing values out of catalog writes.
func bindODCSBody(c fiber.Ctx, target any) error {
	return decodeODCSBody(c.Context(), c.Body(), target)
}

const maxODCSCatalogRequestBytes = odcs.MaxDocumentBytes + 4096

func decodeODCSBody(ctx context.Context, body []byte, target any) error {
	if len(body) > maxODCSCatalogRequestBytes {
		return apierror.ValidationFailed("Catalog request exceeds size limit")
	}
	if err := odcs.CheckRequestJSON(body); err != nil {
		return mapServiceErrorContext(ctx, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return apierror.InvalidRequestBody()
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return apierror.InvalidRequestBody()
	}
	return nil
}

func (s *server) ListODCSContracts(c fiber.Ctx, orgParam api.SlugParam, projectParam api.ProjectSlugParam, params api.ListODCSContractsParams) error {
	org, project, err := parseProjectPath(orgParam, projectParam)
	if err != nil {
		return err
	}
	if err := s.canOrg(c, org, model.Read, model.ResourceProjects); err != nil {
		return err
	}
	response, err := s.listODCSContracts(c.Context(), org, project, params)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(response)
}

func (s *server) listODCSContracts(ctx context.Context, org, project slug.Slug, params api.ListODCSContractsParams) (api.ODCSContractListResponse, error) {
	page, err := s.odcsContractsService.ListContracts(ctx, org, project, model.ListRequest{Limit: int(ptr.Value(params.Limit)), Cursor: ptr.Value(params.Cursor), Order: string(ptr.Value(params.Order)), Direction: string(ptr.Value(params.Direction))})
	if err != nil {
		return api.ODCSContractListResponse{}, err
	}
	items := make([]api.ODCSContract, 0, len(page.Items))
	for _, item := range page.Items {
		items = append(items, odcsContractToHTTP(item))
	}
	return api.ODCSContractListResponse{Contracts: items, HasMore: page.HasMore, NextCursor: page.NextCursor, PrevCursor: page.PrevCursor}, nil
}

func (s *server) CreateODCSContract(c fiber.Ctx, orgParam api.SlugParam, projectParam api.ProjectSlugParam) error {
	org, project, err := parseProjectPath(orgParam, projectParam)
	if err != nil {
		return err
	}
	if err := s.canOrg(c, org, model.Create, model.ResourceProjects); err != nil {
		return err
	}
	var input api.NewODCSContract
	if err := bindODCSBody(c, &input); err != nil {
		return err
	}
	identity, err := optionalODCSSlug(input.Slug, "Invalid contract slug")
	if err != nil {
		return err
	}
	response, err := s.createODCSContract(c.Context(), org, project, identity, input)
	if err != nil {
		return mapServiceError(err)
	}
	return c.Status(fiber.StatusCreated).JSON(response)
}

func (s *server) createODCSContract(ctx context.Context, org, project, identity slug.Slug, input api.NewODCSContract) (api.ODCSContract, error) {
	item, err := s.odcsContractsService.CreateContract(ctx, org, project, model.NewODCSContract{Slug: identity, Name: input.Name, ODCSID: input.OdcsId})
	if err != nil {
		return api.ODCSContract{}, err
	}
	return odcsContractToHTTP(*item), nil
}

func (s *server) GetODCSContract(c fiber.Ctx, orgParam api.SlugParam, projectParam api.ProjectSlugParam, contractParam api.ContractSlugParam) error {
	org, project, identity, err := parseODCSContractPath(orgParam, projectParam, contractParam)
	if err != nil {
		return err
	}
	if err := s.canOrg(c, org, model.Read, model.ResourceProjects); err != nil {
		return err
	}
	response, err := s.getODCSContract(c.Context(), org, project, identity)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(response)
}

func (s *server) getODCSContract(ctx context.Context, org, project, identity slug.Slug) (api.ODCSContract, error) {
	item, err := s.odcsContractsService.GetContract(ctx, org, project, identity)
	if err != nil {
		return api.ODCSContract{}, err
	}
	return odcsContractToHTTP(*item), nil
}

func (s *server) UpdateODCSContract(c fiber.Ctx, orgParam api.SlugParam, projectParam api.ProjectSlugParam, contractParam api.ContractSlugParam) error {
	org, project, identity, err := parseODCSContractPath(orgParam, projectParam, contractParam)
	if err != nil {
		return err
	}
	if err := s.canOrg(c, org, model.Update, model.ResourceProjects); err != nil {
		return err
	}
	var input api.UpdateODCSContract
	if err := bindODCSBody(c, &input); err != nil {
		return err
	}
	response, err := s.updateODCSContract(c.Context(), org, project, identity, input)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(response)
}

func (s *server) updateODCSContract(ctx context.Context, org, project, identity slug.Slug, input api.UpdateODCSContract) (api.ODCSContract, error) {
	item, err := s.odcsContractsService.UpdateContract(ctx, org, project, identity, model.UpdateODCSContract{Name: input.Name, Status: string(input.Status)})
	if err != nil {
		return api.ODCSContract{}, err
	}
	return odcsContractToHTTP(*item), nil
}

func (s *server) ListODCSRevisions(c fiber.Ctx, orgParam api.SlugParam, projectParam api.ProjectSlugParam, contractParam api.ContractSlugParam, params api.ListODCSRevisionsParams) error {
	org, project, identity, err := parseODCSContractPath(orgParam, projectParam, contractParam)
	if err != nil {
		return err
	}
	if err := s.canOrg(c, org, model.Read, model.ResourceProjects); err != nil {
		return err
	}
	response, err := s.listODCSRevisions(c.Context(), org, project, identity, params)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(response)
}

func (s *server) listODCSRevisions(ctx context.Context, org, project, identity slug.Slug, params api.ListODCSRevisionsParams) (api.ODCSRevisionListResponse, error) {
	page, err := s.odcsContractsService.ListRevisions(ctx, org, project, identity, model.ListRequest{Limit: int(ptr.Value(params.Limit)), Cursor: ptr.Value(params.Cursor), Order: string(ptr.Value(params.Order)), Direction: string(ptr.Value(params.Direction))})
	if err != nil {
		return api.ODCSRevisionListResponse{}, err
	}
	items := make([]api.ODCSRevisionMetadata, 0, len(page.Items))
	for _, item := range page.Items {
		items = append(items, odcsRevisionMetadataToHTTP(item))
	}
	return api.ODCSRevisionListResponse{Revisions: items, HasMore: page.HasMore, NextCursor: page.NextCursor, PrevCursor: page.PrevCursor}, nil
}

func (s *server) CreateODCSRevision(c fiber.Ctx, orgParam api.SlugParam, projectParam api.ProjectSlugParam, contractParam api.ContractSlugParam) error {
	org, project, identity, err := parseODCSContractPath(orgParam, projectParam, contractParam)
	if err != nil {
		return err
	}
	if err := s.canOrg(c, org, model.Create, model.ResourceProjects); err != nil {
		return err
	}
	var input api.NewODCSRevision
	if err := bindODCSBody(c, &input); err != nil {
		return err
	}
	revisionSlug, err := optionalODCSSlug(input.Slug, "Invalid revision slug")
	if err != nil {
		return err
	}
	response, err := s.createODCSRevision(c.Context(), org, project, identity, revisionSlug, input)
	if err != nil {
		return mapServiceError(err)
	}
	return c.Status(fiber.StatusCreated).JSON(response)
}

func optionalODCSSlug(value *string, message string) (slug.Slug, error) {
	if value == nil {
		return "", nil
	}
	identity, err := slug.New(*value)
	if err != nil {
		return "", apierror.ValidationFailed(message)
	}
	return identity, nil
}

func (s *server) createODCSRevision(ctx context.Context, org, project, identity, revision slug.Slug, input api.NewODCSRevision) (api.ODCSRevision, error) {
	item, err := s.odcsContractsService.CreateRevision(ctx, org, project, identity, revision, input.Document)
	if err != nil {
		return api.ODCSRevision{}, err
	}
	return odcsRevisionToHTTP(*item), nil
}

func (s *server) GetODCSRevision(c fiber.Ctx, orgParam api.SlugParam, projectParam api.ProjectSlugParam, contractParam api.ContractSlugParam, revisionParam api.RevisionSlugParam) error {
	org, project, identity, err := parseODCSContractPath(orgParam, projectParam, contractParam)
	if err != nil {
		return err
	}
	if err := s.canOrg(c, org, model.Read, model.ResourceProjects); err != nil {
		return err
	}
	revisionSlug, err := slug.New(revisionParam)
	if err != nil {
		return apierror.ValidationFailed("Invalid revision slug")
	}
	response, err := s.getODCSRevision(c.Context(), org, project, identity, revisionSlug)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(response)
}

func (s *server) getODCSRevision(ctx context.Context, org, project, identity, revision slug.Slug) (api.ODCSRevision, error) {
	getRevision := s.odcsContractsService.GetRevision
	if authorization.DelegatedSource(ctx) != "" {
		getRevision = s.odcsContractsService.GetAdmittedRevision
	}
	item, err := getRevision(ctx, org, project, identity, revision)
	if err != nil {
		return api.ODCSRevision{}, err
	}
	return odcsRevisionToHTTP(*item), nil
}

func odcsContractToHTTP(item model.ODCSContract) api.ODCSContract {
	return api.ODCSContract{Slug: item.Slug.String(), Name: item.Name, OdcsId: item.ODCSID, Status: api.ODCSContractStatus(item.Status), CreatedAt: item.CreatedAt, UpdatedAt: item.UpdatedAt}
}

func odcsRevisionMetadataToHTTP(item model.ODCSRevision) api.ODCSRevisionMetadata {
	objects := make([]api.ODCSSchemaObject, 0, len(item.SchemaObjects))
	for _, object := range item.SchemaObjects {
		objects = append(objects, api.ODCSSchemaObject{Id: object.ID, Name: object.Name})
	}
	return api.ODCSRevisionMetadata{Slug: item.Slug.String(), Digest: item.Digest, OdcsVersion: api.ODCSRevisionMetadataOdcsVersion(item.ODCSVersion), DocumentVersion: item.DocumentVersion, DeclaredStatus: item.DeclaredStatus, Status: api.ODCSRevisionMetadataStatus(item.Status), SchemaObjects: objects, CreatedAt: item.CreatedAt}
}

func odcsRevisionToHTTP(item model.ODCSRevision) api.ODCSRevision {
	metadata := odcsRevisionMetadataToHTTP(item)
	return api.ODCSRevision{Slug: metadata.Slug, Digest: metadata.Digest, OdcsVersion: api.ODCSRevisionOdcsVersion(metadata.OdcsVersion), DocumentVersion: metadata.DocumentVersion, DeclaredStatus: metadata.DeclaredStatus, Status: api.ODCSRevisionStatus(metadata.Status), SchemaObjects: metadata.SchemaObjects, CreatedAt: metadata.CreatedAt, Document: item.Document}
}

func (s *server) PreviewODCSRevisionImpact(c fiber.Ctx, orgParam api.SlugParam, projectParam api.ProjectSlugParam, contractParam api.ContractSlugParam) error {
	org, project, contract, err := parseODCSContractPath(orgParam, projectParam, contractParam)
	if err != nil {
		return err
	}
	if err := s.canOrg(c, org, model.Read, model.ResourceProjects); err != nil {
		return err
	}
	delegated := authorization.DelegatedSource(c.Context()) != ""
	if delegated {
		target := model.AuthorizationTarget{Kind: "projects", Slug: project, ProjectSlug: project}
		if err := s.authorizeOrgTargetFor(c, org, model.Read, model.ResourcePipelines, target, false, "consumer_inventory"); err != nil {
			return err
		}
	}
	var input api.ODCSRevisionImpactRequest
	if err := bindODCSBody(c, &input); err != nil {
		return err
	}
	if input.FromPlan != nil && input.ToPlan != nil {
		c.Set(fiber.HeaderCacheControl, "no-store")
	}
	impact, err := odcsRevisionImpactRequest(input)
	if err != nil {
		return err
	}
	for _, selection := range []*odcscontractsvc.ImpactPlanSelection{impact.FromPlan, impact.ToPlan} {
		if selection != nil {
			if err := s.canPipeline(c, org, project, "", selection.Pipeline, model.Read); err != nil {
				return err
			}
		}
	}
	response, err := s.previewODCSRevisionImpact(c.Context(), org, project, contract, impact)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(response)
}

func odcsRevisionImpactRequest(input api.ODCSRevisionImpactRequest) (odcscontractsvc.RevisionImpactRequest, error) {
	from, err := slug.New(input.FromRevisionSlug)
	if err != nil {
		return odcscontractsvc.RevisionImpactRequest{}, apierror.ValidationFailed("Invalid source revision slug")
	}
	to, err := slug.New(input.ToRevisionSlug)
	if err != nil {
		return odcscontractsvc.RevisionImpactRequest{}, apierror.ValidationFailed("Invalid target revision slug")
	}
	if (input.FromPlan == nil) != (input.ToPlan == nil) {
		return odcscontractsvc.RevisionImpactRequest{}, apierror.ValidationFailed("Select both retained compiled plans")
	}
	request := odcscontractsvc.RevisionImpactRequest{From: from, To: to}
	if input.FromPlan != nil {
		fromPipeline, err := slug.New(input.FromPlan.PipelineSlug)
		if err != nil {
			return odcscontractsvc.RevisionImpactRequest{}, apierror.ValidationFailed("Invalid source pipeline slug")
		}
		toPipeline, err := slug.New(input.ToPlan.PipelineSlug)
		if err != nil {
			return odcscontractsvc.RevisionImpactRequest{}, apierror.ValidationFailed("Invalid target pipeline slug")
		}
		request.FromPlan = &odcscontractsvc.ImpactPlanSelection{Pipeline: fromPipeline, Digest: input.FromPlan.Digest, ProjectionInput: input.FromPlan.ProjectionInput}
		request.ToPlan = &odcscontractsvc.ImpactPlanSelection{Pipeline: toPipeline, Digest: input.ToPlan.Digest, ProjectionInput: input.ToPlan.ProjectionInput}
	}
	return request, nil
}

func (s *server) previewODCSRevisionImpact(ctx context.Context, org, project, contract slug.Slug, request odcscontractsvc.RevisionImpactRequest) (api.ODCSRevisionImpact, error) {
	request.OmitMemberDrafts = authorization.DelegatedSource(ctx) != ""
	result, err := s.odcsContractsService.PreviewRevisionImpact(ctx, org, project, contract, request)
	if err != nil {
		return api.ODCSRevisionImpact{}, err
	}
	response := api.ODCSRevisionImpact{ProjectSlug: project.String(), ContractSlug: contract.String(), FromRevisionSlug: request.From.String(), ToRevisionSlug: request.To.String(), FromDigest: result.FromDigest, ToDigest: result.ToDigest, ExternalConsumers: api.ODCSRevisionImpactExternalConsumers("unknown"), Objects: []api.ODCSObjectImpact{}, Consumers: []api.ODCSConsumerImpact{}}
	if result.FromPlan != nil && result.ToPlan != nil {
		response.FromPlan = &api.ODCSImpactPlanSelection{PipelineSlug: result.FromPlan.Pipeline.String(), Digest: result.FromPlan.Digest, ProjectionInput: result.FromPlan.ProjectionInput}
		response.ToPlan = &api.ODCSImpactPlanSelection{PipelineSlug: result.ToPlan.Pipeline.String(), Digest: result.ToPlan.Digest, ProjectionInput: result.ToPlan.ProjectionInput}
	}
	for _, object := range result.Objects {
		item := api.ODCSObjectImpact{SchemaObjectId: object.SchemaObjectID, Comparison: api.ODCSObjectImpactComparison(object.Comparison), Changes: []api.ODCSImpactChange{}, Diagnostics: odcsImpactDiagnosticsToHTTP(object.Diagnostics)}
		if object.Scope != "" {
			item.ComparisonScope = new(api.ODCSObjectImpactComparisonScope(object.Scope))
		}
		for _, change := range object.Changes {
			value := api.ODCSImpactChange{Kind: change.Kind, Path: change.Path, Before: change.Before, After: change.After, Severity: api.DriftImpactReportSeverity(change.Severity.String()), ReasonCode: change.ReasonCode}
			if change.BeforePropertyID != "" {
				value.BeforePropertyId = &change.BeforePropertyID
			}
			if change.AfterPropertyID != "" {
				value.AfterPropertyId = &change.AfterPropertyID
			}
			item.Changes = append(item.Changes, value)
		}
		response.Objects = append(response.Objects, item)
	}
	for _, consumer := range result.Consumers {
		item := api.ODCSConsumerImpact{ProjectSlug: consumer.ProjectSlug.String(), PipelineSlug: consumer.PipelineSlug.String(), StepSlug: consumer.StepSlug.String(), Port: consumer.Port, Origin: api.ODCSConsumerImpactOrigin(consumer.Origin), SpecHash: consumer.SpecHash, RevisionSlug: consumer.RevisionSlug.String(), SchemaObjectId: consumer.SchemaObjectID, Comparison: api.ODCSConsumerImpactComparison(consumer.Comparison), Diagnostics: odcsImpactDiagnosticsToHTTP(consumer.Diagnostics)}
		if consumer.Environment != "" {
			item.EnvironmentSlug = &consumer.Environment
		}
		if consumer.Impact != nil {
			item.Impact = &api.DriftImpactReportPreview{Severity: api.DriftImpactReportSeverity(consumer.Impact.Severity.String()), Summary: consumer.Impact.Summary, Changes: toAPIDriftImpactChanges(consumer.Impact.Changes), Impacts: toAPIDriftImpactImpacts(consumer.Impact.Impacts)}
		}
		response.Consumers = append(response.Consumers, item)
	}
	return response, nil
}

func odcsImpactDiagnosticsToHTTP(items []odcscontractsvc.ImpactDiagnostic) []api.ODCSImpactDiagnostic {
	result := make([]api.ODCSImpactDiagnostic, 0, len(items))
	for _, item := range items {
		value := api.ODCSImpactDiagnostic{RevisionSlug: item.RevisionSlug.String(), Code: item.Code, Path: item.Path, Message: item.Message}
		if item.PropertyID != "" {
			value.PropertyId = &item.PropertyID
		}
		result = append(result, value)
	}
	return result
}

func (s *server) InspectODCSRevision(c fiber.Ctx, orgParam api.SlugParam, projectParam api.ProjectSlugParam, contractParam api.ContractSlugParam, revisionParam api.RevisionSlugParam, params api.InspectODCSRevisionParams) error {
	org, project, contract, err := parseODCSContractPath(orgParam, projectParam, contractParam)
	if err != nil {
		return err
	}
	if err := s.canOrg(c, org, model.Read, model.ResourceProjects); err != nil {
		return err
	}
	revision, err := slug.New(revisionParam)
	if err != nil {
		return apierror.ValidationFailed("Invalid revision slug")
	}
	response, err := s.inspectODCSRevision(c.Context(), org, project, contract, revision, params)
	if err != nil {
		return mapServiceError(err)
	}
	c.Set(fiber.HeaderCacheControl, "no-store")
	return c.JSON(response)
}

func (s *server) inspectODCSRevision(ctx context.Context, org, project, contract, revision slug.Slug, params api.InspectODCSRevisionParams) (api.ODCSRevisionInspection, error) {
	result, err := s.odcsContractsService.InspectRevision(ctx, org, project, contract, revision, ptr.Value(params.SchemaObjectId))
	if err != nil {
		return api.ODCSRevisionInspection{}, err
	}
	projection := result.Projection
	response := api.ODCSRevisionInspection{
		Revision: odcsRevisionToHTTP(*result.Revision), CompilerId: projection.CompilerID,
		SchemaObjectId: projection.SchemaObjectID, DocumentValid: projection.DocumentValid,
		CoverageComplete: projection.CoverageComplete, ProjectionAvailable: projection.Shape != nil,
		Shape:    pipelineSchemaContractToAPI(projection.Shape),
		Coverage: []api.ODCSDeclarationCoverage{}, Diagnostics: []api.ODCSInspectionDiagnostic{},
	}
	for _, entry := range projection.Coverage {
		item := api.ODCSDeclarationCoverage{Path: entry.Path, State: api.ODCSDeclarationCoverageState(entry.State), Reason: entry.Reason, Applicability: api.ODCSDeclarationCoverageApplicability(entry.Applicability)}
		if entry.RuntimeScope != "" {
			item.RuntimeScope = &entry.RuntimeScope
		}
		response.Coverage = append(response.Coverage, item)
	}
	for _, diagnostic := range projection.Diagnostics {
		response.Diagnostics = append(response.Diagnostics, api.ODCSInspectionDiagnostic{Code: diagnostic.Code, Path: diagnostic.Path, Message: diagnostic.Message})
	}
	return response, nil
}

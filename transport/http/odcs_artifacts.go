package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/odcs"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/odcscontractsvc"
	"github.com/gofiber/fiber/v3"
)

func (s *server) ImportODCSArtifacts(c fiber.Ctx, orgParam api.SlugParam, projectParam api.ProjectSlugParam) error {
	org, project, err := parseProjectPath(orgParam, projectParam)
	if err != nil {
		return err
	}
	// Preview also reads the repository through the project's configured credential.
	if err := s.canOrg(c, org, model.Create, model.ResourceProjects); err != nil {
		return err
	}
	var input odcsArtifactImportRequest
	if err := bindODCSBody(c, &input); err != nil {
		return err
	}
	result, preview, err := s.importODCSArtifacts(c.Context(), org, project, input)
	if err != nil {
		return mapServiceErrorContext(c.Context(), err)
	}
	if preview == nil {
		return c.JSON(result)
	}
	return c.JSON(api.ODCSArtifactImport{
		Commit: result.Commit, Artifacts: []api.ODCSArtifact{}, ArtifactPreview: preview,
		SourceFingerprint: &result.SourceFingerprint,
	})
}

type odcsArtifactImportRequest struct {
	Apply           bool            `json:"apply"`
	ExpectedCommit  string          `json:"expected_commit"`
	ArtifactPreview json.RawMessage `json:"artifact_preview,omitempty"`
}

type odcsArtifactPreviewSelection struct {
	Index             *mcpInteger `json:"index"`
	ByteOffset        mcpInteger  `json:"byte_offset,omitempty"`
	SourceFingerprint string      `json:"source_fingerprint"`
}

func (s *server) importODCSArtifacts(ctx context.Context, org, project slug.Slug, input odcsArtifactImportRequest) (*model.ODCSArtifactImport, *api.ODCSArtifactPreview, error) {
	if input.ArtifactPreview == nil {
		result, err := s.odcsArtifactImporter.Import(ctx, org, project, input.Apply, input.ExpectedCommit)
		return result, nil, err
	}
	if input.Apply {
		return nil, nil, odcscontractsvc.ErrArtifact.WithPublicDetail("artifact_preview is only available for preview requests")
	}
	var selection *odcsArtifactPreviewSelection
	if err := decodeODCSBody(ctx, input.ArtifactPreview, &selection); err != nil {
		return nil, nil, err
	}
	if selection == nil || selection.Index == nil || *selection.Index < 0 || *selection.Index >= 128 ||
		selection.ByteOffset < 0 || selection.ByteOffset >= odcs.MaxDocumentBytes {
		return nil, nil, odcscontractsvc.ErrArtifact.WithPublicDetail("artifact_preview requires a valid manifest index and byte offset")
	}
	result, err := s.odcsArtifactImporter.PreviewAtSource(ctx, org, project, input.ExpectedCommit, selection.SourceFingerprint)
	if err != nil {
		return nil, nil, err
	}
	preview, err := selectedODCSArtifactPreview(result, selection)
	return result, preview, err
}

// The base64 encoding of a 48 KiB segment leaves room for metadata in an MCP result.
const maxODCSPreviewSegmentBytes = 48 << 10

func selectedODCSArtifactPreview(result *model.ODCSArtifactImport, selection *odcsArtifactPreviewSelection) (*api.ODCSArtifactPreview, error) {
	index, offset := int(*selection.Index), int(selection.ByteOffset)
	if index >= len(result.Artifacts) {
		return nil, odcscontractsvc.ErrArtifact.WithPublicDetail("artifact index is outside the preview manifest")
	}
	artifact := result.Artifacts[index]
	if offset >= len(artifact.Original) {
		return nil, odcscontractsvc.ErrArtifact.WithPublicDetail("byte offset is outside the original artifact")
	}
	end := min(offset+maxODCSPreviewSegmentBytes, len(artifact.Original))
	preview := &api.ODCSArtifactPreview{
		Index: index, ArtifactCount: len(result.Artifacts), SourceRepo: artifact.SourceRepo,
		Artifact: odcsImportEntry(artifact), ByteOffset: offset, OriginalSize: len(artifact.Original),
		Original: artifact.Original[offset:end],
	}
	if end < len(artifact.Original) {
		preview.NextByteOffset = &end
	}
	return preview, nil
}

func odcsImportEntry(artifact model.ODCSArtifact) api.ODCSArtifactImportMCPEntry {
	return api.ODCSArtifactImportMCPEntry{
		ContractSlug: artifact.ContractSlug.String(), RevisionSlug: artifact.RevisionSlug.String(),
		Path: artifact.Path, Format: api.ODCSArtifactImportMCPEntryFormat(artifact.Format),
		Digest: artifact.Digest, ArtifactDigest: artifact.ArtifactDigest,
	}
}

func (s *server) GetODCSArtifact(c fiber.Ctx, orgParam api.SlugParam, projectParam api.ProjectSlugParam, contractParam api.ContractSlugParam, revisionParam api.RevisionSlugParam, params api.GetODCSArtifactParams) error {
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
	result, err := s.getODCSArtifact(c.Context(), org, project, contract, revision, params)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(result)
}

func (s *server) getODCSArtifact(ctx context.Context, org, project, contract, revision slug.Slug, params api.GetODCSArtifactParams) (*model.ODCSArtifact, error) {
	get := s.odcsArtifactImporter.Get
	if authorization.DelegatedSource(ctx) != "" {
		get = s.odcsArtifactImporter.GetVerified
	}
	return get(ctx, org, project, contract, revision, params.SourceRepo, params.Commit, params.Path)
}

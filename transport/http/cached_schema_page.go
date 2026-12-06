package http

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/gofiber/fiber/v3"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

const cachedSchemaPageBytes = 16 * 1024

var errCachedSchemaCursor = xerror.New(xerror.KindInvalidInput, "CACHED_SCHEMA_CURSOR_INVALID",
	"Start again without a cursor to read the current cached schema")

func (s *server) GetCachedDataSourceSchemaPage(c fiber.Ctx, orgParam api.SlugParam, sourceParam api.DataSourceSlugParam, params api.GetCachedDataSourceSchemaPageParams) error {
	org, err := slug.New(orgParam)
	if err != nil {
		return apierror.ValidationFailed("Invalid organization slug")
	}
	source, err := slug.New(sourceParam)
	if err != nil {
		return apierror.ValidationFailed("Invalid data source slug")
	}
	if err := s.canOrg(c, org, model.Read, model.ResourceDataSources); err != nil {
		return err
	}
	page, err := s.cachedDataSourceSchemaPage(c.Context(), org, source, params.Cursor)
	if err != nil {
		var validation *apierror.Error
		if xerror.As(err, &validation) {
			return validation
		}
		return mapServiceError(err)
	}
	return c.JSON(page)
}

func (s *server) cachedDataSourceSchemaPage(ctx context.Context, org, source slug.Slug, cursor *string) (api.CachedDataSourceSchemaPage, error) {
	// shortcut: render the current bounded schema per page, add reuse when a revision can identify the exact visible representation.
	schema, err := s.cachedDataSourceSchema(ctx, org, source)
	if err != nil {
		return api.CachedDataSourceSchemaPage{}, err
	}
	raw, err := json.Marshal(schema)
	if err != nil {
		return api.CachedDataSourceSchemaPage{}, xerror.Unexpected().With(err)
	}
	// Scope the cursor to this source and the exact redacted representation.
	hash := sha256.New()
	_, _ = hash.Write([]byte(org.String() + "/" + source.String() + "\x00"))
	_, _ = hash.Write(raw)
	prefix := base64.RawURLEncoding.EncodeToString(hash.Sum(nil)) + "."
	start := 0
	if cursor != nil {
		offset, ok := strings.CutPrefix(*cursor, prefix)
		position, err := strconv.Atoi(offset)
		if !ok || err != nil || position <= 0 || position >= len(raw) || !utf8.RuneStart(raw[position]) {
			return api.CachedDataSourceSchemaPage{}, errCachedSchemaCursor
		}
		start = position
	}
	end := min(start+cachedSchemaPageBytes, len(raw))
	if end == len(raw) {
		return api.CachedDataSourceSchemaPage{SchemaFragment: string(raw[start:end])}, nil
	}
	for !utf8.RuneStart(raw[end]) {
		end--
	}
	next := prefix + strconv.Itoa(end)
	return api.CachedDataSourceSchemaPage{SchemaFragment: string(raw[start:end]), NextCursor: &next}, nil
}

func (s *server) prepareMCPCachedDataSourceSchemaPage(raw json.RawMessage) (MCPInvocation, error) {
	target, err := mcpDataSourceTarget(raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	var args struct {
		Query api.GetCachedDataSourceSchemaPageParams `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceDataSources, Target: target,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.cachedDataSourceSchemaPage(ctx, org, target.Slug, args.Query.Cursor)
		},
	}, nil
}

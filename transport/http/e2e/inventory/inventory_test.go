package inventory_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/gofiber/fiber/v3"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	schema "github.com/Braidplane/braidplane-core/api-schema"
	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/apikeys"
	authstore "github.com/Braidplane/braidplane-core/postgres/authorization"
	"github.com/Braidplane/braidplane-core/postgres/instanceadmins"
	"github.com/Braidplane/braidplane-core/postgres/organizations"
	"github.com/Braidplane/braidplane-core/postgres/pats"
	"github.com/Braidplane/braidplane-core/postgres/projects"
	"github.com/Braidplane/braidplane-core/postgres/users"
	"github.com/Braidplane/braidplane-core/service/apikeyssvc"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/instanceadminsvc"
	"github.com/Braidplane/braidplane-core/service/inventorysvc"
	"github.com/Braidplane/braidplane-core/service/orgsvc"
	"github.com/Braidplane/braidplane-core/service/patssvc"
	"github.com/Braidplane/braidplane-core/service/projectssvc"
	"github.com/Braidplane/braidplane-core/service/userssvc"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

const inventoryPath = "/api/admin/inventory"

func TestInstanceInventory(t *testing.T) {
	fixture := newFixture(t)
	const emailFilter = "ordinary+tag@example.test"

	page := decode[api.InventoryOrganizationPage](t, fixture.get(t, inventoryPath+"/organizations?limit=1", fixture.operator, http.StatusOK))
	require.Len(t, page.Items, 1)
	require.Equal(t, "org-a", page.Items[0].Slug)
	require.Equal(t, new("org-a"), page.NextCursor)
	page = decode[api.InventoryOrganizationPage](t, fixture.get(t, inventoryPath+"/organizations?limit=1&cursor=org-a", fixture.operator, http.StatusOK))
	require.Len(t, page.Items, 1)
	require.Equal(t, "org-b", page.Items[0].Slug)
	require.Nil(t, page.NextCursor)

	tenant := decode[api.OrganizationListResponse](t, fixture.get(t, "/api/organizations", fixture.operator, http.StatusOK))
	require.Len(t, tenant.Organizations, 1)
	require.Equal(t, "org-a", tenant.Organizations[0].Slug)

	for _, query := range []string{"?slug=ordinary", "?email=ordinary%2Btag%40example.test"} {
		raw := fixture.get(t, inventoryPath+"/users"+query, fixture.operator, http.StatusOK)
		users := decode[api.InventoryUserPage](t, raw)
		require.Len(t, users.Items, 1)
		require.Equal(t, "ordinary", users.Items[0].Slug)
		require.True(t, users.Items[0].Verified)
		item := decode[struct{ Items []map[string]any }](t, raw).Items[0]
		require.Len(t, item, 5)
		require.NotContains(t, string(raw), emailFilter)
		require.NotContains(t, string(raw), "fixture-password-hash")
	}
	require.JSONEq(t, `{"items":[]}`, string(fixture.get(t, inventoryPath+"/users?email=missing%40example.test", fixture.operator, http.StatusOK)))
	usersPage := decode[api.InventoryUserPage](t, fixture.get(t, inventoryPath+"/users?limit=1", fixture.operator, http.StatusOK))
	require.Equal(t, new("operator"), usersPage.NextCursor)
	usersPage = decode[api.InventoryUserPage](t, fixture.get(t, inventoryPath+"/users?limit=1&cursor=operator", fixture.operator, http.StatusOK))
	require.Equal(t, "ordinary", usersPage.Items[0].Slug)
	fixture.get(t, inventoryPath+"/users?limit=101", fixture.operator, http.StatusBadRequest)
	fixture.get(t, inventoryPath+"/users?slug=ordinary&email="+emailFilter, fixture.operator, http.StatusBadRequest)
	fixture.get(t, inventoryPath+"/users?email=ordinary", fixture.operator, http.StatusBadRequest)
	fixture.get(t, inventoryPath+"/users?cursor=invalid%40cursor", fixture.operator, http.StatusBadRequest)

	for _, command := range []string{"/users", "/organizations"} {
		path := inventoryPath + command
		fixture.get(t, path, "", http.StatusUnauthorized)
		fixture.get(t, path, "xto_pat_invalid-fixture", http.StatusUnauthorized)
		fixture.get(t, path, "session-fixture", http.StatusForbidden)
		for _, token := range []string{fixture.ordinary, fixture.organizationAdmin, fixture.apiKey} {
			fixture.get(t, path, token, http.StatusForbidden)
		}
	}

	roleChanges, err := instanceadminsvc.New(postgres.NewTransactionManager(fixture.pool), instanceadmins.NewRepository())
	require.NoError(t, err)
	require.NoError(t, roleChanges.Revoke(t.Context(), slug.Slug("operator")))
	fixture.get(t, inventoryPath+"/organizations", fixture.operator, http.StatusForbidden)
	fixture.get(t, inventoryPath+"/users", fixture.operator, http.StatusForbidden)

	log := fixture.audit.String()
	require.Contains(t, log, `"action":"listInventoryUsers","target_scope":"instance","actor_type":"user","actor_slug":"operator","outcome":"success","http.status_code":200`)
	require.Contains(t, log, `"action":"listInventoryOrganizations","target_scope":"instance","actor_type":"user","actor_slug":"operator","outcome":"error","http.status_code":403`)
	require.Contains(t, log, `"actor_type":"api_key","actor_slug":"org-a-key","outcome":"error","http.status_code":403,"actor_organization_slug":"org-a"`)
	require.Contains(t, log, `"actor_type":"anonymous","actor_slug":"","outcome":"error","http.status_code":401`)
	for _, secret := range []string{fixture.operator, fixture.ordinary, fixture.organizationAdmin, fixture.apiKey, emailFilter, "missing@example.test", "Organization B", "fixture-password-hash", "invalid@cursor"} {
		require.NotContains(t, log, secret)
	}
}

type fixture struct {
	app                                   *fiber.App
	pool                                  *pgxpool.Pool
	audit                                 *bytes.Buffer
	operator, ordinary, organizationAdmin string
	apiKey                                string
}

func newFixture(t *testing.T) fixture {
	t.Helper()
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	ctx := t.Context()
	pool := e2edb.OpenIsolatedPostgresPool(t, "instance inventory")
	_, err := pool.Exec(ctx, `
		INSERT INTO users (slug,email,full_name,role,verified_at,password) VALUES
			('operator','operator@example.test','Operator','super_admin',now(),'fixture-password-hash'),
			('spare-operator','spare@example.test','Spare','super_admin',now(),NULL),
			('ordinary','ordinary+tag@example.test','Ordinary','user',now(),NULL),
			('org-admin','org-admin@example.test','Org Admin','user',now(),NULL);
		INSERT INTO organizations (slug,name) VALUES ('org-a','Organization A'), ('org-b','Organization B');
		INSERT INTO roles (organization_id,slug,name)
			SELECT id,'admin','Admin' FROM organizations WHERE slug='org-a';
		INSERT INTO permissions (resource,action) VALUES ('*','*') ON CONFLICT DO NOTHING;
		INSERT INTO role_permissions (role_id,permission_id)
			SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
			WHERE r.slug='admin' AND p.resource='*' AND p.action='*';
		INSERT INTO organization_members (organization_id,user_id,role_id)
			SELECT r.organization_id,u.id,r.id FROM roles r
			CROSS JOIN users u WHERE r.slug='admin' AND u.slug IN ('operator','org-admin');
	`)
	require.NoError(t, err)
	txm := postgres.NewTransactionManager(pool)
	userService := userssvc.New(txm, nil, users.NewRepository(), nil, nil, "")
	orgService := orgsvc.New(txm, organizations.NewRepository(), nil, nil, nil, nil, nil)
	projectService := projectssvc.New(txm, projects.NewRepository(), nil, nil, nil, nil, nil, nil, nil)
	policy, err := authorization.New(userService, func(ctx context.Context, org, user, key slug.Slug, target model.AuthorizationTarget) (model.AuthorizationFacts, error) {
		return postgres.InRead(postgres.WithoutTransactionChecks(ctx), txm, func(ctx context.Context, db postgres.DBTX) (model.AuthorizationFacts, error) {
			return authstore.Resolve(ctx, db, org, user, key, target)
		})
	})
	require.NoError(t, err)
	patService := patssvc.New(txm, pats.NewRepository())
	issuePAT := func(user slug.Slug) string {
		pat, err := patService.CreatePersonalAccessToken(ctx, user, model.NewPersonalAccessToken{Name: "Inventory fixture"})
		require.NoError(t, err)
		return pat.Token
	}
	keyRepo := apikeys.NewRepository()
	keyService := apikeyssvc.New(txm, keyRepo, nil, nil)
	key, hash, prefix, err := crypto.GenerateBearerToken("xto_")
	require.NoError(t, err)
	_, err = keyRepo.Create(ctx, pool, apikeys.CreateParams{
		OrgSlug: "org-a", Slug: "org-a-key", Name: "Fixture API key", RoleSlug: "admin",
		CreatedByUserSlug: new(slug.Slug("org-admin")), TokenHash: hash, TokenPrefix: prefix,
	})
	require.NoError(t, err)

	server := transport.NewServer(
		userService, nil, nil, nil, policy, orgService,
		nil, projectService, nil, nil, nil, nil, nil, nil, nil, nil, keyService, patService, nil, nil, nil, nil, nil, nil,
		nil, nil, nil, nil, nil, nil, nil, nil, nil, "", "", false, false, nil,
	).WithInventoryService(inventorysvc.New(txm))
	doc, err := openapi3.NewLoader().LoadFromData(schema.Source())
	require.NoError(t, err)
	validateRequest, err := transport.NewOpenAPIRequestValidator(doc)
	require.NoError(t, err)
	audit := &bytes.Buffer{}
	app := fiber.New(fiber.Config{ErrorHandler: apierror.Middleware()})
	apiApp := fiber.New(fiber.Config{ErrorHandler: apierror.Middleware()})
	apiApp.Use(transport.NewInventoryAuditMiddleware(slog.New(slog.NewJSONHandler(audit, nil)), nil))
	apiApp.Use(transport.NewBearerAuthMiddleware(keyService, patService))
	apiApp.Use(func(c fiber.Ctx) error {
		if c.Get("X-Fixture-Session") == "1" {
			reqctx.SetUserPrincipal(c, reqctx.UserPrincipal{Slug: "operator", Source: reqctx.UserPrincipalSourceSession})
		}
		return c.Next()
	})
	apiApp.Use(validateRequest)
	api.RegisterHandlersWithOptions(apiApp, server, api.FiberServerOptions{HandlerMiddlewares: []api.HandlerMiddlewareFunc{transport.RequireMappedOperation}})
	app.Use("/api", apiApp)

	return fixture{app: app, pool: pool, audit: audit, operator: issuePAT("operator"), ordinary: issuePAT("ordinary"), organizationAdmin: issuePAT("org-admin"), apiKey: key}
}

func (f fixture) get(t *testing.T, path, token string, status int) []byte {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil)
	switch token {
	case "session-fixture":
		req.Header.Set("X-Fixture-Session", "1")
	case "":
	default:
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := f.app.Test(req)
	require.NoError(t, err)
	defer func() { require.NoError(t, resp.Body.Close()) }()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, status, resp.StatusCode, string(body))
	if strings.HasPrefix(path, inventoryPath) {
		require.Equal(t, "no-store", resp.Header.Get("Cache-Control"))
	}
	return body
}

func decode[T any](t *testing.T, body []byte) T {
	t.Helper()
	var result T
	require.NoError(t, json.Unmarshal(body, &result))
	return result
}

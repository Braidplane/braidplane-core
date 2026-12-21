package http

import (
	"net/http/httptest"
	"testing"

	"github.com/gofiber/fiber/v3"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
)

// Exercise the handler boundary directly so route validation cannot mask a
// missing slug check. No operation should reach a service with these paths.
func TestSourceHandlersRejectInvalidPathSlugs(t *testing.T) {
	t.Parallel()
	s := new(server)
	const bad = "bad slug"
	check := func(name, field string, handler fiber.Handler) {
		t.Helper()
		t.Run(name+"/"+field, func(t *testing.T) {
			app := fiber.New(fiber.Config{ErrorHandler: apierror.Middleware()})
			app.Get("/", handler)
			resp, err := app.Test(httptest.NewRequestWithContext(t.Context(), "GET", "/", nil))
			require.NoError(t, err)
			require.Equal(t, 400, resp.StatusCode)
			defer func() { _ = resp.Body.Close() }()
			body := parseResponse[apierror.ErrorResponse](t, resp)
			require.NotNil(t, body.Error)
			require.Equal(t, apierror.CodeValidationFailed, body.Error.Code)
			require.Contains(t, body.Error.Message, "Invalid "+field+" slug")
		})
	}
	for name, fn := range map[string]func(fiber.Ctx, string) error{
		"summary":           s.GetQueryExecutionSummary,
		"setup":             s.PrepareDataSourceSetup,
		"create":            s.CreateDataSource,
		"test":              s.TestDataSourceConnection,
		"descriptors":       s.ListConnectorDescriptors,
		"list":              func(c fiber.Ctx, o string) error { return s.ListDataSources(c, o, api.ListDataSourcesParams{}) },
		"install source":    func(c fiber.Ctx, o string) error { return s.StartProviderDataSourceInstall(c, o, "gitlab") },
		"install connector": func(c fiber.Ctx, o string) error { return s.StartProviderConnectorInstall(c, o, "gitlab") },
	} {
		check(name, "organization", func(c fiber.Ctx) error { return fn(c, bad) })
	}
	for name, fn := range map[string]func(fiber.Ctx, string, string) error{
		"queries":            func(c fiber.Ctx, o, d string) error { return s.ListQueries(c, o, d, api.ListQueriesParams{}) },
		"create query":       s.CreateQuery,
		"prepare test":       s.PrepareStoredDataSourceConnectionTest,
		"test stored":        s.TestStoredDataSourceConnection,
		"branches":           s.ListDataSourceBranches,
		"repositories":       s.ListDataSourceProviderRepositories,
		"select repository":  s.SelectDataSourceProviderRepository,
		"get":                s.GetDataSource,
		"update":             s.UpdateDataSource,
		"credentials":        s.UpdateDataSourceCredentials,
		"delete":             s.DeleteDataSource,
		"restore":            s.RestoreDataSource,
		"schema":             s.IntrospectDataSourceSchema,
		"refresh schema":     s.RefreshDataSourceSchema,
		"onboarding":         s.GetSnowflakeOnboarding,
		"activation":         s.PrepareSnowflakeDataSourceActivation,
		"write mode":         s.PrepareDataSourceWriteModeRestoration,
		"edit":               s.PrepareDataSourceConfigurationEdit,
		"refresh grant":      s.RefreshDataSourceProviderGrant,
		"prepare revocation": s.PrepareDataSourceProviderGrantRevocation,
		"verify files":       s.VerifyGoogleWorkspaceFiles,
		"revoke": func(c fiber.Ctx, o, d string) error {
			return s.RevokeDataSourceProviderGrant(c, o, d, api.RevokeDataSourceProviderGrantParams{})
		},
		"rotate": func(c fiber.Ctx, o, d string) error {
			return s.RotateDataSourceProviderGrant(c, o, d, api.RotateDataSourceProviderGrantParams{})
		},
		"connect": func(c fiber.Ctx, o, d string) error {
			return s.ConnectDataSourceHTTPOAuth(c, o, d, api.ConnectDataSourceHTTPOAuthParams{})
		},
		"files": func(c fiber.Ctx, o, d string) error {
			return s.ListGoogleWorkspaceFiles(c, o, d, api.ListGoogleWorkspaceFilesParams{})
		},
		"file":   func(c fiber.Ctx, o, d string) error { return s.GetGoogleWorkspaceFile(c, o, d, "file") },
		"sheets": func(c fiber.Ctx, o, d string) error { return s.GetGoogleWorkspaceWorksheets(c, o, d, "file") },
	} {
		check(name, "organization", func(c fiber.Ctx) error { return fn(c, bad, "source") })
		check(name, "data source", func(c fiber.Ctx) error { return fn(c, "org", bad) })
	}
	for name, fn := range map[string]func(fiber.Ctx, string, string, string) error{
		"get query":     s.GetQuery,
		"update query":  s.UpdateQuery,
		"delete query":  s.DeleteQuery,
		"restore query": s.RestoreQuery,
		"purge query":   s.PurgeQuery,
		"execute":       s.ExecuteQuery,
		"executions": func(c fiber.Ctx, o, d, q string) error {
			return s.ListQueryExecutions(c, o, d, q, api.ListQueryExecutionsParams{})
		},
		"execution": func(c fiber.Ctx, o, d, q string) error { return s.GetQueryExecution(c, o, d, q, "run") },
	} {
		check(name, "organization", func(c fiber.Ctx) error { return fn(c, bad, "source", "query") })
		check(name, "data source", func(c fiber.Ctx) error { return fn(c, "org", bad, "query") })
		check(name, "query", func(c fiber.Ctx) error { return fn(c, "org", "source", bad) })
	}
	check("execution", "query execution", func(c fiber.Ctx) error { return s.GetQueryExecution(c, "org", "source", "query", bad) })
	check("create ref", "project", func(c fiber.Ctx) error { return s.CreateDataSourceRef(c, "org", bad, "pipe") })
	check("create ref", "pipeline", func(c fiber.Ctx) error { return s.CreateDataSourceRef(c, "org", "project", bad) })
	check("refs", "project", func(c fiber.Ctx) error { return s.ListDataSourceRefs(c, "org", bad, api.ListDataSourceRefsParams{}) })
	for name, fn := range map[string]func(fiber.Ctx, string, string, string, string) error{
		"get ref":    s.GetDataSourceRef,
		"update ref": s.UpdateDataSourceRef,
		"delete ref": s.DeleteDataSourceRef,
	} {
		check(name, "project", func(c fiber.Ctx) error { return fn(c, "org", bad, "pipe", "ref") })
		check(name, "pipeline", func(c fiber.Ctx) error { return fn(c, "org", "project", bad, "ref") })
		check(name, "data source ref", func(c fiber.Ctx) error { return fn(c, "org", "project", "pipe", bad) })
	}
	check("bindings", "project", func(c fiber.Ctx) error {
		return s.ListDataSourceBindings(c, "org", bad, "env", api.ListDataSourceBindingsParams{})
	})
	check("bindings", "environment", func(c fiber.Ctx) error {
		return s.ListDataSourceBindings(c, "org", "project", bad, api.ListDataSourceBindingsParams{})
	})
	check("binding", "environment", func(c fiber.Ctx) error { return s.GetDataSourceBinding(c, "org", "project", "pipe", bad, "ref") })
	check("upsert", "pipeline", func(c fiber.Ctx) error { return s.UpsertDataSourceBinding(c, "org", "project", bad, "env", "ref") })
	check("unbind", "data source ref", func(c fiber.Ctx) error {
		return s.DeleteDataSourceBinding(c, "org", "project", "pipe", "env", bad, api.DeleteDataSourceBindingParams{})
	})
	check("import", "project", func(c fiber.Ctx) error { return s.ImportODCSArtifacts(c, "org", bad) })
	check("contracts", "project", func(c fiber.Ctx) error { return s.ListODCSContracts(c, "org", bad, api.ListODCSContractsParams{}) })
	check("create contract", "project", func(c fiber.Ctx) error { return s.CreateODCSContract(c, "org", bad) })
	check("get contract", "project", func(c fiber.Ctx) error { return s.GetODCSContract(c, "org", bad, "contract") })
	check("update contract", "contract", func(c fiber.Ctx) error { return s.UpdateODCSContract(c, "org", "project", bad) })
	check("revisions", "contract", func(c fiber.Ctx) error {
		return s.ListODCSRevisions(c, "org", "project", bad, api.ListODCSRevisionsParams{})
	})
	check("create revision", "contract", func(c fiber.Ctx) error { return s.CreateODCSRevision(c, "org", "project", bad) })
	check("revision", "contract", func(c fiber.Ctx) error { return s.GetODCSRevision(c, "org", "project", bad, "revision") })
	check("inspect", "contract", func(c fiber.Ctx) error {
		return s.InspectODCSRevision(c, "org", "project", bad, "revision", api.InspectODCSRevisionParams{})
	})
	check("impact", "contract", func(c fiber.Ctx) error { return s.PreviewODCSRevisionImpact(c, "org", "project", bad) })
	check("artifact", "contract", func(c fiber.Ctx) error {
		return s.GetODCSArtifact(c, "org", "project", bad, "revision", api.GetODCSArtifactParams{})
	})
}

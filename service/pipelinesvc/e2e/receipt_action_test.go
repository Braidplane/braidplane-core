package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gofiber/fiber/v3"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/clock"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/fakes"
	"github.com/Braidplane/braidplane-core/postgres"
	authstore "github.com/Braidplane/braidplane-core/postgres/authorization"
	"github.com/Braidplane/braidplane-core/postgres/compiledplans"
	"github.com/Braidplane/braidplane-core/postgres/deploymentresolutions"
	"github.com/Braidplane/braidplane-core/postgres/driftimpact"
	"github.com/Braidplane/braidplane-core/postgres/events"
	"github.com/Braidplane/braidplane-core/postgres/incrementalcheckpoints"
	"github.com/Braidplane/braidplane-core/postgres/odcscontracts"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	"github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/postgres/users"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/eventssvc"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/userssvc"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

type recoveryQueries struct {
	noopQueryExecutor
	source recoverySource
}

func (q recoveryQueries) ExecuteInline(ctx context.Context, org, ds slug.Slug, op, params map[string]any) (*result.ExecutionResult, error) {
	return q.source.ExecuteInline(ctx, org, ds, op, params)
}

func receiptAction(t *testing.T, source recoverySource, core *pgxpool.Pool, org slug.Slug, member string, policy pipelineruntime.ReceiptRecovery) func(string, int) api.PipelineRunRecord {
	t.Helper()
	txm := postgres.NewTransactionManager(core)
	store, err := pipelinesvc.NewPipelineStore(core, txm, pipelines.New(), odcscontracts.NewRepository())
	require.NoError(t, err)
	userService := userssvc.New(txm, nil, users.NewRepository(), nil, nil, "")
	auth, err := authorization.New(userService, func(ctx context.Context, org, user, key slug.Slug, target model.AuthorizationTarget) (model.AuthorizationFacts, error) {
		return postgres.InRead(postgres.WithoutTransactionChecks(ctx), txm, func(ctx context.Context, db postgres.DBTX) (model.AuthorizationFacts, error) {
			return authstore.Resolve(ctx, db, org, user, key, target)
		})
	})
	require.NoError(t, err)
	admission := &fakes.AdmissionService{}
	runs := pipelineruntime.NewRunStore(txm, core, clock.New(), testutil.FakeRunSucceededNotifier{}, pipelineruns.New())
	svc, err := pipelinesvc.New(
		compiledplans.NewRepository(), deploymentresolutions.NewRepository(), store, core, txm,
		pipelineruns.New(), incrementalcheckpoints.New(), runs, driftimpact.New(),
		recoveryQueries{source: source}, auth, admission, receiptSources{}, &fakes.ProjectsService{},
		&ownershipGitSourceResolver{}, clock.New(), noopPipelineRunProducer{}, noopPipelineGitProducer{},
		eventtest.NewProducer(eventssvc.New(txm, events.New(), clock.New())), noopPipelineRuntimeResolver{},
		testSinkEffectLedger(t, txm), newTestProofLinks(), testutil.FakeRunSucceededNotifier{},
		pipelinesvc.WithReceiptRecovery(policy),
	)
	require.NoError(t, err)
	server := transport.NewServer(userService, nil, nil, nil, auth, nil, admission, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, svc, nil, nil, nil, nil, nil, nil, "", "", false, false, nil)
	app := fiber.New(fiber.Config{ErrorHandler: apierror.Middleware()})
	app.Use(func(c fiber.Ctx) error {
		c.SetContext(transportsecurity.WithPlaintext(c.Context()))
		reqctx.SetUserPrincipal(c, reqctx.UserPrincipal{Slug: slug.Slug(member), Source: reqctx.UserPrincipalSourceSession})
		return c.Next()
	})
	api.RegisterHandlersWithOptions(app, server, api.FiberServerOptions{HandlerMiddlewares: []api.HandlerMiddlewareFunc{transport.RequireMappedOperation}})
	return func(from string, status int) api.PipelineRunRecord {
		t.Helper()
		path := fmt.Sprintf("/organizations/%s/projects/project/environments/dev/runs/%s:recover", org, from)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader("{}"))
		req.Header.Set("Content-Type", "application/json")
		resp, err := app.Test(req, fiber.TestConfig{Timeout: 30 * time.Second})
		require.NoError(t, err)
		defer func() { require.NoError(t, resp.Body.Close()) }()
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, status, resp.StatusCode, string(body))
		var result api.PipelineRunRecord
		if status == 200 {
			require.NoError(t, json.Unmarshal(body, &result))
			require.Equal(t, new("original"), result.Metadata.ReplayOfRunSlug)
			var statuses []string
			require.NoError(t, core.QueryRow(t.Context(), `SELECT array_agg(metadata->>'pipeline_run_status' ORDER BY id)
 FROM events WHERE event_class='security_audit' AND actor_slug=$1 AND metadata->>'pipeline_run_slug'=$2
 AND metadata->>'replay_of_run_slug'='original' AND metadata->>'recovery_input_mode'='pinned'
 AND metadata->>'pipeline_version_spec_hash'=$3`, member, result.Metadata.RunSlug, result.Metadata.PipelineVersionSpecHash).Scan(&statuses))
			require.Equal(t, []string{"recovery_requested", string(result.Metadata.Status)}, statuses)
		}
		return result
	}
}

func checkReports(t *testing.T, dest *pgxpool.Pool, size int, completed bool) {
	t.Helper()
	// Sequence increments survive rollback. Repeating an insert cannot hide behind an identical final result.
	var detailsOK, totalsOK bool
	require.NoError(t, dest.QueryRow(t.Context(), `SELECT
 (SELECT count(*)=$1::bigint+1 AND count(*) FILTER(WHERE id=0 AND amount=7.77 AND attempt=0)=1
 FROM details)
 AND NOT EXISTS (SELECT 1,i::numeric/100 FROM generate_series(1,$1::bigint) i
 EXCEPT ALL SELECT id,amount FROM details WHERE id=1)
 AND (SELECT last_value=$1 AND is_called FROM details_attempt_seq),
 (SELECT count(*)=1+$2::boolean::int AND count(*) FILTER(WHERE id=0 AND amount=7.77 AND attempt=0)=1
 AND count(*) FILTER(WHERE id=1 AND amount=$1::numeric*($1+1)/200)=$2::boolean::int FROM totals)
 AND (SELECT last_value=1 AND is_called=$2 FROM totals_attempt_seq)`, size, completed).Scan(&detailsOK, &totalsOK))
	require.True(t, detailsOK)
	require.True(t, totalsOK)
}

// A point-in-time database copy retains matching rows and receipts but has a new identity.
func restoreReports(t *testing.T, core, dest *pgxpool.Pool) *pgxpool.Pool {
	t.Helper()
	cfg := dest.Config()
	source := pgx.Identifier{cfg.ConnConfig.Database}.Sanitize()
	cfg.ConnConfig.Database += "__restored"
	name := pgx.Identifier{cfg.ConnConfig.Database}.Sanitize()
	dest.Reset()
	_, err := core.Exec(t.Context(), "CREATE DATABASE "+name+" TEMPLATE "+source)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := core.Exec(ctx, "DROP DATABASE "+name)
		require.NoError(t, err)
	})
	clone, err := pgxpool.NewWithConfig(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(clone.Close)
	return clone
}

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/google/uuid"

	pg "github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/connector/resultcapture"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/must"
	run "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/tenantfixture"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/stretchr/testify/require"
)

type resultWriter struct {
	recoverySinkExecutor
	db    *pg.Connector
	crash bool
}

func (w *resultWriter) ExecuteSnapshot(ctx context.Context, _, _ slug.Slug, op contractplan.OperationContent, params map[string]any, _ *run.IncrementalCheckpointInput) (*result.ExecutionResult, *run.IncrementalCheckpointObservation, error) {
	typed := map[string]types.TypedParam{}
	for name, v := range params {
		typed[name] = types.TypedParam{Value: v, DataType: "text"}
	}
	statement, err := queriessvc.ExtractQueryStatement(op.Data)
	if err != nil {
		return nil, nil, err
	}
	if w.crash && resultcapture.From(ctx).Attempt == "claimed" {
		return nil, nil, xerror.Unexpected().Detail("worker lost before dispatch")
	}
	r, err := w.db.Execute(ctx, statement, typed)
	if err == nil && w.crash && resultcapture.From(ctx).Confirmed {
		return nil, nil, xerror.Unexpected().Detail("worker lost after commit")
	}
	return r, nil, err
}

type resultPermissions struct {
	authorization.Service
	revoked bool
}

func (p resultPermissions) Can(context.Context, authorization.Input) (bool, error) {
	return !p.revoked, nil
}

func TestCapturedResult(t *testing.T) {
	if testing.Short() {
		t.Skip("requires Core and destination PostgreSQL")
	}
	pool := openIntegrationPool(t)
	ctx := t.Context()
	org := must.Slug(fmt.Sprintf("result-%d", time.Now().UnixNano()))
	project := defaultProjectSlug
	env := seedCompletionSource(t, pool, org, project, "prod", "report")
	txm := postgres.NewTransactionManager(pool)
	// The pipeline shard provides PostgreSQL but no dedicated connector server.
	// Keep the receipt and reporting tables outside the Core database.
	destination := tenantfixture.OpenDatabase(t).Config().ConnConfig
	db, err := pg.New(transportsecurity.WithPlaintext(ctx), pg.Config{
		Host: destination.Host, Port: int(destination.Port), Database: destination.Database,
		User: destination.User, Password: destination.Password, SSLMode: "disable",
		AllowPrivateHosts: true, ConnectTimeout: 5,
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	table := fmt.Sprintf("report_%d", time.Now().UnixNano())
	exec := func(sql string) { t.Helper(); _, err := db.ExecuteStatement(ctx, sql, nil); require.NoError(t, err) }
	exec("CREATE TABLE public." + table + " (batch text PRIMARY KEY, cents bigint NOT NULL)")
	defer exec("DROP TABLE public." + table)
	exec("CREATE TABLE public.braidplane_result_receipts(effect text PRIMARY KEY,digest text NOT NULL)")
	defer exec("DROP TABLE public.braidplane_result_receipts")
	out := resultcapture.Output{Table: table, Key: "batch", Grain: "batch", Columns: []resultcapture.Column{{Name: "batch", Type: "text", Unit: "id"}, {Name: "cents", Type: "bigint", Unit: "EUR cents"}}}
	policy := resultcapture.Policy{Set: "settlement", MaxRows: 500, MaxBytes: 512 * 1024, Outputs: map[string]resultcapture.Output{"total": out}}
	management := pipelinesvc.ResultManagement{Transactions: txm, Permissions: resultPermissions{}, Protection: func(context.Context, postgres.DBTX, authorization.ResultManager, string, string) error { return nil }}
	manager := authorization.ResultManager{Access: authorization.ApplicationAccess{User: "operator", PrincipalID: "member:1", Organization: org, OrganizationID: "1", EnvironmentID: "1", Source: authorization.SourceSession, Project: authorization.ApplicationTarget{ID: "projects:1", Target: model.AuthorizationTarget{Kind: "projects", Slug: project}}, Environment: authorization.ApplicationTarget{ID: "project_environments:1", Target: model.AuthorizationTarget{Kind: "project_environments", ProjectSlug: project, EnvironmentSlug: "prod"}}}, Pipeline: authorization.ApplicationTarget{ID: "pipelines:1", Target: model.AuthorizationTarget{Kind: "pipelines", ProjectSlug: project, Slug: "report"}}}
	start := func(attempt string) int64 {
		t.Helper()
		var version int64
		require.NoError(t, pool.QueryRow(ctx, `INSERT INTO pipeline_runs(project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,pipeline_slug,run_slug,source_environment_slug,status,duration_ms,step_slug,timeline)
 SELECT project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,pipeline_slug,$2,source_environment_slug,'running',0,'total','{}' FROM pipeline_runs WHERE project_environment_id=$1 AND run_slug='template' RETURNING pipeline_version_id`, env, attempt).Scan(&version))
		return version
	}
	finish := func(attempt, status string) {
		t.Helper()
		_, err := pool.Exec(ctx, "UPDATE pipeline_runs SET status=$3,ended_at=now() WHERE project_environment_id=$1 AND run_slug=$2", env, attempt, status)
		require.NoError(t, err)
	}
	start("off")
	finish("off", "succeeded")
	_, err = management.Status(ctx, manager, "off")
	require.Error(t, err)
	require.NoError(t, management.Configure(ctx, manager, &policy))
	version := start("first")
	raw, err := json.Marshal(map[string]string{"type": "postgres", "sql": out.Statement()})
	require.NoError(t, err)
	wrapped, err := json.Marshal(map[string]string{"statement": string(raw)})
	require.NoError(t, err)
	write := func(attempt, effect string, cents int, crash bool) error {
		runtime := pipelineruntime.NewSinkRuntime(&resultWriter{db: db, crash: crash}, testSinkEffectLedger(t, txm))
		input := &pipelineruntime.SinkRuntimeInput{
			OrgSlug: org, ProjectSlug: project, EnvironmentSlug: "prod", PipelineSlug: "report", RunSlug: attempt, ReplayIdentity: effect, ExclusiveEffectClaim: true,
			SinkStepSlug: "total", SinkBackend: model.SinkBackendDB, SinkDataSourceSlug: "reports", SinkOperationRef: "write", OperationSnapshot: &contractplan.OperationContent{Data: wrapped}, BindingRevision: "r1",
			ResultPostgres: true, ResultVersion: version, ResultPlan: "compiled", ResultOperations: map[slug.Slug]contractplan.Operation{"total": {Step: "total", Role: "sink", DataSource: "reports", Slug: "write", Content: raw, Digest: "digest", Revision: "v1"}}, ResultTargets: []deploymentplan.Target{{Step: "total", Role: "sink", DataSource: "reports", BindingRevision: "r1"}},
			IdempotencyClass: spec.SinkIdempotencyClassNaturallyIdempotent, IdempotencyKey: "key-" + effect,
			SourceResult: run.NewStepResult(result.NewSQLResult("postgres", &result.SQLResult{Rows: []map[string]any{{"batch": "jan", "cents": cents}}, ColumnNames: []string{"batch", "cents"}, RowCount: 1}, 0, nil)),
		}
		if attempt == "empty" {
			input.SourceResult = run.NewStepResult(result.NewSQLResult("postgres", &result.SQLResult{ColumnNames: []string{"batch", "cents"}}, 0, nil))
		}
		return runtime.Execute(ctx, input)
	}
	require.Error(t, management.Delete(ctx, manager, "first"))
	require.ErrorContains(t, write("first", "first", 10650, true), "worker lost")
	exec("UPDATE public." + table + " SET cents=99")
	require.NoError(t, write("first", "first", 10650, false))
	require.NoError(t, write("first", "first", 10650, false))
	require.Error(t, write("first", "first", 1, false))
	rows, err := db.ExecuteStatement(ctx, "SELECT cents FROM public."+table, nil)
	require.NoError(t, err)
	require.EqualValues(t, 99, rows.Rows[0]["cents"])
	finish("first", "succeeded")
	status, err := management.Status(ctx, manager, "first")
	require.NoError(t, err)
	require.Equal(t, "available", status.State)
	require.Equal(t, 7*24*time.Hour, status.ExpiresAt.Sub(status.CapturedAt))
	var resultID uuid.UUID
	require.NoError(t, pool.QueryRow(ctx, "SELECT result_id FROM pipeline_results WHERE project_environment_id=$1 AND run_slug='first'", env).Scan(&resultID))
	selection := pipelinesvc.ResultSelection{Organization: org, Project: project, Environment: "prod", Pipeline: "report", Attempt: "first", ID: resultID, Schema: resultcapture.Digest(policy.Outputs)}
	reader := pipelinesvc.ResultReader{Transactions: txm, Permissions: resultPermissions{}, Resolve: func(context.Context, postgres.DBTX, pipelinesvc.ResultSelection, json.RawMessage, resultcapture.Policy) (authorization.ApplicationAccess, error) {
		access := manager.Access
		access.Operation = "readApplicationDetail"
		access.Application = authorization.ApplicationTarget{ID: "applications:1", Target: model.AuthorizationTarget{Kind: "applications", Slug: "review", ProjectSlug: project, EnvironmentSlug: "prod"}}
		access.Attempts = []authorization.ApplicationAttempt{{Mode: "ordinary", Producer: manager.Pipeline, Run: authorization.ApplicationTarget{ID: "runs:1", Target: model.AuthorizationTarget{Kind: "runs", Slug: "first", ProjectSlug: project, EnvironmentSlug: "prod"}}, Bindings: []authorization.ApplicationBinding{{Source: authorization.ApplicationTarget{ID: "datasources:1", Target: model.AuthorizationTarget{Kind: "datasources", Slug: "reports"}}, Query: authorization.ApplicationTarget{ID: "queries:1", Target: model.AuthorizationTarget{Kind: "queries", Slug: "write", DataSourceSlug: "reports"}}}}}}
		return access, nil
	}}
	data, err := reader.Release(ctx, selection)
	require.NoError(t, err)
	require.JSONEq(t, `{"total":[{"batch":"jan","cents":10650}]}`, string(data))
	reader.Permissions = resultPermissions{revoked: true}
	data, err = reader.Release(ctx, selection)
	require.Error(t, err)
	require.Empty(t, data)
	reader.Permissions = resultPermissions{}
	other := manager
	other.Access.Organization = "elsewhere"
	_, err = management.Status(ctx, other, "first")
	require.Error(t, err)
	policy.Days = 45
	require.NoError(t, management.Configure(ctx, manager, &policy))
	start("second")
	start("third")
	done := make(chan error, 2)
	for _, name := range []string{"second", "third"} {
		go func() { done <- write(name, name, 10650, false) }()
	}
	require.NoError(t, <-done)
	require.NoError(t, <-done)
	finish("second", "succeeded")
	finish("third", "succeeded")
	var ids int
	require.NoError(t, pool.QueryRow(ctx, "SELECT count(DISTINCT result_id) FROM pipeline_results WHERE project_environment_id=$1", env).Scan(&ids))
	require.Equal(t, 3, ids)
	status, err = management.Status(ctx, manager, "second")
	require.NoError(t, err)
	require.Equal(t, 45*24*time.Hour, status.ExpiresAt.Sub(status.CapturedAt))
	require.NoError(t, management.Delete(ctx, manager, "first"))
	data, err = reader.Release(ctx, selection)
	require.Error(t, err)
	require.Empty(t, data)
	// Simulate restoring an older copy and replaying the separately retained deletion.
	_, err = pool.Exec(ctx, "UPDATE pipeline_results SET state='available',payloads=(SELECT payloads FROM pipeline_results WHERE project_environment_id=$1 AND run_slug='third') WHERE project_environment_id=$1 AND run_slug='first'", env)
	require.NoError(t, err)
	require.NoError(t, management.Delete(ctx, manager, "first"))
	data, err = reader.Release(ctx, selection)
	require.Error(t, err)
	require.Empty(t, data)
	_, err = pool.Exec(ctx, "UPDATE pipeline_results SET expires_at=now() WHERE project_environment_id=$1 AND run_slug='second'", env)
	require.NoError(t, err)
	status, err = management.Status(ctx, manager, "second")
	require.NoError(t, err)
	require.Equal(t, "expired", status.State)
	for _, origin := range []string{"first", "second"} {
		attempt := "retry-" + origin
		start(attempt)
		require.Error(t, write(attempt, origin, 10650, false))
		finish(attempt, "failed")
	}
	require.NoError(t, dbgen.New(pool).PurgePipelineResults(ctx, org))
	start("empty")
	require.NoError(t, write("empty", "empty", 0, false))
	finish("empty", "succeeded")
	status, err = management.Status(ctx, manager, "empty")
	require.NoError(t, err)
	require.Equal(t, "no_op", status.State)
	start("lost")
	require.ErrorContains(t, write("lost", "lost", 42, true), "worker lost")
	finish("lost", "failed")
	start("recover")
	require.NoError(t, write("recover", "lost", 42, false))
	finish("recover", "succeeded")
	var origin, owner string
	require.NoError(t, pool.QueryRow(ctx, "SELECT manifest->'total'->>'Effect',manifest->'total'->>'Attempt' FROM pipeline_results WHERE project_environment_id=$1 AND run_slug='recover' AND state='available'", env).Scan(&origin, &owner))
	require.Equal(t, "lost", origin)
	require.Equal(t, "recover", owner)
	// Even a successful SQL statement is insufficient if RETURNING differs.
	exec("CREATE FUNCTION public." + table + "_rewrite() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.cents := NEW.cents + 1; RETURN NEW; END $$")
	defer exec("DROP FUNCTION public." + table + "_rewrite()")
	exec("CREATE TRIGGER rewrite BEFORE INSERT OR UPDATE ON public." + table + " FOR EACH ROW EXECUTE FUNCTION public." + table + "_rewrite()")
	start("changed")
	require.Error(t, write("changed", "changed", 21, false))
	finish("changed", "failed")
	exec("DROP TRIGGER rewrite ON public." + table)
	unchanged, err := db.ExecuteStatement(ctx, "SELECT cents FROM public."+table, nil)
	require.NoError(t, err)
	require.EqualValues(t, 42, unchanged.Rows[0]["cents"])
	start("claimed")
	require.ErrorContains(t, write("claimed", "claimed", 71, true), "worker lost before dispatch")
	require.NoError(t, write("claimed", "claimed", 71, false))
	finish("claimed", "succeeded")
	status, err = management.Status(ctx, manager, "claimed")
	require.NoError(t, err)
	require.Equal(t, "available", status.State)
	policy.Outputs["lines"] = out
	require.NoError(t, management.Configure(ctx, manager, &policy))
	start("partial")
	require.NoError(t, write("partial", "partial", 1, false))
	finish("partial", "succeeded")
	start("failed")
	require.NoError(t, write("failed", "failed", 1, false))
	finish("failed", "failed")
	for name, want := range map[string]string{"partial": "unavailable", "failed": "failed", "first": "deleted", "second": "expired"} {
		var state string
		var empty bool
		require.NoError(t, pool.QueryRow(ctx, "SELECT state,payloads='{}' FROM pipeline_results WHERE project_environment_id=$1 AND run_slug=$2", env, name).Scan(&state, &empty))
		require.Equal(t, want, state)
		require.True(t, empty)
	}
	require.NoError(t, management.Configure(ctx, manager, nil))
	start("disabled")
	_, err = management.Status(ctx, manager, "disabled")
	require.Error(t, err)
}

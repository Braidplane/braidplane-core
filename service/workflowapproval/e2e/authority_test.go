package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/clock"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	run "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelinetriggers"
	"github.com/Braidplane/braidplane-core/postgres/queries"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	"github.com/Braidplane/braidplane-core/service/workflowapproval"
	use "github.com/Braidplane/braidplane-core/service/workflowusesvc"
)

type resolver struct{ scope use.Scope }

func (r *resolver) Resolve(context.Context, slug.Slug, slug.Slug) (use.Scope, error) {
	return r.scope, nil
}

func TestCurrentPermissions(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL")
	}
	ctx := t.Context()
	pool := e2edb.OpenIsolatedPostgresPool(t, "workflow authorization")
	exec := func(sql string) { t.Helper(); _, err := pool.Exec(ctx, sql); require.NoError(t, err) }
	exec(seedApproval)
	txm := postgres.NewTransactionManager(pool)
	org := slug.Slug("tenant")
	r := &resolver{scope: use.Scope{Organization: org, Workflow: "weekly", Project: "project", Environment: "dev", Pipeline: "pipeline", Definition: [32]byte{1}, Purpose: "report", ScheduleUTC: "manual", Sources: []use.Source{{Provider: model.DataSourceTypeGoogleWorkspace, Connection: "sheet", Operation: "report", Resource: "table", Binding: [32]byte{2}}}}}
	auth := func(name slug.Slug) *workflowapproval.Authority {
		t.Helper()
		in := authorization.Input{OrgSlug: &org, Source: authorization.SourceSession, UserSlug: name}
		if name == "machine" {
			in.Source, in.APIKeySlug, in.UserSlug = authorization.SourceAPIKey, name, ""
		}
		a, err := workflowapproval.New(ctx, txm, r, in)
		require.NoError(t, err)
		return a
	}
	service := func(a *workflowapproval.Authority) *use.Service {
		s, err := use.New(txm, clock.New(), a)
		require.NoError(t, err)
		return s
	}
	author, admin, reader, key := auth("author"), auth("admin"), auth("reader"), auth("machine")
	for _, p := range []use.Principal{reader.Caller(), key.Caller()} {
		r.scope.Grants = append(r.scope.Grants, use.Grant{Recipient: p, Action: use.Read})
	}
	save := use.Grant{Recipient: author.Caller(), Action: use.Save}
	r.scope.Grants = append(r.scope.Grants, save)
	s := service(author)
	for _, other := range []*workflowapproval.Authority{admin, reader, key} {
		_, err := service(other).Review(ctx, org, "weekly")
		require.Error(t, err)
	}
	_, err := workflowapproval.New(ctx, txm, r, authorization.Input{OrgSlug: &org, Source: authorization.SourceDelegatedUser, UserSlug: "author"})
	require.Error(t, err)
	otherOrg := slug.Slug("other")
	_, err = workflowapproval.New(ctx, txm, r, authorization.Input{OrgSlug: &otherOrg, Source: authorization.SourceSession, UserSlug: "author"})
	require.Error(t, err)
	review := func() (use.Review, error) { return s.Review(ctx, org, "weekly") }
	_, err = review()
	require.Error(t, err, "source metadata alone is insufficient")
	exec(`INSERT INTO role_permissions(role_id,permission_id) SELECT 1,id FROM permissions WHERE resource='queries' AND action='execute'`)
	approved, err := review()
	require.NoError(t, err)
	exec(`DELETE FROM role_permissions WHERE role_id=1 AND permission_id IN (SELECT id FROM permissions WHERE resource='pipelines')`)
	_, err = s.Decide(ctx, approved, use.Approve, time.Now().Add(time.Hour))
	require.Error(t, err, "workflow management lost after review")
	exec(`INSERT INTO role_permissions(role_id,permission_id) SELECT 1,id FROM permissions WHERE resource='pipelines' AND action='update'`)
	revision, err := s.Decide(ctx, approved, use.Approve, time.Now().Add(time.Hour))
	require.NoError(t, err)
	repo := queries.New()
	var execution slug.Slug
	write := func() {
		t.Helper()
		execution = slug.Slug(fmt.Sprintf("execution-%d", revision))
		origin := use.Copy{Revision: revision, Kind: "query", Created: time.Now().UTC()}
		require.NoError(t, s.Use(ctx, org, "weekly", save, origin, func(ctx context.Context) error {
			return txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
				_, err := repo.CreateExecution(ctx, tx, org, "sheet", "report", &queries.CreateExecutionParams{Slug: execution, Status: "success", Result: []byte(`{"rows":[["synthetic"]]}`)})
				return err
			})
		}))
	}
	write()
	read := func(a *workflowapproval.Authority) error {
		return service(a).QueryHistory(ctx, org, "weekly", "sheet", "report", a.Caller(), func(ctx context.Context) error {
			return txm.RunRead(ctx, func(ctx context.Context, tx postgres.DBTX) error {
				row, err := repo.GetExecution(ctx, tx, org, "sheet", "report", execution)
				if err != nil {
					return err
				}
				require.JSONEq(t, `{"rows":[["synthetic"]]}`, string(row.Result))
				return nil
			})
		})
	}
	_, err = repo.GetExecution(ctx, pool, org, "sheet", "report", execution)
	require.Error(t, err)
	require.NoError(t, read(reader))
	require.NoError(t, read(key))
	require.Error(t, read(admin))
	exec(`DELETE FROM role_permissions WHERE role_id=3`)
	require.Error(t, read(reader))
	require.Error(t, read(key))
	exec(`INSERT INTO role_permissions(role_id,permission_id) SELECT 3,id FROM permissions WHERE resource='queries' AND action='read';
 DELETE FROM organization_members WHERE user_id=3;
 INSERT INTO organization_members(organization_id,user_id,role_id) VALUES(101,3,3);`)
	require.Error(t, read(auth("reader")))
	require.NoError(t, read(key))
	exec(`DELETE FROM role_permissions WHERE role_id=1 AND permission_id IN (SELECT id FROM permissions WHERE resource='datasources')`)
	require.Error(t, read(key), "approver lost permission on the source")
	exec(`INSERT INTO role_permissions(role_id,permission_id) SELECT 1,id FROM permissions WHERE resource='datasources' AND action='read'`)
	require.NoError(t, read(key))
	exec(`UPDATE queries SET data='{"range":"A1:B2"}' WHERE slug='report'`)
	require.Error(t, read(key), "saved operation changed")
	renew := func() {
		t.Helper()
		approved, err = review()
		require.NoError(t, err)
		revision, err = s.Decide(ctx, approved, use.Approve, time.Now().Add(time.Hour))
		require.NoError(t, err)
		require.Error(t, read(key), "replacement approval cannot recover an older result")
		write()
		require.NoError(t, read(key))
	}
	renew()
	exec(`UPDATE data_source_bindings SET updated_at=updated_at+interval '1 minute'`)
	require.Error(t, read(key), "binding changed")
	renew()
	exec(`UPDATE data_sources SET is_active=false WHERE id=1`)
	require.Error(t, read(key))
	exec(`UPDATE data_sources SET is_active=true,deleted_at=now() WHERE id=1`)
	require.Error(t, read(key))
	_, err = service(admin).WithdrawApproval(ctx, org, "weekly", revision-1)
	require.Error(t, err)
	_, err = service(key).WithdrawApproval(ctx, org, "weekly", revision)
	require.Error(t, err)
	_, err = service(auth("reader")).WithdrawApproval(ctx, org, "weekly", revision)
	require.Error(t, err)
	_, err = service(admin).WithdrawApproval(ctx, org, "weekly", revision)
	require.NoError(t, err)
}

const seedApproval = `
 INSERT INTO organizations(id,name,slug) VALUES(101,'Tenant','tenant'),(102,'Other','other');
 INSERT INTO users(id,slug,email,role,verified_at) VALUES
 (1,'author','author@example.test','user',now()),(2,'admin','admin@example.test','user',now()),(3,'reader','reader@example.test','user',now());
 INSERT INTO roles(id,organization_id,name,slug) VALUES(1,101,'Author','author'),(2,101,'Admin','admin'),(3,101,'Reader','reader');
 INSERT INTO organization_members(organization_id,user_id,role_id) VALUES(101,1,1),(101,2,2),(101,3,3);
 INSERT INTO api_keys(organization_id,name,slug,token_hash,token_prefix,role_id) VALUES(101,'Machine','machine','synthetic','test',3);
 INSERT INTO permissions(resource,action) VALUES ('pipelines','update'),('queries','execute'),('queries','read'),('datasources','read') ON CONFLICT DO NOTHING;
 INSERT INTO role_permissions(role_id,permission_id) SELECT 1,id FROM permissions WHERE (resource,action) IN (('pipelines','update'),('datasources','read'));
 INSERT INTO role_permissions(role_id,permission_id) SELECT 3,id FROM permissions WHERE resource='queries' AND action='read';
 INSERT INTO credentials(id,organization_id,slug,kind,credential_type,status) VALUES(1,101,'secret','static_secret','environment_secret','active');
 INSERT INTO data_sources(id,organization_id,credential_id,slug,name,type,config,is_active) VALUES(1,101,1,'sheet','Sheet','google_workspace','{}',true);
 INSERT INTO queries(data_source_id,slug,name,data) VALUES(1,'report','Report',jsonb_build_object('statement','{"type":"google_workspace","resource":"spreadsheet","spreadsheet_id":"book","operation":"read","worksheet_id":0,"range":"A1:A2"}'::text));
 INSERT INTO projects(id,organization_id,slug,name) VALUES(1,101,'project','Project');
 INSERT INTO pipeline_specs(project_id,slug,spec_jsonb,source_path,source_ref,last_applied_commit) VALUES(1,'pipeline','{"metadata":{"slug":"pipeline"},"steps":[{"kind":"query","slug":"fetch","query":{"data_source_ref":"source","operation_ref":"report","operation_type":"google_workspace"}}]}','pipelines/test.json','main','commit');
 INSERT INTO environments(id,organization_id,slug,name) VALUES(1,101,'dev','Dev');
 INSERT INTO project_environments(id,organization_id,project_id,environment_id) VALUES(1,101,1,1);
 INSERT INTO data_source_refs(id,pipeline_spec_id,slug,name,data_source_type,required_capabilities) SELECT 1,id,'source','Source','google_workspace','{}' FROM pipeline_specs;
 INSERT INTO data_source_bindings(project_environment_id,data_source_ref_id,data_source_id,project_id,organization_id,pipeline_spec_id) SELECT 1,1,1,1,101,id FROM pipeline_specs;`

func TestDeploymentDecision(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL")
	}
	ctx := t.Context()
	pool := e2edb.OpenIsolatedPostgresPool(t, "workflow deployment")
	exec := func(sql string) { t.Helper(); _, err := pool.Exec(ctx, sql); require.NoError(t, err) }
	exec(seedApproval)
	exec(`
 INSERT INTO permissions(resource,action) VALUES ('pipelines','execute') ON CONFLICT DO NOTHING;
 INSERT INTO role_permissions(role_id,permission_id) SELECT 1,id FROM permissions WHERE action='execute' AND resource IN ('queries','pipelines');
 INSERT INTO credentials(id,organization_id,slug,kind,credential_type,status) VALUES(2,101,'dest-key','static_secret','environment_secret','active');
 INSERT INTO data_sources(id,organization_id,credential_id,slug,name,type,config,is_active) VALUES(2,101,2,'warehouse','Warehouse','postgres','{}',true);
 INSERT INTO queries(data_source_id,slug,name,data) VALUES(2,'publish','Publish',jsonb_build_object('statement','{"sql":"INSERT INTO totals SELECT 42"}'::text));
 INSERT INTO data_source_refs(id,pipeline_spec_id,slug,name,data_source_type,required_capabilities) SELECT 2,id,'target','Target','postgres','{}' FROM pipeline_specs;
 INSERT INTO data_source_bindings(project_environment_id,data_source_ref_id,data_source_id,project_id,organization_id,pipeline_spec_id) SELECT 1,2,2,1,101,id FROM pipeline_specs;
 UPDATE pipeline_specs SET spec_jsonb=jsonb_insert(spec_jsonb,'{steps,1}','{"kind":"sink","slug":"send","sink":{"data_source_ref":"target","operation_ref":"publish","operation_type":"sql","input":"fetch"}}');
 INSERT INTO pipeline_versions(id,project_id,pipeline_slug,spec_hash,spec_jsonb) SELECT 1,1,'pipeline','hash',spec_jsonb FROM pipeline_specs;
 UPDATE pipeline_specs SET current_version_id=1;
 INSERT INTO pipeline_compiled_plans(project_id,pipeline_slug,digest,authored_spec_hash,format_version,materialization) VALUES(1,'pipeline','compiled','hash',1,'compiled'::bytea);
 INSERT INTO pipeline_deployment_resolutions(project_id,project_environment_id,pipeline_slug,compiled_digest,digest,materialization) VALUES(1,1,'pipeline','compiled','resolution','materialized'::bytea);
 INSERT INTO pipeline_deployments(project_id,project_environment_id,pipeline_slug,current_version_id,current_resolution_digest,deployed_by_actor_type) VALUES(1,1,'pipeline',1,'resolution','user');`)
	txm := postgres.NewTransactionManager(pool)
	target := workflowapproval.Target{Org: "tenant", Project: "project", Environment: "dev", Pipeline: "pipeline"}
	actor := model.UserEventActor("author")
	open := func() *workflowapproval.Plan {
		p, err := workflowapproval.Open(ctx, txm, target, authorization.Input{OrgSlug: &target.Org, Source: authorization.SourceSession, UserSlug: "author"})
		require.NoError(t, err)
		return p
	}
	p := open()
	initial, err := p.Review(ctx, "report", "", "", nil)
	require.NoError(t, err)
	require.Equal(t, target.Org, initial.Scope.Grants[len(initial.Scope.Grants)-1].Destination.Operator)
	r, err := p.Review(ctx, "report", "", "finance", []string{"member/reader", "api-key/machine"})
	require.NoError(t, err)
	require.Len(t, r.Scope.Grants, 5)
	exec(`INSERT INTO roles(id,organization_id,name,slug) VALUES(4,101,'Scoped','scoped');
 INSERT INTO role_permissions(role_id,permission_id) SELECT 4,id FROM permissions WHERE resource='queries' AND action='execute';
 INSERT INTO authorization_scoped_grants(organization_id,member_id,role_id,scope,target_kind,target_id)
 SELECT 101,m.id,4,'resource','queries',q.id FROM organization_members m CROSS JOIN queries q WHERE m.user_id=1 AND q.slug='report';
 DELETE FROM role_permissions WHERE role_id=1 AND permission_id IN (SELECT id FROM permissions WHERE resource='queries' AND action='execute')`)
	sourceOnly := r.Scope
	sourceOnly.Grants = nil
	_, err = p.Authority.Authorizer(ctx, sourceOnly)
	require.NoError(t, err)
	_, err = open().Review(ctx, "report", "", "finance", nil)
	require.Error(t, err)
	_, err = p.Service.Decide(ctx, r, use.Approve, time.Now().Add(time.Hour))
	require.Error(t, err)
	exec(`INSERT INTO role_permissions(role_id,permission_id) SELECT 1,id FROM permissions WHERE resource='queries' AND action='execute'`)
	_, err = p.Service.Decide(ctx, r, use.Approve, time.Time{})
	require.NoError(t, err)
	bound, pin, err := workflowapproval.BindRun(ctx, txm, target, actor, 1, "resolution", nil, false)
	require.NoError(t, err)
	raw, err := json.Marshal(jobs.PipelineRunExecutionArgs{WorkflowUse: pin, Actor: actor, OrganizationSlug: target.Org, ProjectSlug: target.Project, EnvironmentSlug: target.Environment, PipelineSlug: target.Pipeline, Source: run.RunSourceSummary{Type: model.PipelineRunSourceTypeManual, Entrypoint: model.PipelineRunSourceEntrypointUI}})
	require.NoError(t, err)
	require.NotContains(t, string(raw), "spreadsheet_id")
	var queued jobs.PipelineRunExecutionArgs
	require.NoError(t, json.Unmarshal(raw, &queued))
	require.Equal(t, pin, queued.WorkflowUse)
	claimed, _, err := workflowapproval.BindRun(ctx, txm, target, queued.Actor, 1, "resolution", queued.WorkflowUse, false)
	require.NoError(t, err)
	exec(`UPDATE data_sources SET connection_test_revision=connection_test_revision+1,updated_at=now()`)
	require.NoError(t, workflowapproval.CheckDelivery(claimed, "warehouse", "publish"))
	send := func() error {
		return workflowapproval.CheckDispatch(claimed, target.Org, "warehouse", true, []byte(`{"sql":"INSERT INTO totals SELECT 42"}`))
	}
	require.NoError(t, send())
	require.Error(t, workflowapproval.VerifyPin(ctx, queued.WorkflowUse))
	require.NoError(t, workflowapproval.VerifyPin(claimed, queued.WorkflowUse))
	require.NoError(t, workflowapproval.CheckDelivery(bound, "warehouse", "publish"))
	verifyApprovedSnapshot(t, ctx, bound, txm, target, model.DataSourceTypeGoogleWorkspace)
	require.Error(t, workflowapproval.CheckDelivery(bound, "warehouse", "elsewhere"))
	_, _, err = workflowapproval.BindRun(ctx, txm, target, actor, 1, "resolution", pin, true)
	require.NoError(t, err)
	exec(`UPDATE queries SET data=jsonb_build_object('statement','{"sql":"INSERT INTO changed SELECT 42"}'::text) WHERE slug='publish'`)
	require.Error(t, send())
	require.Error(t, workflowapproval.CheckDelivery(claimed, "warehouse", "publish"))
	_, _, err = workflowapproval.BindRun(ctx, txm, target, actor, 1, "resolution", pin, false)
	require.Error(t, err)
	_, err = open().Service.WithdrawApproval(ctx, target.Org, target.Key(), pin.Revision)
	require.NoError(t, err)
	require.Error(t, workflowapproval.Checkpoint(bound))
	exec(`INSERT INTO permissions(resource,action) VALUES ('pipeline_triggers','read') ON CONFLICT DO NOTHING;
 INSERT INTO role_permissions(role_id,permission_id) SELECT 1,id FROM permissions WHERE action='read' AND resource='pipeline_triggers';`)
	tr, err := pipelinetriggers.NewRepository().CreatePipelineTrigger(ctx, pool, target.Org, target.Project, target.Environment, pipelinetriggers.CreatePipelineTriggerParams{
		RuntimeInputKeys: []string{}, Slug: "daily", Name: "Daily", Type: model.PipelineTriggerTypeSchedule, Enabled: true, PipelineSlug: target.Pipeline, Actor: actor,
		VersionPolicy:  model.PipelineTriggerVersionPolicy{Mode: model.PipelineTriggerVersionPolicyModeLatestDeployed},
		ScheduleConfig: &model.PipelineTriggerScheduleConfig{Cron: "0 9 * * *", Timezone: "UTC", MisfirePolicy: model.PipelineTriggerScheduleMisfirePolicySkip},
	})
	require.NoError(t, err)
	p = open()
	r, err = p.Review(ctx, "report", "daily", "finance", nil)
	require.NoError(t, err)
	_, err = p.Service.Decide(ctx, r, use.Approve, time.Now().Add(time.Hour))
	require.NoError(t, err)
	_, _, err = workflowapproval.BindRun(ctx, txm, target, actor, 1, "resolution", nil, false)
	require.Error(t, err)
	fire := &run.RunSourceScheduleSummary{TriggerSlug: tr.Slug, TriggerRevision: tr.Revision, Cron: tr.ScheduleConfig.Cron, Timezone: "UTC", ScheduledFireAt: time.Now(), ActualFireAt: time.Now()}
	schedule := func() error {
		_, _, err := workflowapproval.BindSchedule(ctx, txm, target, model.SystemEventActor(), 1, "resolution", fire)
		return err
	}
	require.NoError(t, schedule())
	fire.TriggerRevision++
	require.Error(t, schedule())
	fire.TriggerRevision--
	_, err = p.Service.WithdrawApproval(ctx, target.Org, target.Key(), r.Revision+1)
	require.NoError(t, err)
	require.Error(t, schedule())
	fresh, err := p.Review(ctx, "report", "daily", "finance", nil)
	require.NoError(t, err)
	_, err = p.Service.Decide(ctx, fresh, use.Approve, time.Now().Add(time.Hour))
	require.NoError(t, err)
	require.Error(t, schedule(), "a later approval cannot authorize an earlier scheduled fire")
	exec(`UPDATE queries SET data=jsonb_build_object('statement','{"type":"google_workspace","resource":"file","operation":"list","drive_id":"shared"}'::text) WHERE slug='report'`)
	r, err = open().Review(ctx, "inventory", "", "finance", nil)
	require.NoError(t, err)
	require.NotEmpty(t, r.Scope.Sources[0].SharedDrive)
	require.NotContains(t, string(r.Scope.Sources[0].SharedDrive), "shared")
	exec(`UPDATE data_sources SET type='bigquery' WHERE id=1;
 UPDATE data_source_refs SET data_source_type='bigquery' WHERE id=1;
 UPDATE queries SET data=jsonb_build_object('statement','{"type":"bigquery","operation":"query","sql":"SELECT 42 AS total"}'::text) WHERE slug='report';
 UPDATE pipeline_specs SET spec_jsonb=jsonb_set(spec_jsonb,'{steps,0,query,operation_type}','"sql"');`)
	p = open()
	r, err = p.Review(ctx, "report", "", "finance", []string{"api-key/machine"})
	require.NoError(t, err)
	_, err = p.Service.Decide(ctx, r, use.Approve, time.Now().Add(time.Hour))
	require.NoError(t, err)
	bound, _, err = workflowapproval.BindRun(ctx, txm, target, actor, 1, "resolution", nil, false)
	require.NoError(t, err)
	verifyApprovedSnapshot(t, ctx, bound, txm, target, model.DataSourceTypeBigQuery)
	require.Error(t, workflowapproval.CheckDispatch(bound, target.Org, "sheet", false, []byte("different operation")))
}

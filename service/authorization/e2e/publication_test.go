package e2e

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/Braidplane/braidplane-core/pkg/connector/resultcapture"
	"github.com/jackc/pgx/v5/pgxpool"

	pg "github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/service/queriessvc"

	"github.com/Braidplane/braidplane-core/pkg/application"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/postgres"
	repository "github.com/Braidplane/braidplane-core/postgres/authorization"
	auth "github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/stretchr/testify/require"
)

func TestApplicationPublication(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	db := e2edb.OpenIsolatedPostgresPool(t, "application publication")
	ctx := t.Context()
	exec := func(sql string) { t.Helper(); _, err := db.Exec(ctx, sql); require.NoError(t, err) }
	seedPublication(exec)
	exec(`INSERT INTO application_targets (id,organization_id,project_id,project_environment_id,slug) OVERRIDING SYSTEM VALUE VALUES (14,10,11,13,'vending'),(25,10,11,23,'vending'),(26,10,21,24,'vending');`)
	r, a := publicationActor(t, db)
	txm := r.Transactions
	target := func(kind, id string, name slug.Slug) auth.ApplicationTarget {
		v := model.AuthorizationTarget{Kind: kind, Slug: name}
		switch kind {
		case "project_environments", "applications", "runs":
			v.EnvironmentSlug = "qa"
			v.ProjectSlug = "billing"
		case "pipelines":
			v.ProjectSlug = "billing"
		case "queries":
			v.DataSourceSlug = "north"
		}
		return auth.ApplicationTarget{ID: kind + ":" + id, Target: v}
	}
	a.Application = target("applications", "14", "vending")
	b, err := os.ReadFile("../../../pkg/application/testdata/vending.yaml")
	require.NoError(t, err)
	q := auth.PublicationRequest{Key: "first", Git: auth.GitSelection{Repository: a.Repository.ID, Branch: "main", Commit: strings.Repeat("a", 40), Manifest: "applications/vending/application.yaml"}}
	reviewed, move := true, false
	b = []byte(strings.Replace(string(b), "metrics:", "      - {slug: station, type: string, nullable: false}\nmetrics:", 1))
	approved, err := application.Open(application.Snapshot{q.Git.Manifest: {Data: b}}, q.Git.Manifest)
	require.NoError(t, err)
	require.Empty(t, approved.Diagnostics())
	var saved []byte
	require.NoError(t, db.QueryRow(ctx, "SELECT data FROM queries WHERE id=17").Scan(&saved))
	approval := queriessvc.ApplicationQueryApproval{
		OrganizationID: a.OrganizationID, ProjectID: a.Project.ID, AttachmentID: a.Environment.ID,
		Binding:      auth.ApplicationBinding{Source: target("datasources", "16", "north"), Query: target("queries", "17", "daily-sales")},
		Shape:        approved.Definition.Datasets[0],
		Select:       pg.ReportingSelect{Role: "reports", Schema: "reports", Table: "sales", Columns: []string{"line", "product", "revenue", "station"}, Filters: []string{"station"}, Key: "line"},
		QueryDigest:  queriessvc.ApplicationQueryDigest(saved, []*queriessvc.QueryParameter{{Slug: "station", Name: "station", DataType: queriessvc.ParameterDataTypeText, IsRequired: true}}),
		ConfigDigest: fmt.Sprintf("%x", sha256.Sum256([]byte("{}"))),
	}
	require.NoError(t, approval.Approve(ctx, r, a, approved.Definition))
	svc := auth.PublicationAuthority{
		ReportingAuthority: r,
		Review: func(_ context.Context, _ auth.ApplicationAccess, g auth.GitSelection) (auth.ReviewedTree, error) {
			head := strings.Repeat("f", 40)
			parents := map[string][]string{}
			if reviewed {
				parents[head] = []string{g.Commit}
			}
			return auth.ReviewedTree{GitSelection: g, ApprovedCommit: g.Commit, Head: head, ReviewID: "review", Protected: true, Parents: parents, Files: application.Snapshot{g.Manifest: {Data: b}}}, nil
		},
		Paths: func(_ context.Context, _ auth.ApplicationAccess, prior *auth.PublishedRevision, next auth.PublishedRevision) error {
			if prior != nil && prior.Manifest != next.Manifest && !move {
				return auth.ErrApplicationUnavailable
			}
			return nil
		},
		Resolve: queriessvc.ResolveApplicationDataset,
		Consume: func(ctx context.Context, tx postgres.DBTX, a auth.ApplicationAccess, digest string) error {
			var isolation string
			if err := tx.QueryRow(ctx, "SHOW transaction_isolation").Scan(&isolation); err != nil || isolation != "read committed" {
				return auth.ErrApplicationUnavailable
			}
			tag, err := tx.Exec(ctx, "DELETE FROM fixture_confirmations WHERE actor=$1 AND digest=$2", a.PrincipalID, digest)
			if err != nil || tag.RowsAffected() != 1 {
				return auth.ErrApplicationUnavailable
			}
			return nil
		},
	}
	compare := func(a auth.ApplicationAccess, q auth.PublicationRequest) auth.PublicationCandidate {
		t.Helper()
		c, err := svc.Compare(ctx, a, q)
		require.NoError(t, err)
		_, err = db.Exec(ctx, "INSERT INTO fixture_confirmations VALUES ($1,$2)", a.PrincipalID, c.Confirmation)
		require.NoError(t, err)
		return c
	}
	apply := func(a auth.ApplicationAccess, q auth.PublicationRequest) auth.PublicationReceipt {
		t.Helper()
		c := compare(a, q)
		e, err := svc.Apply(ctx, a, q, c.Confirmation)
		require.NoError(t, err)
		require.Equal(t, "applied", e.Outcome)
		return e
	}
	originalDefinition := b
	b = []byte(strings.Replace(string(b), "table: {dataset_ref: sales, columns: [{field: revenue,", "table: {dataset_ref: sales, export: true, columns: [{field: revenue, export: true,", 1))
	wider, err := application.Open(application.Snapshot{q.Git.Manifest: {Data: b}}, q.Git.Manifest)
	require.NoError(t, err)
	require.Empty(t, wider.Diagnostics())
	_, err = svc.Compare(ctx, a, q)
	require.Error(t, err)
	b = originalDefinition
	unconfirmed := q
	unconfirmed.Key = "no-protection"
	pending, err := svc.Compare(ctx, a, unconfirmed)
	require.NoError(t, err)
	_, err = svc.Apply(ctx, a, unconfirmed, pending.Confirmation)
	require.ErrorIs(t, err, auth.ErrApplicationUnavailable)
	stale := q
	stale.Key = "changed-selection"
	priorSelection := compare(a, stale)
	stale.Git.Commit = strings.Repeat("7", 40)
	rejected, err := svc.Apply(ctx, a, stale, priorSelection.Confirmation)
	require.NoError(t, err)
	require.Equal(t, "invalid", rejected.Outcome)
	require.Zero(t, rejected.Generation)
	c := compare(a, q)
	reviewed = false
	_, err = svc.Compare(ctx, a, q)
	require.Error(t, err)
	reviewed = true
	rival := q
	rival.Key = "rival"
	rc := compare(a, rival)
	type result struct {
		e            auth.PublicationReceipt
		err          error
		q            auth.PublicationRequest
		confirmation string
	}
	results := make(chan result, 2)
	submit := func(req auth.PublicationRequest, confirmation string) {
		e, err := svc.Apply(postgres.WithConsistentSnapshot(ctx), a, req, confirmation)
		results <- result{e, err, req, confirmation}
	}
	exec("UPDATE project_environments SET deleted_at=now() WHERE id=23")
	go submit(q, c.Confirmation)
	go submit(rival, rc.Confirmation)
	winner, loser := <-results, <-results
	require.NoError(t, winner.err)
	require.NoError(t, loser.err)
	if winner.e.Outcome != "applied" {
		winner, loser = loser, winner
	}
	require.Equal(t, "applied", winner.e.Outcome)
	require.Equal(t, "conflict", loser.e.Outcome)
	var consumed bool
	require.NoError(t, db.QueryRow(ctx, "SELECT NOT EXISTS (SELECT FROM fixture_confirmations WHERE digest=$1)", winner.confirmation).Scan(&consumed))
	require.True(t, consumed)
	exec("UPDATE project_environments SET deleted_at=NULL WHERE id=23")
	db.Reset()
	svc.Transactions = postgres.NewTransactionManager(db)
	recovered, err := svc.Apply(ctx, a, winner.q, winner.confirmation)
	require.NoError(t, err)
	require.Equal(t, winner.e, recovered)
	changed := winner.q
	changed.Expected++
	_, err = svc.Apply(ctx, a, changed, winner.confirmation)
	require.Error(t, err)
	require.NoError(t, svc.Current(ctx, a, 1, winner.e.Revision))
	viewer := a
	viewer.Operation = "openApplication"
	generation, active, err := svc.Active(ctx, viewer)
	require.NoError(t, err)
	require.EqualValues(t, 1, generation)
	require.Equal(t, winner.e.Revision, active.Identity())
	dev := a
	dev.Application = target("applications", "25", "vending")
	dev.Application.Target.EnvironmentSlug = "dev"
	dev.Environment = target("project_environments", "23", "")
	dev.Environment.Target.EnvironmentSlug = "dev"
	dev.EnvironmentID = "22"
	other := a
	other.Project = target("projects", "21", "other")
	other.Application = target("applications", "26", "vending")
	other.Application.Target.ProjectSlug = "other"
	other.Environment = target("project_environments", "24", "")
	other.Environment.Target.ProjectSlug = "other"
	for _, isolated := range []auth.ApplicationAccess{dev, other} {
		h, err := svc.History(ctx, isolated)
		require.NoError(t, err)
		require.Empty(t, h)
		require.Error(t, svc.Current(ctx, isolated, 1, winner.e.Revision))
	}
	_, err = svc.Compare(ctx, dev, q)
	require.Error(t, err)
	devApproval := approval
	devApproval.AttachmentID = dev.Environment.ID
	require.NoError(t, devApproval.Approve(ctx, r, dev, approved.Definition))
	apply(dev, q)
	q.Key = "move"
	q.Expected = 1
	q.Git.Manifest = "applications/finance/vending/application.yaml"
	q.Git.Commit = strings.Repeat("b", 40)
	_, err = svc.Compare(ctx, a, q)
	require.Error(t, err)
	move = true
	second := apply(a, q)
	require.NotEqual(t, winner.e.Revision, second.Revision)
	a.Operation = "rollbackApplication"
	back := auth.PublicationRequest{Key: "rollback", Expected: 2, Rollback: 1}
	prior := compare(a, back)
	exec("UPDATE queries SET data='{}' WHERE id=17")
	failed, err := svc.Apply(ctx, a, back, prior.Confirmation)
	require.NoError(t, err)
	require.Equal(t, "invalid", failed.Outcome)
	require.Error(t, svc.Current(ctx, a, 2, second.Revision))
	_, err = db.Exec(ctx, "UPDATE queries SET data=$1 WHERE id=17", saved)
	require.NoError(t, err)
	exec("UPDATE query_parameters SET data_type='integer' WHERE query_id=17")
	require.Error(t, svc.Current(ctx, a, 2, second.Revision))
	exec("UPDATE query_parameters SET data_type='text' WHERE query_id=17")
	exec("UPDATE data_sources SET read_only=false WHERE id=16")
	require.Error(t, svc.Current(ctx, a, 2, second.Revision))
	exec("UPDATE data_sources SET read_only=true WHERE id=16")
	require.NoError(t, svc.Current(ctx, a, 2, second.Revision))
	changedRole := approval
	changedRole.Select.Role = "another"
	svc.Resolve = func(ctx context.Context, tx postgres.DBTX, a auth.ApplicationAccess, d application.Dataset) (auth.ResolvedDataset, error) {
		binding, err := changedRole.Resolve(ctx, tx, a, d)
		binding.Meaning = auth.ReportingDefinition(d, approved.Definition, binding.QueryDigest)
		return binding, err
	}
	require.Error(t, svc.Current(ctx, a, 2, second.Revision))
	svc.Resolve = queriessvc.ResolveApplicationDataset
	back.Key = "retry"
	restored := apply(a, back)
	require.Equal(t, winner.e.Revision, restored.Revision)
	require.EqualValues(t, 3, restored.Generation)
	t.Run("reporting approval", func(t *testing.T) {
		exec(`INSERT INTO pipeline_specs (id,project_id,slug,spec_jsonb,source_path,source_ref,last_applied_commit,spec_hash)
 VALUES (28,21,'settlement','{}','daily.json','main','commit','spec-v2');
 INSERT INTO pipeline_versions(id,project_id,pipeline_slug,spec_hash) VALUES(29,21,'settlement','spec-v1'),(30,21,'settlement','spec-v2');
 INSERT INTO pipeline_deployments(project_id,project_environment_id,pipeline_slug,current_version_id,deployed_by_actor_type) VALUES(21,24,'settlement',29,'system');`)
		data, err := os.ReadFile("../../../pkg/application/testdata/settlement.yaml")
		require.NoError(t, err)
		original := b
		defer func() { b = original }()
		b = []byte(strings.Replace(strings.Replace(string(data), "slug: settlement", "slug: vending", 1), "revision: r1", "revision: r1, policy_ref: daily-v1", 1))
		doc, err := application.Open(application.Snapshot{q.Git.Manifest: {Data: b}}, q.Git.Manifest)
		require.NoError(t, err)
		require.Empty(t, doc.Diagnostics())
		d := doc.Definition.Datasets[0]
		configured := resultcapture.Policy{Set: "review", Days: 3, MaxRows: 20, MaxBytes: 2048, Outputs: map[string]resultcapture.Output{"lines": {Table: "lines", Key: "line", Grain: "event", Columns: []resultcapture.Column{{Name: "line", Type: "text", Unit: "id"}, {Name: "difference", Type: "bigint", Unit: "EUR cents", Nullable: true}}}}}
		raw, err := json.Marshal(configured)
		require.NoError(t, err)
		_, err = db.Exec(ctx, "INSERT INTO pipeline_result_policies(organization_id,project_id,project_environment_id,pipeline_slug,policy) VALUES(10,21,24,'settlement',$1)", raw)
		require.NoError(t, err)
		content := auth.CaptureContent("spec-v1", configured)
		producer := target("pipelines", "28", "settlement")
		producer.Target.ProjectSlug = "other"
		p := auth.ReportingPolicy{
			Name: "daily-v1", Producer: producer, Definition: auth.ReportingDefinition(d, doc.Definition, content),
			Sources:    []auth.ApplicationTarget{target("datasources", "16", "north")},
			Set:        application.ResultSet{Slug: "review", Revision: "r1", MaxRows: 20, MaxBytes: 2048, Outputs: []application.Output{{Slug: "lines", Grain: d.Grain, Fields: d.Fields, Keys: d.Keys}}},
			Projection: auth.ReportingProjection{RowField: "line", Allowed: []string{"example"}, Detail: []string{"difference"}},
		}
		output, err := r.Approve(ctx, other, p)
		require.NoError(t, err)
		capture := svc
		capture.Resolve = queriessvc.ResolveApplicationDataset
		request := auth.PublicationRequest{Key: "policy", Git: q.Git}
		run := func(access auth.ApplicationAccess, req auth.PublicationRequest) auth.PublicationReceipt {
			t.Helper()
			plan, err := capture.Compare(ctx, access, req)
			require.NoError(t, err)
			_, err = db.Exec(ctx, "INSERT INTO fixture_confirmations VALUES ($1,$2)", access.PrincipalID, plan.Confirmation)
			require.NoError(t, err)
			receipt, err := capture.Apply(ctx, access, req, plan.Confirmation)
			require.NoError(t, err)
			require.Equal(t, "applied", receipt.Outcome)
			return receipt
		}
		first := run(other, request)
		request.Key = "layout"
		request.Expected = 1
		request.Git.Commit = strings.Repeat("3", 40)
		run(other, request)
		rollbackAccess := other
		rollbackAccess.Operation = "rollbackApplication"
		restored := run(rollbackAccess, auth.PublicationRequest{Key: "restore", Expected: 2, Rollback: 1})
		require.Equal(t, first.Revision, restored.Revision)
		require.NoError(t, capture.Current(ctx, other, 3, restored.Revision))
		exec("UPDATE pipeline_deployments SET current_version_id=30 WHERE project_environment_id=24")
		require.Error(t, capture.Current(ctx, other, 3, restored.Revision))
		exec("UPDATE pipeline_deployments SET current_version_id=29 WHERE project_environment_id=24")
		request.Key = "withdraw"
		request.Expected = 3
		c, err := capture.Compare(ctx, other, request)
		require.NoError(t, err)
		before := b
		b = []byte(strings.ReplaceAll(string(b), "matched", "revised"))
		changedDoc, err := application.Open(application.Snapshot{q.Git.Manifest: {Data: b}}, q.Git.Manifest)
		require.NoError(t, err)
		require.Empty(t, changedDoc.Diagnostics())
		_, err = capture.Compare(ctx, other, request)
		require.Error(t, err)
		b = before
		// Withdrawal commits after selection but before the protected action returns.
		capture.Consume = func(context.Context, postgres.DBTX, auth.ApplicationAccess, string) error {
			return r.Withdraw(ctx, other, output)
		}
		e, err := capture.Apply(ctx, other, request, c.Confirmation)
		require.NoError(t, err)
		require.Equal(t, "invalid", e.Outcome)
		require.Error(t, capture.Current(ctx, other, 3, restored.Revision))
		_, err = capture.Compare(ctx, rollbackAccess, auth.PublicationRequest{Key: "after-withdrawal", Expected: 3, Rollback: 1})
		require.Error(t, err)
	})
	exec("UPDATE queries SET deleted_at=now() WHERE id=17")
	require.Error(t, svc.Current(ctx, a, 3, restored.Revision))
	t.Run("replacement hides removed binding", func(t *testing.T) {
		exec(`INSERT INTO queries(id,data_source_id,slug,name,data) SELECT 19,16,'replacement','Replacement',data FROM queries WHERE id=17;
 INSERT INTO query_parameters(query_id,slug,name,data_type,is_required) VALUES (19,'station','station','text',true);`)
		original := b
		defer func() { b = original }()
		b = []byte(strings.Replace(string(b), "daily-sales", "replacement", 1))
		replacement := approval
		replacement.Binding.Query = target("queries", "19", "replacement")
		query := *approval.Shape.Query
		query.OperationRef = "replacement"
		replacement.Shape.Query = &query
		change := svc
		change.Resolve = func(ctx context.Context, tx postgres.DBTX, a auth.ApplicationAccess, d application.Dataset) (auth.ResolvedDataset, error) {
			binding, err := replacement.Resolve(ctx, tx, a, d)
			binding.Meaning = auth.ReportingDefinition(d, approved.Definition, binding.QueryDigest)
			return binding, err
		}
		access := a
		access.Operation = "publishApplication"
		request := auth.PublicationRequest{Key: "replace", Expected: 3, Git: q.Git}
		request.Git.Commit = strings.Repeat("8", 40)
		candidate, err := change.Compare(ctx, access, request)
		require.NoError(t, err)
		require.Nil(t, candidate.Current)
		require.Equal(t, []auth.PublicationChange{{Area: "Current revision", Before: "Unavailable"}}, candidate.Changes)
		require.Equal(t, "replacement", candidate.Selected.Definition.Datasets[0].Query.OperationRef)
	})
	a.Operation = "unpublishApplication"
	apply(a, auth.PublicationRequest{Key: "remove", Expected: 3})
	a.Operation = "retireApplication"
	end := auth.PublicationRequest{Key: "retire", Expected: 4}
	_, err = svc.Compare(ctx, a, end)
	require.Error(t, err)
	dev.Operation = "unpublishApplication"
	apply(dev, auth.PublicationRequest{Key: "remove", Expected: 1})
	revoked := end
	revoked.Key = "revoked"
	authorized := compare(a, revoked)
	exec("DELETE FROM role_permissions WHERE role_id=41 AND permission_id IN (SELECT id FROM permissions WHERE resource='applications' AND action='retire')")
	_, err = svc.Apply(ctx, a, revoked, authorized.Confirmation)
	require.ErrorIs(t, err, auth.ErrApplicationUnavailable)
	exec("INSERT INTO role_permissions (role_id,permission_id) SELECT 41,id FROM permissions WHERE resource='applications' AND action='retire'")
	history, err := svc.History(ctx, a)
	require.NoError(t, err)
	require.Equal(t, "denied", history[0].Outcome)
	require.EqualValues(t, 4, history[0].Generation)
	// Exercise the repository count guard after both rows have been updated.
	scope := repository.PublicationScope{ReportingScope: repository.ReportingScope{Organization: 10, Project: 11, Attachment: 13}, Target: 14, Name: "vending"}
	err = txm.RunInTx(ctx, func(child context.Context, tx postgres.DBTX) error {
		if err := scope.Lock(child, tx); err != nil {
			return err
		}
		return scope.Retire(child, tx, 1)
	})
	require.Error(t, err)
	var remaining int
	require.NoError(t, db.QueryRow(ctx, "SELECT count(*) FROM application_targets WHERE project_id=11 AND retired_at IS NULL").Scan(&remaining))
	require.Equal(t, 2, remaining)
	final := compare(a, end)
	e, err := svc.Apply(ctx, a, end, final.Confirmation)
	require.NoError(t, err)
	require.Equal(t, "applied", e.Outcome)
	again, err := svc.Apply(ctx, a, end, final.Confirmation)
	require.NoError(t, err)
	require.Equal(t, e, again)
	h, err := svc.History(ctx, other)
	require.NoError(t, err)
	require.Len(t, h, 4)
	require.Equal(t, "invalid", h[0].Outcome)
	_, err = db.Exec(ctx, "UPDATE application_publications SET outcome='changed'")
	require.Error(t, err)
}

func seedPublication(exec func(string)) {
	exec(`
CREATE TABLE fixture_confirmations (actor text, digest text PRIMARY KEY);
INSERT INTO organizations (id,slug,name) VALUES (10,'first','First');
INSERT INTO projects (id,organization_id,slug,name) VALUES (11,10,'billing','Billing'),(21,10,'other','Other');
INSERT INTO environments (id,organization_id,slug,name) VALUES (12,10,'qa','QA'),(22,10,'dev','Dev');
INSERT INTO project_environments (id,organization_id,project_id,environment_id) VALUES (13,10,11,12),(23,10,11,22),(24,10,21,12);

INSERT INTO users (id,slug,email,role,verified_at) VALUES (40,'owner','owner@example.test','user',now());
INSERT INTO roles (id,organization_id,slug,name) VALUES (41,10,'publisher','Publisher');
INSERT INTO organization_members (id,organization_id,user_id,role_id) VALUES (43,10,40,41);
INSERT INTO permissions (resource,action) VALUES ('applications','create'),('applications','view'),('reporting_outputs','approve'),('reporting_outputs','withdraw'),('pipelines','read'),('queries','execute'),('applications','metadata'),('applications','publish'),('applications','retire'),('projects','read'),('environments','read'),('datasources','read'),('queries','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 41,id FROM permissions;
INSERT INTO credentials (id,organization_id,slug,kind,credential_type,status) VALUES (15,10,'key','static_secret','postgres','active');
INSERT INTO data_sources (id,organization_id,credential_id,slug,name,type,config,is_active) VALUES (16,10,15,'north','DB','postgres','{}',true),(18,10,15,'git','Git','git','{}',true);
UPDATE data_sources SET read_only=true WHERE id=16;
INSERT INTO queries (id,data_source_id,slug,name,data) VALUES (17,16,'daily-sales','Orders',
 jsonb_build_object('statement',jsonb_build_object('type','postgres','sql','SELECT "line", "product", "revenue", "station" FROM ONLY "reports"."sales" WHERE "station" = {{station}} ORDER BY "line"')::text));
INSERT INTO query_parameters (query_id,slug,name,data_type,is_required) VALUES (17,'station','station','text',true);
`)
}

func publicationActor(t *testing.T, db *pgxpool.Pool) (auth.ReportingAuthority, auth.ApplicationAccess) {
	txm := postgres.NewTransactionManager(db)
	policy, err := auth.New(nil, func(ctx context.Context, org, user, key slug.Slug, target model.AuthorizationTarget) (model.AuthorizationFacts, error) {
		return postgres.InRead(ctx, txm, func(ctx context.Context, tx postgres.DBTX) (model.AuthorizationFacts, error) {
			return repository.Resolve(ctx, tx, org, user, key, target)
		})
	})
	require.NoError(t, err)
	r := auth.ReportingAuthority{Transactions: txm, Permissions: policy}
	target := func(kind, id string, name slug.Slug) auth.ApplicationTarget {
		v := model.AuthorizationTarget{Kind: kind, Slug: name}
		switch kind {
		case "project_environments", "applications", "runs":
			v.EnvironmentSlug = "qa"
			v.ProjectSlug = "billing"
		case "pipelines":
			v.ProjectSlug = "billing"
		case "queries":
			v.DataSourceSlug = "north"
		}
		return auth.ApplicationTarget{ID: kind + ":" + id, Target: v}
	}
	a := auth.ApplicationAccess{
		Organization: "first", OrganizationID: "10", PrincipalID: "member:43", User: "owner", Source: auth.SourceSession,
		Project: target("projects", "11", "billing"), Environment: target("project_environments", "13", ""), EnvironmentID: "12",
	}
	a.Operation = "publishApplication"
	a.Repository = target("datasources", "18", "git")
	return r, a
}

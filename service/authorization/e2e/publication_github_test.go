package e2e

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	pg "github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/pkg/application"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	githubprovider "github.com/Braidplane/braidplane-core/pkg/gitprovider/github"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/postgres"
	auth "github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

type publicationRestart struct {
	Database, Provider, Confirmation string
	Request                          auth.PublicationRequest
}

func publicationService(t *testing.T, db *pgxpool.Pool, url string) (auth.PublicationAuthority, auth.ApplicationAccess) {
	t.Helper()
	authority, a := publicationActor(t, db)
	client, err := githubprovider.New(transportsecurity.WithPlaintext(t.Context()), gitprovider.Config{BaseURL: url, AllowPrivateHosts: true, AllowPlaintext: true}, gitprovider.Credentials{Token: "fixture"}, gitprovider.RepositoryRef{Provider: repostore.ProviderGitHub, Owner: "example", Name: "reports"})
	require.NoError(t, err)
	svc := auth.PublicationAuthority{
		ReportingAuthority: authority, Resolve: queriessvc.ResolveApplicationDataset,
		Consume: func(ctx context.Context, tx postgres.DBTX, a auth.ApplicationAccess, digest string) error {
			tag, err := tx.Exec(ctx, "DELETE FROM fixture_confirmations WHERE actor=$1 AND digest=$2", a.PrincipalID, digest)
			if err != nil || tag.RowsAffected() != 1 {
				return auth.ErrApplicationUnavailable
			}
			return nil
		},
	}
	return svc.WithGitHub(client), a
}

// Only the first process sees the successful Apply response. The parent
// recovers the operation using its original request and confirmation.
func publishInChild(t *testing.T) {
	t.Helper()
	var input publicationRestart
	require.NoError(t, json.NewDecoder(os.Stdin).Decode(&input))
	ctx := t.Context()
	db, err := pgxpool.New(ctx, input.Database)
	require.NoError(t, err)
	defer db.Close()
	svc, a := publicationService(t, db, input.Provider)
	a.Application, err = svc.ResolveTarget(ctx, a, "vending")
	require.NoError(t, err)
	receipt, err := svc.Apply(ctx, a, input.Request, input.Confirmation)
	require.NoError(t, err)
	require.Equal(t, "applied", receipt.Outcome)
}

func TestGitHubPublication(t *testing.T) {
	if testing.Short() && os.Getenv("CORE_PUBLICATION_CHILD") == "yes" {
		publishInChild(t)
		return
	}
	if testing.Short() {
		t.Skip("isolated PostgreSQL and Git")
	}
	ctx := t.Context()
	db := e2edb.OpenIsolatedPostgresPool(t, "reviewed publication")
	execute := func(sql string) { t.Helper(); _, err := db.Exec(ctx, sql); require.NoError(t, err) }
	seedPublication(execute)
	execute(`UPDATE data_sources SET type='github',config='{"repository":{"id":42}}' WHERE id=18;
 UPDATE projects SET pipeline_backend_data_source_id=18,pipeline_backend_repo='github.com/example/reports',pipeline_backend_tracked_branch='main',pipeline_backend_pipeline_dir='pipelines' WHERE id=11;`)
	raw, err := os.ReadFile("../../../pkg/application/testdata/vending.yaml")
	require.NoError(t, err)
	raw = []byte(strings.Replace(string(raw), "metrics:", "      - {slug: station, type: string, nullable: false}\nmetrics:", 1))
	dir := t.TempDir()
	git := func(args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(ctx, "git", args...)
		cmd.Dir = dir
		cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + dir, "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull}
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, string(out))
		return strings.TrimSpace(string(out))
	}
	git("init", "-b", "main")
	git("config", "user.email", "fixture@example.test")
	git("config", "user.name", "Synthetic reviewer")
	oldPath, newPath := "applications/vending/application.yaml", "applications/sales/application.yaml"
	require.NoError(t, os.MkdirAll(filepath.Dir(filepath.Join(dir, oldPath)), 0o700))
	root, err := os.OpenRoot(dir)
	require.NoError(t, err)
	require.NoError(t, root.WriteFile(oldPath, raw, 0o600))
	require.NoError(t, root.Close())
	git("add", oldPath)
	git("commit", "-m", "original")
	first := git("rev-parse", "HEAD")
	oldTree, blob := git("rev-parse", "HEAD^{tree}"), git("rev-parse", "HEAD:"+oldPath)
	git("mv", "applications/vending", "applications/sales")
	git("commit", "-m", "move")
	next, tree := git("rev-parse", "HEAD"), git("rev-parse", "HEAD^{tree}")
	require.Equal(t, first, git("merge-base", first, next))
	require.Contains(t, git("diff", "--name-status", "-M", first, next), "R100")
	var denyReview, denyWrite, denyMove, veto, unprotected, diverged atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		path := strings.TrimPrefix(r.URL.Path, "/repos/example/reports")
		if r.Method != "GET" || path == r.URL.Path {
			http.NotFound(w, r)
			return
		}
		sha, treeID, manifest, num := first, oldTree, oldPath, 1
		if strings.Contains(path, next) || strings.Contains(path, tree) || path == "/pulls/2/reviews" {
			sha, treeID, manifest, num = next, tree, newPath, 2
		}
		switch path {
		case "":
			_, _ = fmt.Fprint(w, `{"id":42,"full_name":"example/reports"}`)
		case "/branches/main":
			_, _ = fmt.Fprintf(w, `{"name":"main","protected":%t,"commit":{"sha":%q}}`, !unprotected.Load(), next)
		case "/compare/" + first + "..." + next:
			if diverged.Load() {
				_, _ = fmt.Fprint(w, `{"status":"diverged"}`)
				return
			}
			status := "renamed"
			if denyMove.Load() {
				status = "added"
			}
			_, _ = fmt.Fprintf(w, `{"status":"ahead","merge_base_commit":{"sha":%q},"files":[{"status":%q,"previous_filename":%q,"filename":%q}]}`, first, status, oldPath, newPath)
		case "/git/commits/" + sha:
			_, _ = fmt.Fprintf(w, `{"sha":%q,"tree":{"sha":%q}}`, sha, treeID)
		case "/commits/" + sha + "/pulls":
			_, _ = fmt.Fprintf(w, `[{"number":%d,"user":{"id":1},"merged_at":"2026-01-02T00:00:00Z","head":{"sha":%q},"base":{"repo":{"id":42},"ref":"main"}}]`, num, sha)
		case "/pulls/1/reviews", "/pulls/2/reviews":
			if denyReview.Load() {
				_, _ = fmt.Fprint(w, "[]")
				return
			}
			_, _ = fmt.Fprintf(w, `[{"user":{"id":3,"login":"critic"},"state":"CHANGES_REQUESTED","submitted_at":"2026-01-01T00:00:00Z"},{"user":{"id":2,"login":"reviewer"},"state":"APPROVED","commit_id":%q,"submitted_at":"2026-01-01T00:00:00Z"}]`, sha)
		case "/collaborators/critic/permission":
			level := "read"
			if veto.Load() {
				level = "write"
			}
			_, _ = fmt.Fprintf(w, `{"permission":%q,"user":{"id":3}}`, level)
		case "/collaborators/reviewer/permission":
			level := "write"
			if denyWrite.Load() {
				level = "read"
			}
			_, _ = fmt.Fprintf(w, `{"permission":%q,"user":{"id":2}}`, level)
		case "/git/trees/" + treeID:
			_, _ = fmt.Fprintf(w, `{"sha":%q,"truncated":false,"tree":[{"path":%q,"type":"blob","mode":"100644","sha":%q,"size":%d}]}`, treeID, manifest, blob, len(raw))
		case "/git/blobs/" + blob:
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write(raw)
		default:
			t.Errorf("unexpected provider path %s", path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	svc, a := publicationService(t, db, server.URL)
	a.Operation = "createApplication"
	q := auth.PublicationRequest{Key: "original", Git: auth.GitSelection{Repository: a.Repository.ID, Branch: "main", Commit: first, Manifest: oldPath}}
	for _, flag := range []*atomic.Bool{&unprotected, &diverged, &denyReview, &denyWrite, &veto} {
		flag.Store(true)
		_, err = svc.Register(ctx, a, "vending", q.Git)
		require.Error(t, err)
		flag.Store(false)
	}
	a.Application, err = svc.Register(ctx, a, "vending", q.Git)
	require.NoError(t, err)
	_, err = svc.Register(ctx, a, "vending", q.Git)
	require.Error(t, err)
	a.Operation = "publishApplication"
	_, err = svc.Compare(ctx, a, q)
	require.Error(t, err)
	doc, err := application.Open(application.Snapshot{oldPath: {Data: raw}}, oldPath)
	require.NoError(t, err)
	var data []byte
	require.NoError(t, db.QueryRow(ctx, "SELECT data FROM queries WHERE id=17").Scan(&data))
	approval := queriessvc.ApplicationQueryApproval{
		OrganizationID: a.OrganizationID, ProjectID: a.Project.ID, AttachmentID: a.Environment.ID,
		Binding: auth.ApplicationBinding{Source: auth.ApplicationTarget{ID: "datasources:16", Target: model.AuthorizationTarget{Kind: "datasources", Slug: "north"}}, Query: auth.ApplicationTarget{ID: "queries:17", Target: model.AuthorizationTarget{Kind: "queries", Slug: "daily-sales", DataSourceSlug: "north"}}},
		Shape:   doc.Definition.Datasets[0], Select: pg.ReportingSelect{Role: "reports", Schema: "reports", Table: "sales", Columns: []string{"line", "product", "revenue", "station"}, Filters: []string{"station"}, Key: "line"},
		QueryDigest: queriessvc.ApplicationQueryDigest(data, []*queriessvc.QueryParameter{{Slug: "station", Name: "station", DataType: queriessvc.ParameterDataTypeText, IsRequired: true}}), ConfigDigest: fmt.Sprintf("%x", sha256.Sum256([]byte("{}"))),
	}
	require.NoError(t, approval.Approve(ctx, svc.ReportingAuthority, a, doc.Definition))
	confirm := func(req auth.PublicationRequest) string {
		t.Helper()
		plan, err := svc.Compare(ctx, a, req)
		require.NoError(t, err)
		_, err = db.Exec(ctx, "INSERT INTO fixture_confirmations VALUES($1,$2)", a.PrincipalID, plan.Confirmation)
		require.NoError(t, err)
		return plan.Confirmation
	}
	digest := confirm(q)
	input, err := json.Marshal(publicationRestart{Database: db.Config().ConnString(), Provider: server.URL, Request: q, Confirmation: digest})
	require.NoError(t, err)
	binary, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.CommandContext(ctx, binary, "-test.short", "-test.run=^"+t.Name()+"$")
	cmd.Env = append(os.Environ(), "CORE_PUBLICATION_CHILD=yes")
	cmd.Stdin = bytes.NewReader(input)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, string(out))
	original := a.Application
	svc, a = publicationService(t, db, server.URL)
	a.Application, err = svc.ResolveTarget(ctx, a, "vending")
	require.NoError(t, err)
	require.Equal(t, original, a.Application)
	receipt, err := svc.Apply(ctx, a, q, digest)
	require.NoError(t, err)
	require.EqualValues(t, 1, receipt.Generation)
	require.NoError(t, svc.Current(ctx, a, 1, receipt.Revision))
	execute(`INSERT INTO users (id,slug,email,role,verified_at) VALUES (50,'viewer','viewer@example.test','user',now());
INSERT INTO roles (id,organization_id,slug,name) VALUES (51,10,'empty','Empty'),(42,10,'reader','Reader');
INSERT INTO organization_members (id,organization_id,user_id,role_id) VALUES (53,10,50,51);
INSERT INTO role_permissions (role_id,permission_id) SELECT 42,id FROM permissions WHERE resource='applications' AND action='view';`)
	viewer := a
	viewer.User, viewer.PrincipalID, viewer.Operation = "viewer", "member:53", "openApplication"
	_, err = svc.ResolveTarget(ctx, viewer, "vending")
	require.Error(t, err)
	execute(`INSERT INTO authorization_scoped_grants(organization_id,member_id,role_id,scope,target_kind,target_id) SELECT 10,53,42,'resource','applications',id FROM application_targets WHERE project_environment_id=13 AND slug='vending'`)
	checkViewer := func(path string) {
		t.Helper()
		target, err := svc.ResolveTarget(ctx, viewer, "vending")
		require.NoError(t, err)
		require.Equal(t, original, target)
		viewer.Application = target
		_, active, err := svc.Active(ctx, viewer)
		require.NoError(t, err)
		require.Equal(t, path, active.Manifest)
	}
	checkViewer(oldPath)
	move := auth.PublicationRequest{Key: "move", Expected: 1, Git: auth.GitSelection{Repository: a.Repository.ID, Branch: "main", Commit: next, Manifest: newPath}}
	denyMove.Store(true)
	_, err = svc.Compare(ctx, a, move)
	require.Error(t, err)
	denyMove.Store(false)
	moved, err := svc.Apply(ctx, a, move, confirm(move))
	require.NoError(t, err)
	require.EqualValues(t, 2, moved.Generation)
	checkViewer(newPath)
	same, err := svc.ResolveTarget(ctx, a, "vending")
	require.NoError(t, err)
	require.Equal(t, original, same)
	a.Operation = "rollbackApplication"
	back := auth.PublicationRequest{Key: "rollback", Expected: 2, Rollback: 1}
	restored, err := svc.Apply(ctx, a, back, confirm(back))
	require.NoError(t, err)
	require.Equal(t, receipt.Revision, restored.Revision)
	server.Close()
	checkViewer(oldPath)
	history, err := svc.History(ctx, a)
	require.NoError(t, err)
	require.Len(t, history, 3)
	require.NoError(t, queriessvc.WithdrawApplicationQuery(ctx, svc.ReportingAuthority, a, "sales", "r1"))
	require.Error(t, svc.Current(ctx, a, 3, restored.Revision))
}

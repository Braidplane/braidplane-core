package e2e

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	use "github.com/Braidplane/braidplane-core/service/workflowusesvc"
)

type fixture struct {
	now                  time.Time
	scope                use.Scope
	actor                use.Principal
	disconnected, denied bool
}

func (f *fixture) Now() time.Time { return f.now }
func (f *fixture) Withdrawer(context.Context, slug.Slug, use.Principal) (use.Principal, error) {
	return f.actor, nil
}

func (f *fixture) Authorizer(context.Context, use.Scope) (use.Principal, error) {
	return f.actor, nil
}

func (f *fixture) Resolve(_ context.Context, org, workflow slug.Slug) (use.Scope, error) {
	if f.disconnected {
		return use.Scope{}, xerror.Forbidden(xerror.Pipeline)
	}
	s := f.scope
	s.Organization = org
	s.Workflow = workflow
	return s, nil
}

func (f *fixture) CheckUse(_ context.Context, _ use.Scope, actor use.Principal, _ use.Grant) error {
	if f.denied || actor != f.actor {
		return xerror.Forbidden(xerror.Pipeline)
	}
	return nil
}

func TestWorkflowUse(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL")
	}
	pool := e2edb.OpenIsolatedPostgresPool(t, "workflow use")
	ctx := t.Context()
	_, err := pool.Exec(ctx, "INSERT INTO organizations(name,slug) VALUES ('One','one'),('Two','two')")
	require.NoError(t, err)
	member := use.Principal{Kind: "member", Name: "reader", Incarnation: [32]byte{1}}
	machine := use.Principal{Kind: "api-key", Name: "reporter", Incarnation: [32]byte{2}}
	read := use.Grant{Recipient: member, Action: use.Read}
	delivery := use.Grant{Recipient: machine, Action: use.Deliver, Destination: use.Destination{Target: "team", Operator: "vendor", Binding: [32]byte{7}}}
	replay := use.Grant{Recipient: member, Action: use.Replay}
	f := &fixture{actor: member, now: time.Now().UTC().Truncate(time.Microsecond), scope: use.Scope{
		Definition: [32]byte{3}, Purpose: "report", ScheduleUTC: "0 6 * * *",
		Sources: []use.Source{
			{Provider: model.DataSourceTypeGoogleWorkspace, Connection: "sheets", Resource: "sheet", SharedDrive: "drive", Binding: [32]byte{4}},
			{Provider: model.DataSourceTypeBigQuery, Connection: "warehouse", Resource: "table", Binding: [32]byte{5}},
		}, Grants: []use.Grant{read, delivery, replay},
	}}
	svc, err := use.New(postgres.NewTransactionManager(pool), f, f)
	require.NoError(t, err)
	review := func() use.Review { r, e := svc.Review(ctx, "one", "weekly"); require.NoError(t, e); return r }
	r := review()
	require.Equal(t, model.DefaultOrganizationRetentionPolicy(), r.Scope.Retention)
	expires := f.now.Add(48 * time.Hour)
	rev, err := svc.Decide(ctx, r, use.Approve, expires)
	require.NoError(t, err)
	_, err = svc.Decide(ctx, r, use.Approve, expires)
	require.Error(t, err)
	saved := use.Copy{Revision: rev, Kind: "query", Created: f.now}
	queued := use.Copy{Revision: rev, Kind: "run", Created: f.now}
	checkpoint := use.Copy{Revision: rev, Kind: "checkpoint", Created: f.now}
	check := func(org slug.Slug, g use.Grant, c use.Copy, want bool) {
		t.Helper()
		called := false
		err := svc.Use(ctx, org, "weekly", g, c, func(context.Context) error { called = true; return nil })
		require.Equal(t, want, called, "%v", err)
		if want {
			require.NoError(t, err)
		} else {
			require.ErrorIs(t, err, xerror.Forbidden(xerror.Pipeline))
		}
	}
	check("one", read, saved, true)
	var encoded []byte
	require.NoError(t, svc.Enqueue(ctx, use.Delivery{Organization: "one", Workflow: "weekly", Origin: queued, Grant: delivery}, func(_ context.Context, job use.Delivery) error {
		var err error
		encoded, err = json.Marshal(job)
		return err
	}))
	var pending use.Delivery
	require.NoError(t, json.Unmarshal(encoded, &pending))
	sends := 0
	send := func(_ context.Context, target use.Grant) error {
		require.Equal(t, delivery, target)
		sends++
		return nil
	}
	require.NoError(t, svc.Dispatch(ctx, pending, delivery, send))
	check("one", replay, checkpoint, true)
	check("two", read, saved, false)
	check("one", read, use.Copy{}, false)
	newcomer := read
	newcomer.Recipient.Incarnation[0]++
	check("one", newcomer, saved, false)
	changed := delivery
	changed.Destination.Binding[0]++
	require.Error(t, svc.Dispatch(ctx, pending, changed, send))
	check("one", changed, queued, false)
	f.denied = true
	require.Error(t, svc.Dispatch(ctx, pending, delivery, send))
	check("one", read, saved, false)
	check("one", delivery, queued, false)
	f.denied = false
	f.scope.Grants = []use.Grant{read}
	check("one", delivery, queued, false)
	f.scope.Grants = []use.Grant{read, delivery, replay}
	f.now = f.now.Add(24 * time.Hour)
	check("one", read, saved, false)
	check("one", replay, checkpoint, true)
	f.now = expires
	check("one", delivery, queued, false)
	next, err := svc.Decide(ctx, review(), use.Approve, expires.Add(time.Hour))
	require.NoError(t, err)
	check("one", delivery, queued, false)
	queued.Revision, queued.Created = next, f.now
	check("one", delivery, queued, true)
	latest := review()
	f.disconnected = true
	check("one", delivery, queued, false)
	_, err = svc.WithdrawApproval(ctx, "one", "weekly", latest.Revision)
	require.NoError(t, err)
	f.disconnected = false
	require.Error(t, svc.Dispatch(ctx, pending, delivery, send))
	require.Equal(t, 1, sends)
	check("one", delivery, queued, false)
}

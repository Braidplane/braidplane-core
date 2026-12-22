package authorization

import (
	"context"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/testutil"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/stretchr/testify/require"
)

func appTarget(kind string, name slug.Slug) ApplicationTarget {
	t := model.AuthorizationTarget{Kind: kind, Slug: name}
	switch kind {
	case "applications", "runs", "pipeline_triggers", "project_environments":
		t.ProjectSlug = "sales"
		t.EnvironmentSlug = "test"
	case "pipelines":
		t.ProjectSlug = "sales"
	case "queries":
		t.DataSourceSlug = "ledger"
	}
	return ApplicationTarget{Target: t, ID: kind + ":" + name.String()}
}

func appPlan() ApplicationAccess {
	return ApplicationAccess{
		Organization: "tenant", EnvironmentID: "test", OrganizationID: "1", PrincipalID: "member:1", User: "reader", Source: SourceSession,
		Project: appTarget("projects", "sales"), Environment: appTarget("project_environments", "test"),
		Application: appTarget("applications", "daily"), Repository: appTarget("datasources", "git"),
		Live: []ApplicationBinding{{Source: appTarget("datasources", "ledger"), Query: appTarget("queries", "total")}},
	}
}

func appPolicy(t *testing.T, grants map[string][]string) Service {
	t.Helper()
	svc, err := New(nil, func(_ context.Context, org, user, _ slug.Slug, target model.AuthorizationTarget) (model.AuthorizationFacts, error) {
		key := target.Kind + ":" + target.Slug.String()
		facts := model.AuthorizationFacts{
			Valid: org == "tenant" && user == "reader", OrganizationID: "1", PrincipalID: "member:1", TargetID: key,
			ProjectID: "sales", EnvironmentID: "test", Bindings: []model.AuthorizationBinding{
				{Scope: "organization", ScopeID: "1", Permissions: grants["primary"]},
				{Scope: "resource", ScopeID: key, Permissions: grants[key]},
				{Scope: "project", ScopeID: "sales", Permissions: grants["project"]},
				{Scope: "environment", ScopeID: "test", Permissions: grants["environment"]},
			},
		}
		if target.Kind == "runs" || target.Kind == "pipeline_triggers" && target.Slug == "scheduled" {
			facts.AncestorIDs = []string{"pipelines:load"}
			facts.Bindings = append(facts.Bindings, model.AuthorizationBinding{Scope: "resource", ScopeID: "pipelines:load", Permissions: grants["pipelines:load"]})
		}
		return facts, nil
	})
	require.NoError(t, err)
	return svc
}

func TestApplicationScopedAccess(t *testing.T) {
	a := appPlan()
	grants := map[string][]string{"applications:daily": {"applications:view", "applications:use"}}
	policy := appPolicy(t, grants)
	check := func(id string, allow bool) {
		t.Helper()
		a.Operation = id
		err := a.Check(t.Context(), policy)
		if allow {
			require.NoError(t, err, id)
		} else {
			require.ErrorIs(t, err, ErrApplicationUnavailable, id)
		}
	}
	check("openApplication", true)
	native := Input{OrgSlug: &a.Organization, UserSlug: a.User, Source: a.Source, Operation: "executeQuery", Resource: model.ResourceQueries, Action: model.Execute, Target: a.Live[0].Query.Target}
	allowed, err := policy.Can(t.Context(), native)
	require.NoError(t, err)
	require.False(t, allowed)
	check("readApplicationDetail", false)
	check("editApplication", false)
	grants["queries:total"] = []string{"queries:execute"}
	check("readApplicationDetail", false)
	grants["datasources:ledger"] = []string{"datasources:read"}
	check("readApplicationDetail", true)
	check("exportApplication", false)
	grants["project"] = []string{"applications:export"}
	grants["environment"] = []string{"applications:export"}
	check("exportApplication", true)
	delete(grants, "project")
	check("exportApplication", true)
	delete(grants, "environment")
	check("exportApplication", false)
	check("readApplicationDetail", true)
	grants["applications:daily"] = []string{"applications:*"}
	check("exportApplication", true)
	delete(grants, "queries:total")
	check("readApplicationDetail", false)
	grants["primary"] = []string{"*:*"}
	check("readApplicationDetail", true)
	a.Source = SourceAPIKey
	check("openApplication", false)
	a.Source = SourcePAT
	a.Application.ID = "applications:old"
	check("openApplication", false)
	a = appPlan()
	a.OrganizationID = "2"
	check("openApplication", false)
	a = appPlan()
	a.Project.Target.Slug = "other"
	check("openApplication", false)
	a = appPlan()
	a.Environment.Target.EnvironmentSlug = "prod"
	check("openApplication", false)
	a = appPlan()
	a.PrincipalID = "member:2"
	check("openApplication", false)
}

func TestApplicationHistoricalComparison(t *testing.T) {
	a := appPlan()
	side := func(name slug.Slug) ApplicationAttempt {
		return ApplicationAttempt{
			Mode: "ordinary", Producer: appTarget("pipelines", "load"), Run: appTarget("runs", name),
			Bindings: []ApplicationBinding{a.Live[0]}, Sources: []ApplicationTarget{appTarget("datasources", name)}, Triggers: []ApplicationTarget{appTarget("pipeline_triggers", "scheduled")},
		}
	}
	a.Attempts = []ApplicationAttempt{side("from"), side("to")}
	a.Live = nil
	grants := map[string][]string{"primary": {"applications:*", "pipelines:read", "queries:execute", "datasources:read"}}
	svc := appPolicy(t, grants)
	for _, op := range []string{"listApplicationAttempts", "readApplicationDetail", "exportApplication"} {
		a.Operation = op
		require.NoError(t, a.Check(t.Context(), svc))
	}
	grants["pipelines:load"] = []string{"pipeline_triggers:read"}
	a.Operation = "inspectApplicationEvidence"
	require.Error(t, a.Check(t.Context(), svc))
	grants["pipeline_triggers:scheduled"] = []string{"pipeline_triggers:read"}
	require.NoError(t, a.Check(t.Context(), svc))
	a.Operation = "inspectApplicationDefinition"
	require.Error(t, a.Check(t.Context(), svc))
	grants["primary"] = []string{"applications:*", "pipelines:read", "queries:execute", "projects:read", "queries:read"}
	for _, source := range []string{"ledger", "from", "to", "git"} {
		grants["datasources:"+source] = []string{"datasources:read"}
	}
	require.NoError(t, a.Check(t.Context(), svc))
	delete(grants, "datasources:from")
	a.Operation = "listApplicationAttempts"
	require.Equal(t, []ApplicationTarget{a.Attempts[1].Run}, a.VisibleAttempts(t.Context(), testutil.FakeTransactionManager{}, svc))
	for _, op := range []string{"inspectApplicationDefinition", "listApplicationAttempts", "readApplicationDetail", "inspectApplicationEvidence", "exportApplication"} {
		a.Operation = op
		require.ErrorIs(t, a.Check(t.Context(), svc), ErrApplicationUnavailable)
	}
	a.Attempts = a.Attempts[1:]
	require.NoError(t, a.Check(t.Context(), svc))
	a.Attempts[0].Bindings[0].Query = ApplicationTarget{}
	require.Error(t, a.Check(t.Context(), svc))
	a.Attempts[0].Bindings = nil
	require.NoError(t, a.Check(t.Context(), svc))
	a.Attempts[0].Mode = "approved"
	require.Error(t, a.Check(t.Context(), svc))
}

func TestApplicationAuthorAndDelegatedConsent(t *testing.T) {
	a := appPlan()
	grants := map[string][]string{"primary": {"applications:update", "applications:metadata", "projects:read", "datasources:read", "queries:read"}}
	policy := appPolicy(t, grants)
	a.Operation = "inspectApplicationBindings"
	require.NoError(t, a.Check(t.Context(), policy))
	for _, op := range []string{"previewApplication", "publishApplication", "proposeApplication", "readApplicationSummary"} {
		a.Operation = op
		require.Error(t, a.Check(t.Context(), policy))
	}
	a.Source = SourceDelegatedUser
	grants["primary"] = []string{"*:*"}
	delegated := func(id string) context.Context {
		ctx := WithDelegatedPrincipal(t.Context(), DelegatedPrincipal{Organization: a.Organization, User: a.User, PrincipalID: a.PrincipalID}, []string{DelegationScopeKey(a.Source, id)}, func(context.Context, postgres.DBTX) error { return nil })
		return WithDelegatedCredential(ctx, 9, "issuer", "client", "credential")
	}
	for id := range applicationRules {
		a.Operation = id
		ctx := delegated(id)
		a.CredentialRevision, _ = QueuedCredentialRevision(ctx)
		require.Empty(t, DelegationScopeKey(SourceDelegatedMachine, id))
		if id != "inspectApplicationEvidence" && id != "listApplicationAttempts" {
			require.NoError(t, a.Check(ctx, policy), id)
		}
		require.Error(t, a.Check(delegated("unmapped"), policy))
		require.Error(t, a.Check(WithDelegatedCredential(ctx, 10, "issuer", "other", "different"), policy))
	}
	a.Operation = "readApplicationDetail"
	require.Error(t, a.Check(delegated("readApplicationSummary"), policy))
	a.Operation = "proposeApplication"
	ctx := delegated(a.Operation)
	require.NoError(t, a.Check(ctx, policy))
	grants["primary"] = nil
	require.Error(t, a.Check(ctx, policy))
}

func TestApplicationPendingReviewAndQueue(t *testing.T) {
	a := appPlan()
	a.Operation = "proposeApplication"
	a.Source = SourceDelegatedUser
	grants := map[string][]string{"primary": {"*:*"}}
	policy := appPolicy(t, grants)
	ctx := WithDelegatedPrincipal(t.Context(), DelegatedPrincipal{Organization: a.Organization, User: a.User, PrincipalID: a.PrincipalID}, []string{DelegationScopeKey(a.Source, a.Operation)}, func(context.Context, postgres.DBTX) error { return nil })
	ctx = WithDelegatedCredential(ctx, 9, "issuer", "client", "credential")
	a.CredentialRevision, _ = QueuedCredentialRevision(ctx)
	session := a
	session.Source = SourceSession
	review := ApplicationReview{Access: a, Digest: "draft", Expires: time.Now().Add(time.Minute)}
	confirm := func(digest string) error {
		return review.Confirm(ctx, t.Context(), testutil.FakeTransactionManager{}, policy, session, digest)
	}
	require.NoError(t, confirm("draft"))
	require.Error(t, confirm("different"))
	inputs, err := a.proposalInputs()
	require.NoError(t, err)
	require.Len(t, inputs, 8)
	require.Equal(t, model.ActionPropose, inputs[2].Action)
	require.Error(t, a.RunProposalStep(ctx, testutil.FakeTransactionManager{}, 0, "draft", func(context.Context) error { t.Fatal("unbound job ran"); return nil }))
	grants["primary"] = nil
	require.Error(t, confirm("draft"))
	grants["primary"] = []string{"*:*"}
	review.Expires = time.Now().Add(-time.Second)
	require.Error(t, confirm("draft"))
}

func TestApplicationScopesStayOutOfConsent(t *testing.T) {
	full, read := DelegationScopeKeys(SourceDelegatedUser), ReadOnlyUserDelegationScopeKeys()
	for id := range applicationRules {
		op := operationRules[id]
		require.Empty(t, op.route, id)
		key := DelegationScopeKey(SourceDelegatedUser, id)
		require.NotEmpty(t, key, id)
		require.NotContains(t, full, key)
		require.NotContains(t, read, key)
		op.route = "POST /organizations/:slug/example"
		require.NotEqual(t, key, delegationScopeKey(SourceDelegatedUser, id, op))
	}
}

func TestResultManagementRequiresEveryUpdate(t *testing.T) {
	m := ResultManager{Access: appPlan(), Pipeline: appTarget("pipelines", "load")}
	grants := []string{"projects:update", "environments:update", "pipelines:update"}
	policy := func(v []string) Service { return appPolicy(t, map[string][]string{"primary": v}) }
	require.NoError(t, m.Check(t.Context(), policy(grants)))
	for i := range grants {
		partial := append([]string{}, grants[:i]...)
		require.Error(t, m.Check(t.Context(), policy(append(partial, grants[i+1:]...))))
	}
	m.Access.Environment.Target.ProjectSlug = "other"
	require.Error(t, m.Check(t.Context(), policy(grants)))
}

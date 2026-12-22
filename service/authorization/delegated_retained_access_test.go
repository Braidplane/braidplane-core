package authorization

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestDelegatedScheduleHistoryScope(t *testing.T) {
	const op = "listPipelineScheduleFires"
	ctx := grantContext(t, op)
	input := grantSourceInput()
	input.Operation = op
	input.Target = model.AuthorizationTarget{Kind: "pipeline_triggers", Slug: "daily"}
	facts := model.AuthorizationFacts{Valid: true, OrganizationID: "1", PrincipalID: "member:1", TargetID: "pipeline_triggers:2", AncestorIDs: []string{"pipelines:3"}}
	for _, tc := range []struct {
		id      string
		allowed bool
	}{{"pipelines:3", false}, {"pipeline_triggers:2", true}} {
		facts.Bindings = []model.AuthorizationBinding{{Scope: "resource", ScopeID: tc.id, Permissions: []string{"pipeline_triggers:read"}}}
		allowed, err := sourceCanUsePermission(ctx, input, "pipeline_triggers:read", facts)
		require.NoError(t, err)
		require.Equal(t, tc.allowed, allowed)
	}
	svc, err := New(nil, func(context.Context, slug.Slug, slug.Slug, slug.Slug, model.AuthorizationTarget) (model.AuthorizationFacts, error) {
		t.Fatal("resolved facts outside discovery scope")
		return model.AuthorizationFacts{}, nil
	})
	require.NoError(t, err)
	for _, in := range []Input{input, {Source: "unknown"}} {
		permissions, err := svc.EffectivePermissions(ctx, in)
		require.NoError(t, err)
		require.Empty(t, permissions)
	}
}

func TestDelegatedRetainedReadRecheck(t *testing.T) {
	input := grantSourceInput()
	input.Action = model.Read
	ctx := WithOperationReadCapture(grantContext(t, input.Operation), input.Operation)
	require.Empty(t, CapturedOperationReads(ctx, "executePipeline"))
	_, ok := DelegatedGrantID(ctx, "other")
	require.False(t, ok)
	svc := appPolicy(t, map[string][]string{"datasources:repo": {"datasources:read"}})
	for range 2 {
		require.NoError(t, RequireDelegatedOperation(ctx, "tenant", svc, input))
	}
	reads := CapturedOperationReads(ctx, input.Operation)
	require.Len(t, reads, 1)
	require.Equal(t, "datasources:repo", reads[0].ExpectedTargetID)
	require.ErrorIs(t, reads[0].Recheck(ctx, "other", svc, input.Operation), ErrDelegatedAuthorizationChanged)
	require.ErrorIs(t, reads[0].Recheck(ctx, "tenant", nil, input.Operation), errPipelineInputForbidden)
	require.ErrorIs(t, reads[0].Recheck(ctx, "tenant", appPolicy(t, nil), input.Operation), ErrDelegatedAuthorizationChanged)
	reads[0].ExpectedTargetID = ""
	require.ErrorIs(t, reads[0].Recheck(ctx, "tenant", svc, input.Operation), ErrDelegatedAuthorizationChanged)
	require.NoError(t, CapturedOperationReads(ctx, input.Operation)[0].Recheck(ctx, "tenant", svc, input.Operation))
}

func TestDelegatedInputBoundaries(t *testing.T) {
	input := grantSourceInput()
	ctx := grantContext(t, input.Operation)
	allowed, err := CanRecordPipelineImpact(ctx, "tenant", "sales", "report")
	require.ErrorIs(t, err, errPipelineInputForbidden)
	require.False(t, allowed)
	allowed, err = CanExpandDeploymentReference(ctx, "tenant", "sales", "report", "ref")
	require.ErrorIs(t, err, errPipelineInputForbidden)
	require.False(t, allowed)
	session := WithSessionPipelineInputAuthorization(t.Context(), nil, input.Operation, "reader")
	require.ErrorIs(t, CheckPipelineInputRead(session, "tenant", input), errPipelineInputForbidden)
	failed := xerror.Wrapf("policy unavailable")
	svc, err := New(nil, func(context.Context, slug.Slug, slug.Slug, slug.Slug, model.AuthorizationTarget) (model.AuthorizationFacts, error) {
		return model.AuthorizationFacts{}, failed
	})
	require.NoError(t, err)
	require.ErrorIs(t, CheckPipelineInputRead(WithPipelineInputAuthorization(ctx, svc, input.Operation), "tenant", input), failed)
	require.Empty(t, AuthorizedDelegatedAPIKeyRole(ctx))
	unverified := WithDelegatedPrincipal(t.Context(), DelegatedPrincipal{User: "reader", Organization: "tenant", PrincipalID: "member:1"}, nil, nil)
	require.Empty(t, DelegatedSource(unverified))
}

func TestDelegatedRetainedSelectors(t *testing.T) {
	input := grantSourceInput()
	facts := model.AuthorizationFacts{Valid: true, OrganizationID: "1", TargetID: "datasources:4", Bindings: []model.AuthorizationBinding{{Scope: "organization", ScopeID: "1", Permissions: []string{"*:*"}}}}
	check := func(in Input, want bool) {
		t.Helper()
		allowed, err := CanWithResolvedOperationFacts(t.Context(), in, facts)
		require.NoError(t, err)
		require.Equal(t, want, allowed)
	}
	check(input, true)
	for _, target := range []model.AuthorizationTarget{{Slug: "repo"}, {Kind: "binding.data_source_bindings", Slug: "repo"}, {Kind: "project_environments", ProjectSlug: "sales"}, {Kind: "datasources"}} {
		invalid := input
		invalid.Target = target
		check(invalid, false)
	}
	stale := input
	stale.ExpectedAncestorID = "projects:former"
	check(stale, false)
	input.APIKeySlug = "machine"
	check(input, false)
	require.PanicsWithValue(t, "invalid authorization selector mapping: datasources:read=organization", func() { parseSelectors("datasources:read=datasources datasources:read=organization") })
}

func TestDelegatedProposalAdmission(t *testing.T) {
	a := appPlan()
	a.Operation = "proposeApplication"
	a.Source = SourceDelegatedUser
	ctx := grantContext(t, a.Operation)
	var err error
	a.CredentialRevision, err = QueuedCredentialRevision(ctx)
	require.NoError(t, err)
	policy := appPolicy(t, map[string][]string{"primary": {"*:*"}})
	require.NoError(t, a.Check(ctx, policy))
	require.ErrorIs(t, a.Check(ctx, nil), ErrApplicationUnavailable)
	require.ErrorIs(t, a.CheckCurrent(ctx, nil, policy), ErrApplicationUnavailable)
	require.ErrorIs(t, a.SaveProposalDelegation(t.Context(), nil, 9, "draft"), ErrApplicationUnavailable)
	rotated := WithDelegatedCredential(ctx, 7, "issuer", "audience", "rotated")
	require.ErrorIs(t, a.SaveProposalDelegation(rotated, nil, 9, "draft"), ErrApplicationUnavailable)
	for _, tc := range []struct {
		name   string
		change func(*ApplicationAccess)
	}{
		{"missing revision", func(a *ApplicationAccess) { a.CredentialRevision = "" }},
		{"missing organization", func(a *ApplicationAccess) { a.Organization = "" }},
		{"wrong project kind", func(a *ApplicationAccess) { a.Project.Target.Kind = "datasources" }},
		{"wrong application identity", func(a *ApplicationAccess) { a.Application.ID = "runs:daily" }},
		{"repository missing", func(a *ApplicationAccess) { a.Repository = ApplicationTarget{} }},
		{"no reviewed inputs", func(a *ApplicationAccess) { a.Live = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			invalid := a
			tc.change(&invalid)
			db := grantSequence(t)
			require.ErrorIs(t, invalid.SaveProposalDelegation(ctx, db, 9, "draft"), ErrApplicationUnavailable)
			err := invalid.RunProposalStep(ctx, db, 9, "draft", func(context.Context) error { t.Fatal("ran invalid proposal"); return nil })
			require.ErrorIs(t, err, ErrApplicationUnavailable)
		})
	}
	readOnly := appPolicy(t, map[string][]string{"primary": {"applications:*", "projects:read", "datasources:read", "queries:read"}})
	require.ErrorIs(t, a.Check(ctx, readOnly), ErrApplicationUnavailable)
}

func TestDelegatedRetainedAttemptSelection(t *testing.T) {
	a := appPlan()
	a.Operation = "listApplicationAttempts"
	policy := appPolicy(t, map[string][]string{"primary": {"*:*"}})
	require.Nil(t, a.VisibleAttempts(t.Context(), grantSequence(t), policy))
	require.ErrorIs(t, a.Check(t.Context(), policy), ErrApplicationUnavailable)
	producer := appTarget("pipelines", "load")
	producer.Target.ProjectSlug = "other"
	a.Attempts = []ApplicationAttempt{{Producer: producer, Mode: "ordinary", Run: appTarget("runs", "run"), Bindings: a.Live}}
	a.Live = nil
	require.ErrorIs(t, a.Check(t.Context(), policy), ErrApplicationUnavailable)
	input := Input{Source: SourceSession, UserSlug: a.User, Operation: "inspectApplicationEvidence", OrgSlug: &a.Organization, Resource: model.ResourcePipelineTriggers, Action: model.Read, Target: appTarget("pipeline_triggers", "daily").Target}
	allowed, err := policy.Can(t.Context(), input)
	require.NoError(t, err)
	require.False(t, allowed)
	input.CheckPurpose = "trigger_history"
	allowed, err = policy.Can(t.Context(), input)
	require.NoError(t, err)
	require.True(t, allowed)
}

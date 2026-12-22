package authorization

import (
	"encoding/json"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/application"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
)

func TestReportingScopedActions(t *testing.T) {
	a := appPlan()
	output := appTarget("reporting_outputs", "review")
	output.Target.ProjectSlug = "sales"
	output.Target.EnvironmentSlug = "test"
	grants := map[string][]string{"applications:daily": {"applications:*"}}
	svc := appPolicy(t, grants)
	check := func(action model.Action, allow bool) {
		t.Helper()
		ok, err := svc.Can(t.Context(), Input{
			Operation: "exportApplication", Source: a.Source, OrgSlug: &a.Organization, UserSlug: a.User,
			Resource: model.ResourceReportingOutputs, Action: action, Target: output.Target, ExpectedTargetID: output.ID, ExpectedEnvironmentID: a.EnvironmentID,
		})
		require.NoError(t, err)
		require.Equal(t, allow, ok)
	}
	check(model.ActionSummary, false)
	grants[output.ID] = []string{"reporting_outputs:summary"}
	grants["environment"] = []string{"reporting_outputs:summary"}
	check(model.ActionSummary, true)
	check(model.ActionExport, false)
	check(model.ActionDetail, false)
	delete(grants, output.ID)
	check(model.ActionSummary, true)
	delete(grants, "environment")
	check(model.ActionSummary, false)
	grants["primary"] = []string{"*:*"}
	check(model.ActionExport, true)
	grants["primary"] = []string{"applications:*"}
	check(model.ActionExport, false)
	grants["project"] = []string{"reporting_outputs:*"}
	check(model.ActionDetail, true)
	check(model.ActionExport, true)
	for _, op := range []string{"approveReportingOutput", "withdrawReportingOutput", "createRoleGrant"} {
		require.Empty(t, DelegationScopeKey(SourceDelegatedUser, op))
	}
}

func TestReportingFixedProjection(t *testing.T) {
	nullable := false
	p := ReportingPolicy{
		Name: "review", Definition: "v1", Producer: appTarget("pipelines", "load"), Sources: []ApplicationTarget{appTarget("datasources", "ledger")},
		Set: application.ResultSet{Slug: "sales", Revision: "v1", MaxRows: 10, MaxBytes: 2048, Outputs: []application.Output{
			{Slug: "orders", Grain: "order", Keys: []string{"line"}, Fields: []application.Field{
				{Slug: "line", Type: "string", Nullable: &nullable},
				{Slug: "region", Type: "string", Nullable: &nullable},
				{Slug: "city", Type: "string", Nullable: &nullable},
				{Slug: "amount", Type: "integer", Unit: "EUR", Nullable: &nullable},
			}},
		}},
		Projection: ReportingProjection{RowField: "region", Allowed: []string{"eu"}, Detail: []string{"city", "amount"}, FilterField: "city", Choices: []string{"Paris"}, Sum: "amount", Count: true},
	}
	require.True(t, p.valid(appPlan()))
	p.Name = "2026-sales"
	require.False(t, p.valid(appPlan()))
	p.Name = "review"
	side := ReportingSide{Run: appTarget("runs", "today"), Status: "succeeded", Rows: application.Rows{
		{"line": "private", "region": "eu", "city": "Paris", "amount": int64(3)},
		{"line": "other", "region": "us", "city": "Paris", "amount": int64(9)},
		{"line": "private2", "region": "eu", "city": "Rome", "amount": int64(7)},
	}}
	check := func(action model.Action, filter, want string) {
		t.Helper()
		got, ok := p.project(side, action, filter)
		require.Equal(t, want != "", ok)
		if ok {
			data, err := json.Marshal(got)
			require.NoError(t, err)
			require.JSONEq(t, want, string(data))
			require.NotContains(t, string(data), "private")
		}
	}
	check(model.ActionSummary, "", `{"attempt":"today","sum":10,"count":2}`)
	check(model.ActionSummary, "Paris", "")
	check(model.ActionDetail, "Rome", "")
	check(model.ActionDetail, "Paris", `{"attempt":"today","rows":[{"city":"Paris","amount":3}]}`)
	side.Rows[0]["amount"] = int64(math.MaxInt64)
	check(model.ActionSummary, "", "")
	side.Rows[0]["extra"] = "hidden"
	check(model.ActionDetail, "Paris", "")
	p.Projection.FilterField = "line"
	require.False(t, p.valid(appPlan()))
}

func TestReportingPreviewConsent(t *testing.T) {
	a := appPlan()
	a.Operation = "previewApplication"
	a.Live = nil
	a.Attempts = []ApplicationAttempt{{Mode: "approved"}}
	q := ReportingRead{Access: a, Outputs: []ApplicationTarget{appTarget("reporting_outputs", "sales")}, Action: model.ActionSummary}
	require.False(t, q.permits())
	q.Revision = "draft-1"
	require.True(t, q.permits())
	before, err := q.DisclosureDigest()
	require.NoError(t, err)
	q.Revision = "draft-2"
	after, err := q.DisclosureDigest()
	require.NoError(t, err)
	require.NotEqual(t, before, after)
	q.Action = model.ActionDetail
	require.False(t, q.permits())
	q.Access.Operation = "previewApplicationDetail"
	require.True(t, q.permits())
}

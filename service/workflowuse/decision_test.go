package workflowuse

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
)

func TestDecisionLifecycle(t *testing.T) {
	for _, provider := range []string{"google_workspace", "bigquery"} {
		t.Run(provider, func(t *testing.T) {
			now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
			scope := Scope{Organization: "sample", Source: "orders", Operation: "sales", Provider: provider, Revision: "version-one", Outputs: []string{"totals"}, Destination: "reporting", Operator: "finance", Recipients: "current and future authorized readers", Purpose: "weekly report", Schedule: "weekly", RetentionDays: 7}
			admin := model.UserEventActor("admin")
			machine := model.APIKeyEventActor("client")
			prior := []byte("{}")
			review, empty, _, err := Decide(scope, prior, "", true, admin, "review", "", "notice", now)
			require.NoError(t, err)
			require.Nil(t, empty)
			_, _, _, err = Decide(scope, prior, "", true, machine, "approve", review.Fingerprint, "notice", now)
			require.ErrorIs(t, err, ErrDenied)
			_, raw, digest, err := Decide(scope, prior, "", true, admin, "approve", review.Fingerprint, "notice", now)
			require.NoError(t, err)
			var d Decision
			require.NoError(t, json.Unmarshal(raw, &d))
			for _, recipient := range []model.EventActor{model.UserEventActor("member"), machine, model.UserEventActor("new-member")} {
				require.NoError(t, d.Check(scope, now, recipient, digest))
			}
			require.ErrorIs(t, d.Check(scope, now, model.SystemEventActor(), digest), ErrDenied)
			require.ErrorIs(t, d.Current(scope, d.ExpiresAt, digest), ErrDenied)
			require.ErrorIs(t, d.Current(scope, now, ""), ErrDenied)
			for _, change := range []func(*Scope){
				func(s *Scope) { s.Organization = "other" }, func(s *Scope) { s.Revision = "version-two" }, func(s *Scope) { s.Recipients = "everyone" }, func(s *Scope) { s.Purpose = "analytics" }, func(s *Scope) { s.Destination = "warehouse" }, func(s *Scope) { s.Schedule = "daily" }, func(s *Scope) { s.RetentionDays++ }, func(s *Scope) { s.RetentionDays-- }, func(s *Scope) { s.Outputs = []string{"details"} },
			} {
				current := scope
				change(&current)
				require.ErrorIs(t, d.Current(current, now, digest), ErrDenied)
				_, _, _, err = Decide(current, prior, "", true, admin, "approve", review.Fingerprint, "notice", now)
				require.ErrorIs(t, err, ErrDenied)
			}
			review, _, _, err = Decide(scope, raw, digest, true, admin, "review", "", "notice", now)
			require.NoError(t, err)
			_, withdrawn, revoked, err := Decide(scope, raw, digest, true, admin, "withdraw", review.Fingerprint, "notice", now)
			require.NoError(t, err)
			require.NoError(t, json.Unmarshal(withdrawn, &d))
			require.ErrorIs(t, d.Current(scope, now, revoked), ErrDenied)
			review, _, _, err = Decide(scope, withdrawn, revoked, true, admin, "review", "", "notice", now)
			require.NoError(t, err)
			_, raw, fresh, err := Decide(scope, withdrawn, revoked, true, admin, "approve", review.Fingerprint, "notice", now.Add(time.Hour))
			require.NoError(t, err)
			require.NoError(t, json.Unmarshal(raw, &d))
			require.ErrorIs(t, d.Current(scope, now.Add(time.Hour), digest), ErrDenied)
			require.NoError(t, d.Current(scope, now.Add(time.Hour), fresh))
		})
	}
}

func TestRetainedDeadlines(t *testing.T) {
	start := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	for _, days := range []int{1, 7, 30} {
		deadline := start.AddDate(0, 0, days)
		require.True(t, Retained(start, deadline.Add(-time.Nanosecond), days))
		require.False(t, Retained(start, deadline, days))
		require.False(t, Retained(start, deadline.Add(time.Hour), days))
	}
	require.False(t, Retained(time.Time{}, start, 30))
}

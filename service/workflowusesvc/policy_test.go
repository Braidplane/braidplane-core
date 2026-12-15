package workflowusesvc

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
)

func TestDecisionScope(t *testing.T) {
	now := time.Now().UTC()
	actor := Principal{Kind: "member", Name: "author", Incarnation: [32]byte{1}}
	export := Grant{Recipient: actor, Action: Export, Destination: Destination{Target: "bucket", Operator: "vendor", Binding: [32]byte{2}}}
	scope := Scope{Organization: "org", Workflow: "report", Definition: [32]byte{3}, Purpose: "billing", ScheduleUTC: "manual", Retention: model.DefaultOrganizationRetentionPolicy(), Sources: []Source{{Provider: model.DataSourceTypeGoogleWorkspace, Connection: "sheets", Resource: "sheet", Binding: [32]byte{4}}}, Grants: []Grant{export}}
	d := Decision{Scope: scope, Actor: actor, Outcome: Approve, Notice: NoticeVersion, At: now, Expires: now.Add(time.Hour)}
	c := Copy{Revision: 1, Kind: "run", Created: now}
	require.True(t, d.permits(now, scope, export, c, 1))
	for name, change := range map[string]func(*Scope){
		"purpose":          func(s *Scope) { s.Purpose = "analytics" },
		"schedule":         func(s *Scope) { s.ScheduleUTC = "0 0 * * *" },
		"invalid timezone": func(s *Scope) { s.ScheduleUTC = "TZ=bad" },
		"transform":        func(s *Scope) { s.Definition[0]++ },
		"retention":        func(s *Scope) { s.Retention.QueryExecutionRetentionDays++ },
		"recipients":       func(s *Scope) { s.Grants = append(s.Grants, Grant{Recipient: actor, Action: Read}) },
		"removed source":   func(s *Scope) { s.Sources = nil },
	} {
		t.Run(name, func(t *testing.T) {
			current := scope
			change(&current)
			require.False(t, d.permits(now, current, export, c, 1))
		})
	}
	scope.Retention.RunHistoryRetentionDays = 1
	require.True(t, d.permits(now, scope, export, c, 1))
	d.Outcome = Decline
	require.False(t, d.permits(now, scope, export, c, 1))
}

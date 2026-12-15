// Package workflowusesvc limits Google-derived data use within current Core
// authority. A connection or a previous successful run grants no use rights.
package workflowusesvc

import (
	"slices"
	"strings"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/retentionsvc"
)

const NoticeVersion = 5

// Identities are fixed at review. Incarnation must change on deletion and
// recreation, even when a slug is reused. Groups and delegated clients without
// a stable individual identity are unsupported.
type Principal struct {
	Kind        string
	Name        slug.Slug
	Incarnation [32]byte
}

type Source struct {
	Statement                                    [32]byte
	Provider                                     model.DataSourceType
	Connection, Operation, Resource, SharedDrive slug.Slug
	Binding                                      [32]byte
}

// Binding identifies the exact resolved target, including path/table and
// account. Never place raw configuration, tokens, queries or rows in a review.
type Destination struct {
	Provider                    model.DataSourceType
	Statement                   [32]byte
	Target, Operator, Operation slug.Slug
	Binding                     [32]byte
}

type Action string

const (
	Save    Action = "save"
	Read    Action = "read"
	Replay  Action = "replay"
	Export  Action = "export"
	Deliver Action = "deliver"
)

type Grant struct {
	Recipient   Principal
	Action      Action
	Destination Destination
}

// Scope is built from trusted workflow metadata. Definition covers the
// immutable workflow incarnation, transforms and effective parameter bindings.
// Sources includes every upstream Google source of derived data.
type Scope struct {
	Organization, Workflow         slug.Slug
	Project, Environment, Pipeline slug.Slug
	Definition                     [32]byte
	Sources                        []Source
	Purpose                        slug.Slug
	ScheduleUTC                    string
	Trigger                        slug.Slug
	TriggerRevision                int64
	Grants                         []Grant
	Retention                      model.OrganizationRetentionPolicy
}

type Decision struct {
	Scope       Scope
	Actor       Principal
	Notice      int
	Outcome     string
	At, Expires time.Time
}

const (
	Approve  = "approve"
	Decline  = "decline"
	Withdraw = "withdraw"
)

func valid(names ...slug.Slug) bool {
	for _, name := range names {
		if _, err := slug.New(string(name)); err != nil {
			return false
		}
	}
	return true
}

func (p Principal) valid() bool {
	return (p.Kind == "member" || p.Kind == "api-key") && valid(p.Name) && p.Incarnation != [32]byte{}
}

func (g Grant) valid() bool {
	if !g.Recipient.valid() {
		return false
	}
	switch g.Action {
	case Save, Read, Replay:
		return g.Destination == (Destination{})
	case Export, Deliver:
		return valid(g.Destination.Target, g.Destination.Operator) && g.Destination.Binding != [32]byte{}
	default:
		return false
	}
}

func (s Scope) valid() bool {
	if !valid(s.Organization, s.Workflow, s.Purpose) || s.Definition == [32]byte{} ||
		len(s.Sources) == 0 || len(s.Grants) == 0 || retentionsvc.ValidatePolicy(s.Retention) != nil {
		return false
	}
	if s.ScheduleUTC != "manual" {
		if strings.Contains(s.ScheduleUTC, "=") || len(s.ScheduleUTC) > 128 {
			return false
		}
		if _, err := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow).Parse(s.ScheduleUTC); err != nil {
			return false
		}
	}
	for _, src := range s.Sources {
		if !valid(src.Connection, src.Resource) || (src.Operation != "" && !valid(src.Operation)) || src.Binding == [32]byte{} {
			return false
		}
		switch src.Provider {
		case model.DataSourceTypeGoogleWorkspace:
			if src.SharedDrive != "" && !valid(src.SharedDrive) {
				return false
			}
		case model.DataSourceTypeBigQuery:
			if src.SharedDrive != "" {
				return false
			}
		default:
			return false
		}
	}
	for _, g := range s.Grants {
		if !g.valid() {
			return false
		}
	}
	return true
}

func (s Scope) matches(current Scope) bool {
	return s.Organization == current.Organization && s.Workflow == current.Workflow && s.Project == current.Project && s.Environment == current.Environment && s.Pipeline == current.Pipeline &&
		s.Definition == current.Definition && s.Purpose == current.Purpose && s.ScheduleUTC == current.ScheduleUTC && s.Trigger == current.Trigger && s.TriggerRevision == current.TriggerRevision &&
		slices.Equal(s.Sources, current.Sources) && slices.Equal(s.Grants, current.Grants) &&
		current.Retention.QueryExecutionRetentionDays <= s.Retention.QueryExecutionRetentionDays &&
		current.Retention.ReplayCheckpointRetentionDays <= s.Retention.ReplayCheckpointRetentionDays &&
		current.Retention.RunHistoryRetentionDays <= s.Retention.RunHistoryRetentionDays &&
		current.Retention.EventLogRetentionDays <= s.Retention.EventLogRetentionDays
}

func denied() error {
	return xerror.Forbidden(xerror.Pipeline).Detail("workflow use requires current approval")
}

// Copy is persisted alongside the result or job by the owning service.
// A derived result retains the original creation time and decision revision.
type Copy struct {
	Revision int64
	Kind     string
	Created  time.Time
}

func (c Copy) live(now time.Time, policy model.OrganizationRetentionPolicy) bool {
	var days int
	switch c.Kind {
	case "query":
		days = policy.QueryExecutionRetentionDays
	case "checkpoint":
		days = policy.ReplayCheckpointRetentionDays
	case "run":
		days = policy.RunHistoryRetentionDays
	default:
		return false
	}
	return !c.Created.After(now) && now.Before(c.Created.AddDate(0, 0, days))
}

func (d Decision) permits(now time.Time, current Scope, grant Grant, provenance Copy, revision int64) bool {
	return revision > 0 && provenance.Revision == revision && d.Outcome == Approve && d.Notice == NoticeVersion &&
		d.Actor.Kind == "member" && d.Actor.valid() && !d.At.IsZero() && !provenance.Created.Before(d.At) &&
		(d.Expires.IsZero() || now.Before(d.Expires)) && current.valid() && d.Scope.valid() && d.Scope.matches(current) &&
		slices.Contains(d.Scope.Grants, grant) && provenance.live(now, current.Retention)
}

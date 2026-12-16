// Package workflowuse binds a Google data use to a reviewed, server-resolved
// workflow. Callers must still authorize each operation on its current target.
package workflowuse

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

const NoticeVersion = "google-workflow-1"

var ErrDenied = xerror.InvalidInput(xerror.Query).Detail("Google workflow use requires current approval")

// Scope contains public identifiers and revisions only. Revision binds the
// resolved operation, connection, destination and schedule without storing data.
type Scope struct {
	SourceOperation string      `json:"source_operation,omitempty"`
	Sinks           []slug.Slug `json:"sinks,omitempty"`
	Project         slug.Slug   `json:"project,omitempty"`
	Environment     slug.Slug   `json:"environment,omitempty"`
	ReplayDays      int         `json:"replay_days,omitempty"`
	Recipients      string      `json:"recipients"`

	Organization  slug.Slug `json:"organization"`
	Source        slug.Slug `json:"source"`
	Operation     slug.Slug `json:"operation"`
	Provider      string    `json:"provider"`
	Revision      string    `json:"revision"`
	Outputs       []string  `json:"outputs"`
	Destination   string    `json:"destination"`
	Operator      string    `json:"operator"`
	Schedule      string    `json:"schedule"`
	RetentionDays int       `json:"retention_days"`
	Purpose       string    `json:"purpose"`
}

type Decision struct {
	Previous   string    `json:"previous,omitempty"`
	Scope      Scope     `json:"scope"`
	Notice     string    `json:"notice"`
	Author     slug.Slug `json:"author"`
	ApprovedAt time.Time `json:"approved_at"`
	ExpiresAt  time.Time `json:"expires_at"`
	Withdrawn  bool      `json:"withdrawn"`
}

// Digest is a review precondition, never a bearer credential.
func (d Decision) Digest() string {
	raw, err := json.Marshal(d)
	if err != nil {
		return ""
	}
	return fmt.Sprintf("%x", sha256.Sum256(raw))
}

func (d Decision) Current(current Scope, now time.Time, original string) error {
	if d.Notice != NoticeVersion || d.Author == "" || d.Withdrawn || d.ApprovedAt.IsZero() || now.Before(d.ApprovedAt) || !now.Before(d.ExpiresAt) ||
		current.Organization == "" || current.Source == "" || current.Operation == "" || current.Revision == "" || len(current.Outputs) == 0 ||
		current.Recipients == "" || current.Destination == "" || current.Operator == "" || current.Schedule == "" || current.RetentionDays <= 0 || current.Purpose == "" ||
		(current.Provider != "google_workspace" && current.Provider != "bigquery") {
		return ErrDenied
	}
	expected := d
	expected.Scope = current
	if original == "" || expected.Digest() != original || d.Digest() != original {
		return ErrDenied
	}
	return nil
}

func (d Decision) Check(current Scope, now time.Time, actor model.EventActor, original string) error {
	if err := d.Current(current, now, original); err != nil {
		return err
	}
	// Membership is dynamic. The HTTP and worker authorization layers determine
	// which current users and machine clients have the required permission.
	if actor.Type == model.EventActorTypeAPIKey || actor.Type == model.EventActorTypeUser {
		if actor.Slug != nil && *actor.Slug != "" {
			return nil
		}
	}
	return ErrDenied
}

type WorkflowReview struct {
	Fingerprint string     `json:"fingerprint"`
	Notice      string     `json:"notice"`
	Scope       Scope      `json:"scope"`
	Status      string     `json:"status"`
	ExpiresAt   *time.Time `json:"expires_at,omitempty"`
}

func Decide(scope Scope, prior []byte, previous string, active bool, actor model.EventActor, action, fingerprint, workflowNotice string, now time.Time) (WorkflowReview, []byte, string, error) {
	var review WorkflowReview
	if actor.Type != model.EventActorTypeUser || actor.Slug == nil || *actor.Slug == "" {
		return review, nil, "", ErrDenied
	}
	var d Decision
	if err := json.Unmarshal(prior, &d); err != nil {
		return review, nil, "", ErrDenied
	}

	candidate := Decision{Previous: previous, Scope: scope, Notice: NoticeVersion, Author: *actor.Slug}
	review = WorkflowReview{Scope: scope, Notice: workflowNotice, Status: "unapproved", Fingerprint: fmt.Sprintf("%x", sha256.Sum256([]byte(candidate.Digest()+previous+workflowNotice)))}
	if active && d.Check(scope, now, actor, previous) == nil {
		review.Status = "approved"
		review.ExpiresAt = &d.ExpiresAt
	}
	if action == "review" {
		return review, nil, "", nil
	}
	if fingerprint != review.Fingerprint {
		return review, nil, "", ErrDenied
	}
	switch action {
	case "approve":
		if !active {
			return review, nil, "", ErrDenied
		}
		candidate.ApprovedAt = now
		candidate.ExpiresAt = now.Add(30 * 24 * time.Hour)
		review.Status = "approved"
		review.ExpiresAt = &candidate.ExpiresAt
	case "withdraw":
		candidate.Withdrawn = true
		candidate.ApprovedAt = now
		review.Status = "withdrawn"
		review.ExpiresAt = nil
	default:
		return review, nil, "", ErrDenied
	}
	raw, err := json.Marshal(candidate)
	if err != nil {
		return review, nil, "", err
	}

	return review, raw, candidate.Digest(), nil
}

// Retained uses the same UTC day boundaries as the retention job, even when
// physical cleanup has not run yet.
func Retained(created, now time.Time, days int) bool {
	return days > 0 && !created.IsZero() && !created.After(now) && now.Before(created.UTC().AddDate(0, 0, days))
}

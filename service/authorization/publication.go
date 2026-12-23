package authorization

import (
	"context"
	"encoding/json"
	"strconv"
	"time"

	"github.com/Braidplane/braidplane-core/postgres"
	repository "github.com/Braidplane/braidplane-core/postgres/authorization"
)

const (
	publish   = "publishApplication"
	rollback  = "rollbackApplication"
	unpublish = "unpublishApplication"
	retire    = "retireApplication"
)

// PublicationRequest contains no approval or provider assertions. Key is
// the client's opaque operation key. Rollback selects a local generation.
type PublicationRequest struct {
	Key                string
	Expected, Rollback int64
	Git                GitSelection
}

type PublicationReceipt struct {
	Operation, Actor, Outcome, Previous, Revision string
	Generation                                    int64
	At                                            time.Time
}
type PublicationCandidate struct {
	Generation        int64
	Current, Selected *PublishedRevision
	Changes           []PublicationChange
	Confirmation      string
}

func receipt(e repository.PublicationEvent) PublicationReceipt {
	return PublicationReceipt{e.Operation, e.Actor, e.Outcome, e.PreviousDigest, e.RevisionDigest, e.Generation, e.RecordedAt.Time}
}

func publicationScope(a ApplicationAccess) (repository.PublicationScope, bool) {
	scope, ok := reportingScope(a)
	id := targetNumber(a.Application, "applications")
	return repository.PublicationScope{ReportingScope: scope, Target: id, Name: a.Application.Target.Slug}, ok && id != 0 && a.Application.Target.Slug != ""
}

func publicationPrincipal(ctx context.Context, a ApplicationAccess) bool {
	switch a.Operation {
	case publish, rollback, unpublish, retire:
	default:
		return false
	}
	switch a.Source {
	case SourceSession, SourcePAT:
	case SourceDelegatedUser:
		rev, err := QueuedCredentialRevision(ctx)
		if err != nil || rev == "" || rev != a.CredentialRevision {
			return false
		}
	default:
		return false
	}
	return true
}

func (r PublicationAuthority) allowed(ctx context.Context, a ApplicationAccess) bool {
	return r.Permissions != nil && publicationPrincipal(ctx, a) && a.walkResources(func(in Input) bool { ok, err := r.Permissions.Can(ctx, in); return err == nil && ok }, nil, true) == nil
}

// History returns row-free audit metadata. Definitions require a separately
// authorized comparison. Request keys and confirmation material stay private.
func (r PublicationAuthority) History(ctx context.Context, a ApplicationAccess) ([]PublicationReceipt, error) {
	s, ok := publicationScope(a)
	if !ok || r.Transactions == nil {
		return nil, ErrApplicationUnavailable
	}
	return postgres.InRead(ctx, r.Transactions, func(ctx context.Context, tx postgres.DBTX) ([]PublicationReceipt, error) {
		if !r.allowed(ctx, a) {
			return nil, ErrApplicationUnavailable
		}
		rows, err := s.Journal(ctx, tx)
		if err != nil {
			return nil, err
		}
		out := make([]PublicationReceipt, len(rows))
		for i, e := range rows {
			out[i] = receipt(e)
		}
		return out, nil
	})
}

type publicationState struct {
	repository.PublicationScope
	family     []repository.PublicationTarget
	generation int64
	revision   string
	last       int64
}

func (st *publicationState) load(ctx context.Context, tx postgres.DBTX, generation int64) (*PublishedRevision, error) {
	raw, err := st.Snapshot(ctx, tx, generation)
	var v PublishedRevision
	if err != nil || json.Unmarshal(raw, &v) != nil || v.Definition.Metadata.Slug != st.Name.String() || len(v.Definition.Pages) != 1 || len(v.Bindings) != len(v.Definition.Datasets) {
		return nil, ErrApplicationUnavailable
	}
	return &v, nil
}

func (r PublicationAuthority) canRetire(ctx context.Context, a ApplicationAccess, st publicationState) bool {
	for _, t := range st.family {
		if t.Revision != "" {
			return false
		}
		a.Application.ID = "applications:" + strconv.Itoa(t.ID)
		a.Application.Target.EnvironmentSlug = t.Environment
		a.Environment.ID = "project_environments:" + strconv.FormatInt(t.ProjectEnvironmentID, 10)
		a.Environment.Target.EnvironmentSlug = t.Environment
		a.EnvironmentID = strconv.Itoa(t.EnvironmentID)
		if !r.allowed(ctx, a) {
			return false
		}
	}
	return true
}

func (r PublicationAuthority) candidate(ctx context.Context, tx postgres.DBTX, a ApplicationAccess, req PublicationRequest, st publicationState) (PublicationCandidate, error) {
	var c PublicationCandidate
	denied := ErrApplicationUnavailable
	if req.Expected != st.generation || (a.Operation != rollback && req.Rollback != 0) || (a.Operation != publish && req.Git != (GitSelection{})) {
		return c, denied
	}
	c.Generation = st.generation
	switch a.Operation {
	case retire:
		if !r.canRetire(ctx, a, st) {
			return c, denied
		}
	case unpublish:
		if st.revision == "" {
			return c, denied
		}
	case publish, rollback:
		var prior, selected *PublishedRevision
		var err error
		if st.last != 0 {
			prior, err = st.load(ctx, tx, st.last)
			if err != nil {
				return c, denied
			}
			if st.revision != "" && r.bindingsCurrent(ctx, tx, a, prior) {
				c.Current = prior
			}
		}
		g := req.Git
		if a.Operation == rollback {
			if req.Rollback < 1 || req.Rollback >= st.generation {
				return c, denied
			}
			selected, err = st.load(ctx, tx, req.Rollback)
			if err != nil {
				return c, denied
			}
			g = selected.GitSelection
		}
		v, err := r.compile(ctx, a, g, prior)
		if err != nil || !r.bind(ctx, tx, a, v) || selected != nil && fingerprint(selected) != fingerprint(v) {
			return c, denied
		}
		c.Selected = v
		if st.revision != "" && c.Current == nil {
			c.Changes = []PublicationChange{{Area: "Current revision", Before: "Unavailable"}}
		} else {
			c.Changes = comparePublication(c.Current, v)
		}
	default:
		return c, denied
	}
	var family []repository.PublicationTarget
	if a.Operation == retire {
		family = st.family
	}
	c.Confirmation = fingerprint([]any{a, req, st.revision, c.Current != nil, c.Selected, family})
	if c.Confirmation == "" {
		return c, denied
	}
	return c, nil
}

// Compare and Apply deliberately resolve the same inputs independently.
func (r PublicationAuthority) Compare(ctx context.Context, a ApplicationAccess, req PublicationRequest) (PublicationCandidate, error) {
	c, _, err := r.run(ctx, a, req, "", false)
	if err != nil {
		return PublicationCandidate{}, err
	}
	return c, nil
}

func (r PublicationAuthority) Apply(ctx context.Context, a ApplicationAccess, req PublicationRequest, confirmation string) (PublicationReceipt, error) {
	_, e, err := r.run(ctx, a, req, confirmation, true)
	if err != nil {
		return PublicationReceipt{}, err
	}
	return receipt(e), nil
}

// A delegated operation additionally requires an independent browser
// session for the same member. Its authority is checked on the same
// selection before the owner consumes the original grant-bound review.
func (r PublicationAuthority) confirm(ctx context.Context, tx postgres.DBTX, a ApplicationAccess, c PublicationCandidate, st publicationState) bool {
	if r.Consume == nil {
		return false
	}
	if a.Source == SourceDelegatedUser {
		if r.Browser == nil {
			return false
		}
		browser, session, expires, err := r.Browser(ctx, tx, c.Confirmation)
		if err != nil || browser == nil || session.Source != SourceSession || session.Organization != a.Organization || session.OrganizationID != a.OrganizationID || session.User != a.User || session.PrincipalID != a.PrincipalID || !time.Now().Before(expires) {
			return false
		}
		if session.Operation != a.Operation || session.Application != a.Application || session.Project != a.Project ||
			session.Environment != a.Environment || session.EnvironmentID != a.EnvironmentID || c.Selected != nil && session.Repository != a.Repository {
			return false
		}
		direct := a
		direct.Source = SourceSession
		direct.CredentialRevision = ""
		err = r.Transactions.RunInTx(postgres.WithoutTransaction(browser), func(child context.Context, db postgres.DBTX) error {
			if !r.allowed(child, direct) || direct.Operation == retire && !r.canRetire(child, direct, st) {
				return ErrApplicationUnavailable
			}
			if c.Selected != nil {
				var prior *PublishedRevision
				if st.last != 0 {
					stored, err := st.load(child, db, st.last)
					if err != nil {
						return ErrApplicationUnavailable
					}
					prior = stored
				}
				if r.Paths == nil || r.Paths(child, direct, prior, *c.Selected) != nil || !r.bindingsCurrent(child, db, direct, c.Selected) {
					return ErrApplicationUnavailable
				}
			}
			return nil
		})
		if err != nil || !time.Now().Before(expires) {
			return false
		}
	}
	return r.Consume(ctx, tx, a, c.Confirmation) == nil
}

func (r PublicationAuthority) run(ctx context.Context, a ApplicationAccess, req PublicationRequest, confirmation string, apply bool) (PublicationCandidate, repository.PublicationEvent, error) {
	var c PublicationCandidate
	var e repository.PublicationEvent
	s, ok := publicationScope(a)
	if !ok || !publicationPrincipal(ctx, a) || r.Transactions == nil || r.Permissions == nil || postgres.HasTransaction(ctx) || req.Key == "" || len(req.Key) > 128 || apply && !hexID(confirmation, 64) {
		return c, e, ErrApplicationUnavailable
	}
	a.Live = nil
	a.Attempts = nil
	key := fingerprint(req.Key)
	digest := fingerprint([]any{a, req, confirmation})
	// Read the journal and all siblings after the previous publisher commits.
	err := postgres.RunReadCommitted(ctx, r.Transactions, func(ctx context.Context, tx postgres.DBTX) error {
		if err := s.Lock(ctx, tx); err != nil {
			return err
		}
		history, err := s.Journal(ctx, tx)
		if err != nil {
			return err
		}
		st := publicationState{PublicationScope: s}
		for _, row := range history {
			if row.RequestKey == key {
				if !apply || row.RequestDigest != digest || row.Actor != a.PrincipalID {
					return ErrApplicationUnavailable
				}
				if !r.allowed(ctx, a) {
					// A retired target no longer resolves. Only the original member
					// may recover their own exact retirement receipt.
					if a.Operation != retire || row.Outcome != "applied" || !currentIdentity(ctx, tx, a, a.Project, "") {
						return ErrApplicationUnavailable
					}
				}
				e = row
				return nil
			}
			if st.last == 0 && row.Outcome == "applied" && row.RevisionDigest != "" {
				st.last = row.Generation
			}
		}
		st.family, err = s.Family(ctx, tx)
		if err != nil {
			return err
		}
		found := false
		for _, t := range st.family {
			if int64(t.ID) == s.Target && t.ProjectEnvironmentID == s.Attachment && t.Environment == a.Environment.Target.EnvironmentSlug && strconv.Itoa(t.EnvironmentID) == a.EnvironmentID {
				st.generation, st.revision, found = t.Generation, t.Revision, true
			}
		}
		if !found {
			return ErrApplicationUnavailable
		}
		e = repository.PublicationEvent{RequestKey: key, RequestDigest: digest, Actor: a.PrincipalID, Operation: a.Operation, Generation: st.generation, PreviousDigest: st.revision, Outcome: "denied"}
		if !r.allowed(ctx, a) {
			if apply && currentIdentity(ctx, tx, a, a.Application, "") {
				if err := s.Record(ctx, tx, &e, []byte{}); err != nil {
					return err
				}
				return nil
			}
			return ErrApplicationUnavailable
		}
		c, err = r.candidate(ctx, tx, a, req, st)
		if !apply {
			return err
		}
		switch {
		case req.Expected != st.generation:
			e.Outcome = "conflict"
		case err != nil || c.Confirmation != confirmation:
			e.Outcome = "invalid"
		case !r.confirm(ctx, tx, a, c, st):
			e.Outcome = "denied"
		case !r.allowed(ctx, a) || a.Operation == retire && !r.canRetire(ctx, a, st):
			e.Outcome = "denied"
		case c.Selected != nil && !r.bindingsCurrent(ctx, tx, a, c.Selected):
			e.Outcome = "invalid"
		default:
			e.Outcome = "applied"
			e.Generation++
			if a.Operation == retire {
				if err := s.Retire(ctx, tx, len(st.family)); err != nil {
					return err
				}
			}
		}
		raw := []byte{}
		if e.Outcome == "applied" && c.Selected != nil {
			raw, err = json.Marshal(c.Selected)
			if err != nil {
				return ErrApplicationUnavailable
			}
			e.RevisionDigest = fingerprint(c.Selected)
		}
		return s.Record(ctx, tx, &e, raw)
	})
	if err == nil && apply && e.Outcome == "denied" {
		err = ErrApplicationUnavailable
	}
	return c, e, err
}

// Active loads a server-only snapshot after the caller has authorized the
// viewer. Never return the stored binding plan or Git metadata to viewers.
func (r PublicationAuthority) Active(ctx context.Context, a ApplicationAccess) (int64, *PublishedRevision, error) {
	s, ok := publicationScope(a)
	if !ok || r.Transactions == nil || r.Permissions == nil || a.Operation != "openApplication" {
		return 0, nil, ErrApplicationUnavailable
	}
	var generation int64
	var v PublishedRevision
	err := r.Transactions.RunInTx(postgres.WithoutTransaction(ctx), func(ctx context.Context, tx postgres.DBTX) error {
		if a.Check(ctx, r.Permissions) != nil {
			return ErrApplicationUnavailable
		}
		n, digest, raw, err := s.ActiveRevision(ctx, tx)
		if err != nil || digest == "" || json.Unmarshal(raw, &v) != nil || fingerprint(v) != digest {
			return ErrApplicationUnavailable
		}
		generation = n
		return nil
	})
	if err != nil {
		return 0, nil, err
	}
	return generation, &v, nil
}

func (v PublishedRevision) Identity() string { return fingerprint(v) }

// Current is an internal read guard, not a viewer response. The caller
// independently authorizes the exact read or export. Re-resolve the same
// approved metadata before dispatch and before releasing any rows.
func (r PublicationAuthority) Current(ctx context.Context, a ApplicationAccess, generation int64, digest string) error {
	s, ok := publicationScope(a)
	if !ok || r.Transactions == nil || r.Resolve == nil || digest == "" || generation < 1 {
		return ErrApplicationUnavailable
	}
	return r.Transactions.RunInTx(postgres.WithoutTransaction(ctx), func(ctx context.Context, tx postgres.DBTX) error {
		n, current, raw, err := s.ActiveRevision(ctx, tx)
		var v PublishedRevision
		if err != nil || n != generation || current != digest || json.Unmarshal(raw, &v) != nil || v.Identity() != digest {
			return ErrApplicationUnavailable
		}
		v.Bindings = nil
		v.Policies = map[string]string{}
		if !r.resolveBindings(ctx, tx, a, &v, false) || v.Identity() != digest {
			return ErrApplicationUnavailable
		}
		return nil
	})
}

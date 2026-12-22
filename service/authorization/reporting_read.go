package authorization

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"

	"github.com/Braidplane/braidplane-core/pkg/application"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/postgres"
	repository "github.com/Braidplane/braidplane-core/postgres/authorization"
)

// ReportingSide comes from a verified capture or the minimal attempt index.
// Never bind it from client input. The reader owns receipt verification and
// must resolve current publication, lineage and export allowlists on every call.
type ReportingSide struct {
	ExportAllowed bool   // Server verified the active table and every projected column.
	Revision      string // Active publication or validated preview digest.
	Run, Output   ApplicationTarget
	Policy        ReportingPolicy
	Status        string
	Rows          application.Rows
}

type ReportingRead struct {
	Revision string
	Outputs  []ApplicationTarget // Exact active policy targets, in attempt order.
	Access   ApplicationAccess
	Action   model.Action
	Filter   string
}

// ResolveReportingSide returns the exact selected attempt and current binding.
// On both calls resolve the active publication or preview digest and enforce
// the current export allowlist. Load immutable rows only when requested.
// The second call checks metadata alone, on a fresh snapshot before release.
type ResolveReportingSide func(ctx context.Context, tx postgres.DBTX, read ReportingRead, index int, loadRows bool) (ReportingSide, error)

// Disclosure checks current first-party consent for the exact selection digest.
// Never derive consent from a tool argument or a general read scope.
type Disclosure func(context.Context, postgres.DBTX, string) error

func (q ReportingRead) permits() bool {
	a := q.Access
	actions := outputActions[a.Operation]
	if q.Revision == "" || len(q.Outputs) != len(a.Attempts) || len(a.Live) != 0 || len(a.Attempts) < 1 || len(a.Attempts) > 2 || q.Action == model.ActionExport || !slices.Contains(actions, q.Action) {
		return false
	}
	if q.Action == model.ActionStatus && len(a.Attempts) != 1 {
		return false
	}
	for _, side := range a.Attempts {
		if side.Mode != "approved" {
			return false
		}
	}
	return true
}

func currentIdentity(ctx context.Context, tx postgres.DBTX, a ApplicationAccess, t ApplicationTarget, producer string) bool {
	facts, err := repository.Resolve(ctx, tx, a.Organization, a.User, "", t.Target)
	if err != nil || !facts.Valid || facts.OrganizationID != a.OrganizationID || facts.PrincipalID != a.PrincipalID || facts.TargetID != t.ID {
		return false
	}
	if producer != "" {
		return facts.EnvironmentID == a.EnvironmentID && "projects:"+facts.ProjectID == a.Project.ID && slices.Contains(facts.AncestorIDs, producer)
	}
	return true
}

func currentLineage(ctx context.Context, tx postgres.DBTX, a ApplicationAccess, side ReportingSide) bool {
	if !currentIdentity(ctx, tx, a, side.Run, side.Policy.Producer.ID) {
		return false
	}
	for _, b := range side.Policy.Bindings {
		if !currentIdentity(ctx, tx, a, b.Source, "") || !currentIdentity(ctx, tx, a, b.Query, "") {
			return false
		}
	}
	for _, s := range side.Policy.Sources {
		if !currentIdentity(ctx, tx, a, s, "") {
			return false
		}
	}
	return true
}

func (q ReportingRead) matches(i int, s ReportingSide) bool {
	a := q.Access
	selected := a.Attempts[i]
	return (a.Operation != "exportApplication" || s.ExportAllowed) && s.Revision == q.Revision && s.Output == q.Outputs[i] && s.Run == selected.Run && targetNumber(s.Run, "runs") > 0 && s.Run.Target.ProjectSlug == a.Project.Target.Slug &&
		s.Run.Target.EnvironmentSlug == a.Environment.Target.EnvironmentSlug && s.Run.Target.Slug != "" &&
		s.Policy.Producer == selected.Producer && s.Policy.Name == s.Output.Target.Slug && s.Policy.valid(a) &&
		slices.Equal(s.Policy.Bindings, selected.Bindings) && slices.Equal(s.Policy.Sources, selected.Sources)
}

// Read checks both sides before releasing either. The returned DTO is the
// sole source for structured and text responses. No diagnostic or raw cells
// are included in status or aggregate results.
func (r ReportingAuthority) Read(ctx context.Context, q ReportingRead, resolve ResolveReportingSide, consent Disclosure) ([]ReportingResult, error) {
	a := q.Access
	scope, ok := reportingScope(a)
	if !ok || !q.permits() || r.Permissions == nil || r.Transactions == nil || resolve == nil {
		return nil, ErrApplicationUnavailable
	}
	ctx = postgres.ForkTransactionChecks(postgres.WithoutTransaction(ctx))
	if a.Source == SourceDelegatedUser {
		rev, err := QueuedCredentialRevision(ctx)
		if err != nil || rev != a.CredentialRevision || consent == nil {
			return nil, ErrApplicationUnavailable
		}
	}
	var results []ReportingResult
	resolveCurrent := func(ctx context.Context, tx postgres.DBTX, i int, loadRows bool) (ReportingSide, error) {
		stored, err := scope.Active(ctx, tx, int(targetNumber(q.Outputs[i], "reporting_outputs")))
		if err != nil {
			return ReportingSide{}, ErrApplicationUnavailable
		}
		side, err := resolve(ctx, tx, q, i, loadRows)
		if err != nil || !q.matches(i, side) || !currentLineage(ctx, tx, a, side) || !side.Policy.active(ctx, tx, scope) {
			return ReportingSide{}, ErrApplicationUnavailable
		}
		current, err := json.Marshal(side.Policy)
		if err != nil || !bytes.Equal(stored, current) {
			return ReportingSide{}, ErrApplicationUnavailable
		}
		return side, nil
	}
	disclose := func(ctx context.Context, tx postgres.DBTX) error {
		if a.Source == SourceDelegatedUser {
			digest, err := q.DisclosureDigest()
			if err != nil || consent(ctx, tx, digest) != nil {
				return ErrApplicationUnavailable
			}
		}
		return nil
	}
	err := r.Transactions.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		visit := func(in Input) bool {
			allowed, err := r.Permissions.Can(ctx, in)
			return err == nil && allowed
		}
		checkSide := func(i int, can applicationCheck) bool {
			output := q.Outputs[i]
			return targetNumber(output, "reporting_outputs") > 0 && can(output, "reporting_outputs", model.ResourceReportingOutputs, q.Action) &&
				(a.Operation != "exportApplication" || can(output, "reporting_outputs", model.ResourceReportingOutputs, model.ActionExport))
		}
		if a.walkSelection(visit, checkSide) != nil {
			return ErrApplicationUnavailable
		}
		if err := disclose(ctx, tx); err != nil {
			return err
		}
		for i := range q.Outputs {
			side, err := resolveCurrent(ctx, tx, i, q.Action != model.ActionStatus)
			if err != nil {
				return err
			}
			result, valid := side.Policy.project(side, q.Action, q.Filter)
			if !valid {
				return ErrApplicationUnavailable
			}
			results = append(results, result)
		}
		return nil
	})
	if err != nil || ctx.Err() != nil {
		return nil, ErrApplicationUnavailable
	}
	// Replay the issuer and scoped decisions on a fresh snapshot after
	// buffering, including revocations committed while resolving the pair.
	err = r.Transactions.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		for i, result := range results {
			side, err := resolveCurrent(ctx, tx, i, false)
			expected := "succeeded"
			if q.Action == model.ActionStatus {
				expected = result.Status
			}
			if err != nil || side.Status != expected {
				return ErrApplicationUnavailable
			}
		}
		return disclose(ctx, tx)
	})
	if err != nil || ctx.Err() != nil {
		return nil, ErrApplicationUnavailable
	}
	return results, nil
}

// DisclosureDigest binds the operation, credential (including client and
// grant), actor, tenant, exact attempts, policy revisions and filter.
func (q ReportingRead) DisclosureDigest() (string, error) {
	return queuedRequestDigest(q)
}

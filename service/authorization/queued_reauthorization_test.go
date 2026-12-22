package authorization

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

// Require the exact sequence of reads and writes, including where a denial stops it.
type grantStep struct {
	query  string
	result any
}

type grantStore struct {
	t     *testing.T
	steps []grantStep
}

func grantSequence(t *testing.T, steps ...grantStep) *grantStore {
	db := &grantStore{t, steps}
	t.Cleanup(func() { require.Empty(t, db.steps) })
	return db
}

func (db *grantStore) next(sql string) any {
	db.t.Helper()
	name, _, _ := strings.Cut(sql, "\n")
	require.NotEmpty(db.t, db.steps, name)
	step := db.steps[0]
	db.steps = db.steps[1:]
	require.True(db.t, strings.HasPrefix(name, "-- name: "+step.query+" "), "expected %s, got %s", step.query, name)
	return step.result
}

func (db *grantStore) RunInTx(ctx context.Context, fn func(context.Context, postgres.DBTX) error) error {
	return fn(ctx, db)
}

func (db *grantStore) RunRead(ctx context.Context, fn func(context.Context, postgres.DBTX) error) error {
	return fn(ctx, db)
}

func (db *grantStore) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	return grantRow{db.t, db.next(sql)}
}

func (db *grantStore) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	v := db.next(sql)
	if err, ok := v.(error); ok {
		return pgconn.CommandTag{}, err
	}
	return pgconn.NewCommandTag(v.(string)), nil
}

func (db *grantStore) Query(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
	return nil, db.next(sql).(error)
}

type grantRow struct {
	t     *testing.T
	value any
}

func (row grantRow) Scan(dest ...any) error {
	if err, ok := row.value.(error); ok {
		return err
	}
	// SQLC scans a single scalar or the fields of its generated row in order.
	v := reflect.ValueOf(row.value)
	if len(dest) == 1 {
		reflect.ValueOf(dest[0]).Elem().Set(v)
		return nil
	}
	require.Len(row.t, dest, v.NumField())
	for i, d := range dest {
		reflect.ValueOf(d).Elem().Set(v.Field(i))
	}
	return nil
}

func grantContext(t *testing.T, operations ...string) context.Context {
	p := DelegatedPrincipal{Organization: "tenant", User: "reader", PrincipalID: "member:1"}
	var keys []string
	for _, op := range operations {
		key := DelegationScopeKey(p.Source(), op)
		require.NotEmpty(t, key, op)
		keys = append(keys, key)
	}
	ctx := WithDelegatedPrincipal(t.Context(), p, keys, func(context.Context, postgres.DBTX) error { return nil })
	return WithDelegatedCredential(ctx, 7, "issuer", "audience", "synthetic")
}

func grantToken(operations ...string) grantStep {
	token := dbgen.ActiveMcpOauthUserGrant{GrantID: 7, OrganizationSlug: "tenant", UserSlug: "reader", MemberID: 1}
	for _, op := range operations {
		token.OperationScopeKeys = append(token.OperationScopeKeys, DelegationScopeKey(SourceDelegatedUser, op))
	}
	return grantStep{"AuthenticateMCPOAuthAccessToken", token}
}

func grantFacts(t *testing.T, permissions ...string) grantStep {
	raw, err := json.Marshal(model.AuthorizationFacts{Valid: true, OrganizationID: "1", PrincipalID: "member:1", TargetID: "datasources:4", Bindings: []model.AuthorizationBinding{{Scope: "organization", ScopeID: "1", Permissions: permissions}}})
	require.NoError(t, err)
	return grantStep{"ResolveAuthorizationFacts", raw}
}

func grantSourceInput() Input {
	org := slug.Slug("tenant")
	return Input{OrgSlug: &org, Source: SourceDelegatedUser, UserSlug: "reader", Operation: OperationEnableDataSourceProof, Resource: model.ResourceDataSources, Action: model.Update, Target: model.AuthorizationTarget{Kind: "datasources", Slug: "repo"}}
}

func TestQueuedReauthorizationBeforeWork(t *testing.T) {
	input := grantSourceInput()
	digest, err := queuedRequestDigest("request")
	require.NoError(t, err)
	binding := dbgen.QueuedDelegatedAuthorization{JobID: 9, GrantID: 7, PrincipalID: "member:1", OrganizationID: "1", TargetID: "datasources:4", OperationScopeKey: DelegationScopeKey(input.Source, input.Operation), RequestDigest: digest}
	lookup := grantStep{"FindQueuedDelegatedAuthorization", binding}
	normalized := grantStep{"NormalizeQueuedDelegatedRequest", `"request"`}
	token := grantToken(input.Operation)
	facts := grantFacts(t, "datasources:update")
	failed := xerror.Wrapf("storage unavailable")
	for _, tc := range []struct {
		name  string
		input Input
		steps []grantStep
		want  error
	}{
		{"authorized", input, []grantStep{lookup, normalized, token, facts}, nil},
		{"lookup failed", input, []grantStep{{lookup.query, failed}}, failed},
		{"normalization failed", input, []grantStep{lookup, {normalized.query, failed}}, failed},
		{"scope changed", Input{Source: input.Source, OrgSlug: input.OrgSlug, Operation: "executePipeline"}, []grantStep{lookup, normalized}, ErrQueuedAuthorityLost},
		{"expired", input, []grantStep{lookup, normalized, {token.query, pgx.ErrNoRows}}, ErrQueuedAuthorityLost},
		{"resolution failed", input, []grantStep{lookup, normalized, token, {facts.query, failed}}, failed},
		{"permission revoked", input, []grantStep{lookup, normalized, token, grantFacts(t, "datasources:read")}, ErrQueuedAuthorityLost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			err := RunQueuedOperation(t.Context(), grantSequence(t, tc.steps...), 9, true, tc.input, "request", func(context.Context) error { calls++; return nil })
			if tc.want == nil {
				require.NoError(t, err)
				require.Equal(t, 1, calls)
				return
			}
			require.ErrorIs(t, err, tc.want)
			require.Zero(t, calls)
		})
	}
	t.Run("bound job cannot run as native", func(t *testing.T) {
		err := RunQueuedOperation(t.Context(), grantSequence(t, lookup), 9, false, input, "request", func(context.Context) error {
			t.Fatal("ran delegated job as native")
			return nil
		})
		require.ErrorIs(t, err, ErrQueuedDelegationDenied)
	})
	for _, change := range []string{"organization", "principal", "additional targets"} {
		t.Run(change, func(t *testing.T) {
			saved := binding
			switch change {
			case "organization":
				saved.OrganizationID = "2"
			case "principal":
				saved.PrincipalID = "member:2"
			case "additional targets":
				saved.AdditionalTargetsDigest = "required"
			}
			steps := []grantStep{{lookup.query, saved}, normalized, token}
			if change != "principal" {
				steps = append(steps, facts)
			}
			err := RunQueuedOperation(t.Context(), grantSequence(t, steps...), 9, true, input, "request", func(context.Context) error { t.Fatal("ran changed job"); return nil })
			require.ErrorIs(t, err, ErrQueuedAuthorityLost)
		})
	}
}

func TestQueuedBindingFailures(t *testing.T) {
	ctx := t.Context()
	failed := xerror.Wrapf("lookup failed")
	org := slug.Slug("tenant")
	input := Input{OrgSlug: &org, Source: SourceDelegatedUser, Operation: "executePipeline"}
	scope := DelegationScopeKey(input.Source, OperationPublishPipelineFTPArtifact)
	require.NotEmpty(t, scope)
	require.ErrorIs(t, CheckQueuedFTPArtifactConsent(ctx, nil, 9, input, "wrong"), ErrQueuedAuthorityLost)
	claim := DeletedProjectCleanupClaim{JobID: 9, Attempt: 1, AttemptedAt: time.Unix(100, 0)}
	cleanup := Input{Operation: OperationCleanupDeletedProjectRemoteFiles, Action: model.Delete, Resource: model.ResourceProjects, Target: model.AuthorizationTarget{Kind: "projects", Slug: "old", ProjectSlug: "old"}}
	request := model.ProjectGitCleanupArgs{Delegated: true, SourceID: 1, DataSourceSlug: "repo"}
	require.ErrorIs(t, CheckQueuedDeletedProjectCleanup(ctx, nil, DeletedProjectCleanupClaim{}, cleanup, request), ErrQueuedDelegationDenied)
	for _, tc := range []struct{ cause, lock, ftp error }{{pgx.ErrNoRows, ErrQueuedDelegationDenied, ErrQueuedAuthorityLost}, {failed, failed, failed}} {
		store := func() *grantStore { return grantSequence(t, grantStep{"FindQueuedDelegatedAuthorization", tc.cause}) }
		require.ErrorIs(t, LockQueuedPublicationOrigin(ctx, store(), 9), tc.lock)
		require.ErrorIs(t, CheckQueuedFTPArtifactConsent(ctx, store(), 9, input, scope), tc.ftp)
		require.ErrorIs(t, CheckQueuedDeletedProjectCleanup(ctx, store(), claim, cleanup, request), tc.lock)
	}
	binding := grantStep{"FindQueuedDelegatedAuthorization", dbgen.QueuedDelegatedAuthorization{GrantID: 7, OperationScopeKey: "different"}}
	require.ErrorIs(t, CheckQueuedFTPArtifactConsent(ctx, grantSequence(t, binding), 9, input, scope), ErrQueuedAuthorityLost)
	require.ErrorIs(t, LockQueuedPublicationOrigin(ctx, grantSequence(t, binding, grantStep{"LockMCPTenantGrantUse", pgx.ErrNoRows}), 9), ErrQueuedAuthorityLost)
}

func TestQueuedBatchAdmission(t *testing.T) {
	input := grantSourceInput()
	ctx := grantContext(t, input.Operation)
	jobs := []int64{9, 10}
	requests := []string{"first", "second"}
	failed := xerror.Wrapf("cannot resolve")
	for _, tc := range []struct {
		step grantStep
		want error
	}{
		{grantStep{"ResolveAuthorizationFacts", failed}, failed},
		{grantStep{"ResolveAuthorizationFacts", []byte("{}")}, ErrQueuedDelegationDenied},
		{grantFacts(t, "datasources:read"), ErrQueuedDelegationDenied},
	} {
		require.ErrorIs(t, SaveFreshQueuedDelegations(ctx, grantSequence(t, tc.step), jobs, input, requests), tc.want)
	}
	facts := grantFacts(t, "datasources:update")
	require.ErrorIs(t, SaveFreshQueuedDelegations(ctx, grantSequence(t, facts, grantStep{"SaveFreshQueuedDelegatedAuthorizations", "INSERT 0 1"}), jobs, input, requests), ErrQueuedDelegationDenied)
	var unsupported *json.UnsupportedTypeError
	require.ErrorAs(t, SaveFreshQueuedDelegations(ctx, grantSequence(t, facts), jobs, input, []chan int{nil, nil}), &unsupported)
	require.ErrorAs(t, SaveQueuedDelegation(ctx, grantSequence(t, facts), 9, input, make(chan int)), &unsupported)
}

func TestQueuedChildRequiresCurrentTargets(t *testing.T) {
	input := grantSourceInput()
	token := grantToken(input.Operation)
	facts := grantFacts(t, "datasources:update")
	failed := xerror.Wrapf("resolution failed")
	parent := QueuedChildAuthorization{}
	parent.binding.GrantID = 7
	parent.binding.PrincipalID = "member:1"
	parent.binding.OrganizationID = "1"
	parent.binding.TargetID = "datasources:4"
	secondary := input
	secondary.Action = model.Read
	for _, tc := range []struct {
		name  string
		steps []grantStep
		want  error
	}{
		{"expired credential", []grantStep{{token.query, pgx.ErrNoRows}}, ErrQueuedAuthorityLost},
		{"primary unavailable", []grantStep{token, {facts.query, failed}}, failed},
		{"primary gone", []grantStep{token, {facts.query, []byte("{}")}}, ErrQueuedAuthorityLost},
		{"primary revoked", []grantStep{token, grantFacts(t, "datasources:read")}, ErrQueuedAuthorityLost},
		{"secondary unavailable", []grantStep{token, facts, {facts.query, failed}}, failed},
		{"secondary gone", []grantStep{token, facts, {facts.query, []byte("{}")}}, ErrQueuedAuthorityLost},
		{"secondary revoked", []grantStep{token, facts, facts}, ErrQueuedAuthorityLost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checked := parent
			checked.tx = grantSequence(t, tc.steps...)
			ctx := context.WithValue(t.Context(), authorizedQueueParentKey{}, checked)
			child, err := PrepareQueuedChildAuthorization(ctx, input, secondary)
			require.ErrorIs(t, err, tc.want)
			require.Empty(t, child)
		})
	}
}

func TestQueuedProposalRenewalMatchesCredential(t *testing.T) {
	proposal := model.PipelineProposalAuthorityPayload{AuthoritySource: model.PipelineProposalAuthoritySourceGitLabOAuth, GitCredentialSlug: "repo", GitCredentialRevision: "first"}
	saved := proposal
	saved.GitCredentialRevision = "second"
	for _, version := range []string{"repo", "repo/", "other/second"} {
		require.False(t, MatchesProposalAuthority(WithGitLabProposalVersion(t.Context(), version), proposal, proposal))
	}
	require.True(t, MatchesProposalAuthority(WithGitLabProposalVersion(t.Context(), "repo/second"), saved, proposal))
}

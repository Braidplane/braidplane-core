package authorization

import (
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

func TestStandingProofOriginLocks(t *testing.T) {
	ctx := t.Context()
	failed := xerror.Wrapf("lock failed")
	target := grantStep{"LockStandingProofMappingTarget", 4}
	origin := grantStep{"LockStandingProofMappingOrigin", 6}
	mapping := grantStep{"FindStandingProofMappingAuthority", pgx.ErrNoRows}
	for _, tc := range []struct {
		name  string
		steps []grantStep
		want  error
	}{
		{"source removed", []grantStep{{target.query, pgx.ErrNoRows}}, ErrQueuedAuthorityLost},
		{"source unavailable", []grantStep{{target.query, failed}}, failed},
		{"origin removed", []grantStep{target, {origin.query, pgx.ErrNoRows}}, ErrQueuedAuthorityLost},
		{"origin unavailable", []grantStep{target, {origin.query, failed}}, failed},
		{"expired after lock", []grantStep{target, origin, mapping}, ErrQueuedAuthorityLost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.ErrorIs(t, LockStandingProofMapping(ctx, grantSequence(t, tc.steps...), "tenant", "repo", 6), tc.want)
		})
	}
}

func TestStandingProofPublicationScope(t *testing.T) {
	failed := xerror.Wrapf("read failed")
	lookup := "FindStandingProofMappingAuthority"
	row := dbgen.FindStandingProofMappingAuthorityRow{DataSourceSlug: "repo", DataSourceID: 4, PrincipalID: "member:1", UserSlug: "reader", ProofChecksEnabled: true, OperationScopeKey: DelegationScopeKey(SourceDelegatedUser, OperationEnableDataSourceProof)}
	stale := row
	stale.OperationScopeKey = "obsolete"
	publish := row
	publish.OperationScopeKeys = []string{DelegationScopeKey(SourceDelegatedUser, OperationPublishStandingProofChecks)}
	for _, tc := range []struct {
		name  string
		steps []grantStep
		want  error
	}{
		{"lookup failure", []grantStep{{lookup, failed}}, failed},
		{"old activation scope", []grantStep{{lookup, stale}}, ErrQueuedAuthorityLost},
		{"activation alone", []grantStep{{lookup, row}}, ErrQueuedAuthorityLost},
		{"policy unavailable", []grantStep{{lookup, publish}, {"ResolveAuthorizationFacts", failed}}, failed},
		{"source no longer visible", []grantStep{{lookup, publish}, {"ResolveAuthorizationFacts", []byte("{}")}}, ErrQueuedAuthorityLost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := CheckStandingProofPublication(t.Context(), grantSequence(t, tc.steps...), "tenant", 6)
			require.ErrorIs(t, err, tc.want)
			require.Empty(t, p)
		})
	}
}

func TestStandingProofGrantAtSave(t *testing.T) {
	ctx := grantContext(t, OperationEnableDataSourceProof, OperationPublishStandingProofChecks)
	failed := xerror.Wrapf("store failed")
	facts := grantFacts(t, "datasources:update")
	token := grantToken(OperationEnableDataSourceProof)
	lock := grantStep{"LockMCPTenantGrantUse", int64(7)}
	save := "SaveStandingProofMappingAuthority"
	for _, tc := range []struct {
		name  string
		steps []grantStep
		want  error
	}{
		{"resolution unavailable", []grantStep{{facts.query, failed}}, failed},
		{"membership gone", []grantStep{{facts.query, []byte("{}")}}, ErrQueuedAuthorityLost},
		{"token expired", []grantStep{facts, {token.query, pgx.ErrNoRows}}, ErrQueuedAuthorityLost},
		{"grant gone", []grantStep{facts, token, {lock.query, pgx.ErrNoRows}}, ErrQueuedAuthorityLost},
		{"lock failed", []grantStep{facts, token, {lock.query, failed}}, failed},
		{"save failed", []grantStep{facts, token, lock, {save, failed}}, failed},
		{"mapping changed", []grantStep{facts, token, lock, {save, "INSERT 0 0"}}, ErrQueuedDelegationDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.ErrorIs(t, SaveStandingProofMapping(ctx, grantSequence(t, tc.steps...), "tenant", "repo", 6), tc.want)
		})
	}
	for _, tc := range []struct{ cause, want error }{{failed, failed}, {pgx.ErrNoRows, ErrQueuedAuthorityLost}} {
		db := grantSequence(t, facts, token, grantStep{lock.query, tc.cause})
		require.ErrorIs(t, CheckStandingProofPublicationConsent(ctx, db, "tenant", "repo"), tc.want)
	}
	require.ErrorIs(t, CheckStandingProofPublicationConsent(ctx, nil, "other", "repo"), ErrQueuedDelegationDenied)
	ids, err := SameStandingProofMappings(ctx, nil, "other", "repo")
	require.ErrorIs(t, err, ErrQueuedDelegationDenied)
	require.Nil(t, ids)
	ids, err = SameStandingProofMappings(ctx, grantSequence(t, facts, token, lock, grantStep{"FindSameStandingProofMappings", failed}), "tenant", "repo")
	require.ErrorIs(t, err, failed)
	require.Nil(t, ids)
}

func TestStandingProofWebhookRequiresLiveReadAndConsent(t *testing.T) {
	ctx := grantContext(t, OperationEnableDataSourceProof, OperationSetupGitLabProofWebhook)
	input := grantSourceInput()
	token := grantToken(input.Operation)
	facts := grantFacts(t, "datasources:update", "datasources:read")
	for _, steps := range [][]grantStep{
		{grantFacts(t, "datasources:read")},
		{facts, token, grantFacts(t, "datasources:update")},
		{facts, token, facts, token, token},
	} {
		binding, err := DelegatedGitLabProofWebhookBinding(ctx, grantSequence(t, steps...), input)
		require.ErrorIs(t, err, ErrQueuedAuthorityLost)
		require.Empty(t, binding)
	}
}

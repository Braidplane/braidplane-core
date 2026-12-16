package e2e

import (
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/postgres/postgrescapture"
)

func TestPostgresCapturePollRequest(t *testing.T) {
	pool, _, owner, other := seedCapture(t)
	ctx := t.Context()
	org := owner.OrganizationID
	var tenant string
	var revision time.Time
	require.NoError(t, pool.QueryRow(ctx, "SELECT slug FROM organizations WHERE id=$1", org).Scan(&tenant))
	require.NoError(t, pool.QueryRow(ctx, `WITH c AS (
 INSERT INTO credentials(organization_id,slug,kind,credential_type,status,encrypted_payload)
 VALUES($1,'reader','static_secret','postgres','active','\x01') RETURNING id,updated_at)
 UPDATE data_sources SET credential_id=c.id FROM c WHERE data_sources.id=$2 RETURNING c.updated_at`, org, owner.DataSourceID).Scan(&revision))
	gen, err := postgrescapture.Enroll(ctx, pool, owner)
	require.NoError(t, err)
	poll := executionrequests.PostgresPoll{Generation: gen, SourceDigest: owner.Digest}
	repo := executionrequests.New()
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	role := pgx.Identifier{fmt.Sprintf("poll_worker_%d", time.Now().UnixNano())}.Sanitize()
	_, err = tx.Exec(ctx, "CREATE ROLE "+role+"; GRANT EXECUTE ON FUNCTION public.check_postgres_capture_poll(uuid,uuid,uuid,uuid,text,text,jsonb,text,timestamptz,bytea), public.claim_next_execution_request(boolean) TO "+role)
	require.NoError(t, err)
	deadline := time.Now().Add(time.Minute)
	id := uuid.New()
	require.NoError(t, repo.Create(ctx, tx, executionrequests.Request{ID: id, OrganizationSlug: tenant, DataSourceSlug: "source", Kind: "postgres_capture_poll", RequestCiphertext: []byte("synthetic"), DeadlineAt: deadline, QueueDeadlineAt: &deadline, ConcurrencyLimit: 1, QueueCapacity: 1}, deadline.Add(time.Hour)))
	bind := func(orgID int32, want bool) {
		t.Helper()
		ok, err := repo.BindPostgresPoll(ctx, tx, id, orgID, poll)
		require.NoError(t, err)
		require.Equal(t, want, ok)
	}
	bind(org, false) // No snapshot.
	claim := func() postgrescapture.ClaimKey {
		t.Helper()
		token, err := postgrescapture.Claim(ctx, tx, owner, gen)
		require.NoError(t, err)
		return postgrescapture.ClaimKey{Generation: gen, OrganizationID: org, Token: token}
	}
	key := claim()
	require.NoError(t, postgrescapture.Save(ctx, tx, key, 0, postgrescapture.Checkpoint{End: 10, Ciphertext: make([]byte, 40)}))
	bind(org, false) // Another reader still owns the batch.
	require.NoError(t, postgrescapture.Release(ctx, tx, org, gen, key.Token))
	bind(other, false)
	bind(org, true)
	bind(org, false) // A request can only be bound once.
	exec := func(sql string) {
		t.Helper()
		_, err := tx.Exec(ctx, sql)
		require.NoError(t, err)
	}
	exec("SET LOCAL ROLE " + role)
	req, ok, err := repo.ClaimNext(ctx, tx)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, id, req.ID)
	require.Equal(t, "postgres_capture_poll", req.Kind)
	name := "reader"
	a := executionrequests.DispatchAuthority{RequestID: id, ClaimToken: req.ClaimToken, Organization: tenant, DataSource: "source", Type: "postgres", ReadOnly: true, Config: []byte("{}"), CredentialSlug: &name, CredentialUpdatedAt: &revision}
	check := func(want bool, reader *[16]byte) {
		t.Helper()
		ok, err := repo.CheckPostgresPoll(ctx, tx, a, poll, reader)
		require.NoError(t, err)
		require.Equal(t, want, ok)
	}
	check(true, nil)
	for _, mutation := range []string{
		"UPDATE execution_requests SET cancel_requested_at=now()",
		"UPDATE execution_requests SET lease_expires_at=now()",
		"UPDATE data_sources SET is_active=false",
		"UPDATE data_sources SET config='{\"host\":\"replacement\"}'",
		"UPDATE credentials SET updated_at=updated_at+interval '1 second' WHERE slug='reader'",
		"DELETE FROM data_source_bindings",
	} {
		exec("RESET ROLE")
		exec("SAVEPOINT change")
		exec(mutation)
		exec("SET LOCAL ROLE " + role)
		check(false, nil)
		exec("ROLLBACK TO change")
		exec("RELEASE change")
		exec("SET LOCAL ROLE " + role)
		check(true, nil)
	}
	check(false, &key.Token)
	poll.Generation[0] ^= 1
	check(false, nil)
	poll.Generation = gen
	poll.SourceDigest[0] ^= 1
	check(false, nil)
	poll.SourceDigest = owner.Digest
	a.ClaimToken = uuid.New()
	check(false, nil)
	a.ClaimToken = req.ClaimToken
	exec("RESET ROLE")
	key = claim()
	exec("SET LOCAL ROLE " + role)
	check(false, nil)
	check(true, &key.Token)
	exec("RESET ROLE")
	require.NoError(t, postgrescapture.Save(ctx, tx, key, 10, postgrescapture.Checkpoint{End: 20, Ciphertext: make([]byte, 40)}))
	exec("SET LOCAL ROLE " + role)
	check(false, &key.Token)
	exec("RESET ROLE")
	require.NoError(t, postgrescapture.Release(ctx, tx, org, gen, key.Token))
	exec("SET LOCAL ROLE " + role)
	check(false, nil)
	exec("RESET ROLE")
	_, err = tx.Exec(ctx, "DELETE FROM execution_requests WHERE id=$1", id)
	require.NoError(t, err)
	var remaining int
	require.NoError(t, tx.QueryRow(ctx, "SELECT count(*) FROM postgres_capture_polls WHERE request_id=$1", id).Scan(&remaining))
	require.Zero(t, remaining)
	key = claim()
	saved, err := postgrescapture.Read(ctx, tx, key)
	require.NoError(t, err)
	require.Equal(t, uint64(20), saved.End)
}

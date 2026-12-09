package e2e

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres/executionrequests"
)

func TestReviewedBackendJobsRequireCurrentWorkerClaim(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	ctx := t.Context()
	pool := executionClaimPool(t)
	repo := executionrequests.New()
	_, err := pool.Exec(ctx, "INSERT INTO organizations(slug,name) VALUES ('backend-worker-claims','Backend worker claims')")
	require.NoError(t, err)
	for _, kind := range []string{"reviewed_backend_template_bootstrap", "reviewed_backend_template_snapshot", "reviewed_backend_template_cleanup"} {
		t.Run(kind, func(t *testing.T) {
			id := uuid.New()
			deadline := time.Now().Add(time.Minute)
			require.NoError(t, repo.Create(ctx, pool, executionrequests.Request{
				ID: id, OrganizationSlug: "backend-worker-claims", Kind: kind,
				RequestCiphertext: []byte("synthetic-envelope"), DeadlineAt: deadline,
			}, deadline.Add(time.Hour)))
			var count int
			for _, query := range []string{
				"SELECT count(*) FROM public.claim_execution_request($1)",
				"SELECT count(*) FROM public.claim_execution_request($1,true)",
			} {
				require.NoError(t, pool.QueryRow(ctx, query, id).Scan(&count))
				require.Zero(t, count)
			}
			for _, query := range []string{
				"SELECT count(*) FROM public.claim_next_execution_request()",
				"SELECT count(*) FROM public.claim_next_execution_request(true)",
			} {
				require.NoError(t, pool.QueryRow(ctx, query).Scan(&count))
				require.Zero(t, count)
			}

			_, claimed, err := repo.Claim(ctx, pool, id)
			require.NoError(t, err)
			require.False(t, claimed)
			_, claimed, err = repo.ClaimNext(ctx, pool)
			require.NoError(t, err)
			require.False(t, claimed)

			var claimedID, claimToken uuid.UUID
			if kind == "reviewed_backend_template_snapshot" {
				err = pool.QueryRow(ctx, "SELECT id,claim_token FROM public.claim_next_execution_request(true,true)").Scan(&claimedID, &claimToken)
			} else {
				err = pool.QueryRow(ctx, "SELECT id,claim_token FROM public.claim_execution_request($1,true,true)", id).Scan(&claimedID, &claimToken)
			}
			require.NoError(t, err)
			require.Equal(t, id, claimedID)
			require.NoError(t, repo.Complete(ctx, pool, id, claimToken, []byte("synthetic-result"), true))
		})
	}
}

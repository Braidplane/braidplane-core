package e2e

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/filestream"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres"
	requestrepo "github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/postgres/retainedfiles"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/filetransfersvc"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func expireFileInputs(ctx context.Context, txm postgres.TransactionManager) error {
	return txm.RunInTx(ctx, func(ctx context.Context, db postgres.DBTX) error {
		cutoff, err := requestrepo.New().LockExpired(ctx, db)
		if err != nil {
			return err
		}
		_, err = requestrepo.New().DeleteExpired(ctx, db, cutoff)
		return err
	})
}

func checkCheckpointExpiryRace(t *testing.T, parent context.Context, pool *pgxpool.Pool, txm postgres.TransactionManager, runs pipelinerun.RunStore, org, project, environment slug.Slug) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 15*time.Second)
	defer cancel()
	checkpoint, err := runs.GetCheckpoint(ctx, org, project, environment, "sql-transfer")
	require.NoError(t, err)
	content, ok := checkpoint.Results["read"].Payload()
	require.True(t, ok)
	require.NotNil(t, content.FileReference)
	source := content.FileReference.ID
	_, err = pool.Exec(ctx, `DELETE FROM pipeline_checkpoint_files WHERE request_id=$1`, source)
	require.NoError(t, err)
	var expires time.Time
	require.NoError(t, pool.QueryRow(ctx, `WITH updated AS (UPDATE execution_requests SET expires_at=clock_timestamp()+interval '2 seconds' WHERE id=$1 RETURNING expires_at) UPDATE retained_file_streams SET expires_at=(SELECT expires_at FROM updated) WHERE request_id=$1 RETURNING expires_at`, source).Scan(&expires))
	ready, release := make(chan struct{}), make(chan struct{})
	pinned := make(chan error, 1)
	go func() {
		pinned <- txm.RunInTx(ctx, func(ctx context.Context, _ postgres.DBTX) error {
			if err := runs.SaveCheckpoint(ctx, org, project, environment, "sql-transfer", *checkpoint); err != nil {
				return err
			}
			close(ready)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	select {
	case <-ready:
	case err := <-pinned:
		t.Fatalf("pin failed before expiry: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	timer := time.NewTimer(time.Until(expires) + 20*time.Millisecond)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	connection, err := pool.Acquire(ctx)
	require.NoError(t, err)
	defer connection.Release()
	var expiryPID int
	require.NoError(t, connection.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&expiryPID))
	expired := make(chan error, 1)
	go func() {
		tx, err := connection.Begin(ctx)
		if err != nil {
			expired <- err
			return
		}
		defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
		cutoff, err := requestrepo.New().LockExpired(ctx, tx)
		if err == nil {
			_, err = requestrepo.New().DeleteExpired(ctx, tx, cutoff)
		}
		if err == nil {
			err = tx.Commit(ctx)
		}
		expired <- err
	}()
	require.Eventually(t, func() bool {
		var waiting bool
		err := pool.QueryRow(ctx, `SELECT COALESCE(wait_event_type='Lock',false) FROM pg_stat_activity WHERE pid=$1`, expiryPID).Scan(&waiting)
		return err == nil && waiting
	}, 5*time.Second, 10*time.Millisecond, "maintenance must overlap the uncommitted pin")
	close(release)
	require.NoError(t, <-pinned)
	require.NoError(t, <-expired)
	var scrubbed bool
	require.NoError(t, pool.QueryRow(ctx, `SELECT state='succeeded' AND cancel_requested_at IS NULL
		AND octet_length(request_ciphertext)=0 AND result_ciphertext IS NULL
		FROM execution_requests WHERE id=$1`, source).Scan(&scrubbed))
	require.True(t, scrubbed)
	var files, requests int
	require.NoError(t, pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM retained_file_streams WHERE request_id=$1),(SELECT count(*) FROM execution_requests WHERE id=$1)`, source).Scan(&files, &requests))
	require.Equal(t, 1, files, "a pin committed across expiry must preserve its stream")
	require.Equal(t, 1, requests, "request expiry must not cascade through a committed pin")
	restored, err := runs.GetCheckpoint(ctx, org, project, environment, "sql-transfer")
	require.NoError(t, err)
	restoredContent, _ := restored.Results["read"].Payload()
	require.Equal(t, content.FileReference, restoredContent.FileReference)
}

func checkCheckpointRetentionPolicy(t *testing.T, ctx context.Context, pool *pgxpool.Pool, txm postgres.TransactionManager, cipher crypto.AES256, runs pipelinerun.RunStore, org, project, environment slug.Slug) {
	t.Helper()
	checkpoint, err := runs.GetCheckpoint(ctx, org, project, environment, "sql-transfer")
	require.NoError(t, err)
	content, _ := checkpoint.Results["read"].Payload()
	require.NotNil(t, content.FileReference)
	source := content.FileReference.ID
	_, err = pool.Exec(ctx, `UPDATE pipeline_checkpoint SET created_at=clock_timestamp()-interval '10 days' WHERE id IN (SELECT checkpoint_id FROM pipeline_checkpoint_files WHERE request_id=$1)`, source)
	require.NoError(t, err)
	defer func() {
		_, err := pool.Exec(context.WithoutCancel(ctx), `UPDATE organizations SET settings=settings-'retention' WHERE slug=$1`, org)
		require.NoError(t, err)
		_, err = pool.Exec(context.WithoutCancel(ctx), `UPDATE pipeline_checkpoint SET created_at=clock_timestamp() WHERE id IN (SELECT checkpoint_id FROM pipeline_checkpoint_files WHERE request_id=$1)`, source)
		require.NoError(t, err)
	}()
	for _, days := range []int{30, 3, 30} {
		_, err = pool.Exec(ctx, `UPDATE organizations SET settings=jsonb_set(settings,'{retention}',jsonb_build_object('replay_checkpoint_retention_days',$2::integer)) WHERE slug=$1`, org, days)
		require.NoError(t, err)
		restored, err := runs.GetCheckpoint(ctx, org, project, environment, "sql-transfer")
		require.NoError(t, err)
		payload, _ := restored.Results["read"].Payload()
		if days == 3 {
			require.Nil(t, payload.FileReference)
		} else {
			require.Equal(t, content.FileReference, payload.FileReference)
		}
	}
	require.NoError(t, expireFileInputs(ctx, txm))
	requests := requestrepo.New()
	id := uuid.New()
	// Claim the synthetic reader before the broker pollers can see it.
	var reader requestrepo.Request
	require.NoError(t, txm.RunInTx(ctx, func(ctx context.Context, db postgres.DBTX) error {
		if err := requests.Create(ctx, db, requestrepo.Request{ID: id, OrganizationSlug: org.String(), Kind: "prepare_s3_write", RequestCiphertext: []byte("synthetic policy reader"), DeadlineAt: time.Now().Add(30 * time.Minute)}, time.Now().Add(time.Hour)); err != nil {
			return err
		}
		var claimed bool
		var err error
		reader, claimed, err = requests.Claim(ctx, db, id)
		if err != nil {
			return err
		}
		require.True(t, claimed)
		return nil
	}))
	defer func() {
		_, err := pool.Exec(context.WithoutCancel(ctx), `DELETE FROM execution_requests WHERE id=$1`, id)
		require.NoError(t, err)
	}()
	claim := filestream.Claim{RequestID: id, ClaimToken: reader.ClaimToken, Organization: org}
	files := retainedfiles.New()
	sourceID, err := uuid.FromString(source)
	require.NoError(t, err)
	manifest, err := files.Read(ctx, pool, claim, sourceID)
	require.NoError(t, err)
	require.Equal(t, content.FileReference.SizeBytes, manifest.SizeBytes)
	store, err := filetransfersvc.NewRetainedStore(txm, cipher, files, claim, time.Now().Add(time.Hour))
	require.NoError(t, err)
	stream, err := store.Open(ctx, *content.FileReference, manifest.SizeBytes)
	require.NoError(t, err)
	// Large qualification files can take longer to read than a single lease.
	func() {
		defer func() { require.NoError(t, stream.Close()) }()
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		buf := make([]byte, 32*1024)
		var total int64
		for {
			select {
			case <-ticker.C:
				cancelled, err := requests.Heartbeat(ctx, pool, id, reader.ClaimToken)
				require.NoError(t, err)
				require.False(t, cancelled)
			default:
			}
			n, err := stream.Read(buf)
			total += int64(n)
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
		}
		require.Equal(t, manifest.SizeBytes, total)
	}()
	_, err = pool.Exec(ctx, `UPDATE organizations SET settings=jsonb_set(settings,'{retention}',jsonb_build_object('replay_checkpoint_retention_days',3)) WHERE slug=$1`, org)
	require.NoError(t, err)
	_, err = files.Read(ctx, pool, claim, sourceID)
	require.ErrorIs(t, err, filestream.ErrUnavailable)
	_, err = files.ReadChunk(ctx, pool, claim, sourceID, 0)
	require.ErrorIs(t, err, filestream.ErrUnavailable)
	require.NoError(t, expireFileInputs(ctx, txm))
	var remaining int
	require.NoError(t, pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM execution_requests WHERE id=$1)
		+ (SELECT count(*) FROM retained_file_streams WHERE request_id=$1)
		+ (SELECT count(*) FROM retained_file_chunks WHERE request_id=$1)
		+ (SELECT count(*) FROM pipeline_checkpoint_files WHERE request_id=$1)`, source).Scan(&remaining))
	require.Zero(t, remaining)
}

func checkFileMaintenance(t *testing.T, ctx context.Context, pool *pgxpool.Pool, txm postgres.TransactionManager, worker *executionbroker.Broker, org, other slug.Slug) {
	t.Helper()
	exec := func(query string, args ...any) {
		t.Helper()
		tag, err := pool.Exec(ctx, query, args...)
		require.NoError(t, err)
		require.Positive(t, tag.RowsAffected())
	}
	var checkpoint int64
	require.NoError(t, pool.QueryRow(ctx, `SELECT pin.checkpoint_id FROM pipeline_checkpoint_files pin
		JOIN execution_requests r ON r.id=pin.request_id JOIN organizations o ON o.id=r.organization_id
		JOIN pipeline_checkpoint c ON c.id=pin.checkpoint_id WHERE c.run_slug='sql-transfer' AND o.slug=$1`, org).Scan(&checkpoint))
	id := uuid.New()
	exec(`INSERT INTO execution_requests(id,organization_id,kind,state,request_ciphertext,result_ciphertext,deadline_at,expires_at)
		SELECT $1,id,'query','succeeded','opaque','opaque',now()-interval '16 minutes',now()-interval '1 minute'
		FROM organizations WHERE slug=$2`, id, org)
	exec(`INSERT INTO retained_file_streams(request_id,organization_id,max_bytes,size_bytes,chunk_count,sealed,expires_at)
		SELECT id,organization_id,10,1,1,true,expires_at FROM execution_requests WHERE id=$1`, id)
	exec(`INSERT INTO retained_file_chunks VALUES ($1,0,repeat('x',32)::bytea)`, id)
	exec(`INSERT INTO pipeline_checkpoint_files(checkpoint_id,step_slug,request_id)
		SELECT c.id,'synthetic',$2 FROM pipeline_checkpoint c
		WHERE c.project_environment_id=(SELECT project_environment_id FROM pipeline_checkpoint WHERE id=$1)
		AND c.run_slug IN ('file-transfer','sql-transfer')`, checkpoint, id)
	var pins int
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM pipeline_checkpoint_files WHERE request_id=$1`, id).Scan(&pins))
	require.Equal(t, 2, pins)
	control := uuid.New()
	exec(`INSERT INTO execution_requests(id,organization_id,kind,state,request_ciphertext,result_ciphertext,deadline_at,expires_at)
		SELECT $1,id,'query','succeeded','opaque','opaque',now(),now() FROM organizations WHERE slug=$2`, control, other)
	repo := requestrepo.New()
	found, err := repo.Find(ctx, pool, id, org.String())
	require.NoError(t, err)
	polled, err := repo.PollResponse(ctx, pool, id, org.String())
	require.NoError(t, err)
	delivery, ok, err := repo.FindForDelivery(ctx, pool, id)
	require.NoError(t, err)
	require.True(t, ok)
	for _, row := range []requestrepo.Request{found, polled, delivery.Request} {
		require.Equal(t, requestrepo.StateSucceeded, row.State)
		require.Empty(t, row.RequestCiphertext)
		require.Empty(t, row.ResultCiphertext)
	}
	sweep, cancel := context.WithCancel(ctx)
	defer cancel()
	worker.StartMaintenance(sweep)
	require.Eventually(t, func() bool {
		var done bool
		err := pool.QueryRow(ctx, `SELECT octet_length(request_ciphertext)=0 AND result_ciphertext IS NULL
			AND cancel_requested_at IS NULL AND NOT EXISTS (SELECT 1 FROM execution_requests WHERE id=$2)
			FROM execution_requests WHERE id=$1`, id, control).Scan(&done)
		return err == nil && done
	}, 5*time.Second, 10*time.Millisecond)
	cancel()
	check := func(expected int) {
		t.Helper()
		require.NoError(t, expireFileInputs(ctx, txm))
		var count int
		require.NoError(t, pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM execution_requests WHERE id=$1)
			+ (SELECT count(*) FROM retained_file_streams WHERE request_id=$1)
			+ (SELECT count(*) FROM retained_file_chunks WHERE request_id=$1)`, id).Scan(&count))
		require.Equal(t, expected, count)
	}
	exec(`DELETE FROM pipeline_checkpoint WHERE id IN
		(SELECT checkpoint_id FROM pipeline_checkpoint_files WHERE request_id=$1) AND run_slug='file-transfer'`, id)
	check(3)
	exec(`UPDATE retained_file_streams SET expires_at=now()+interval '1 hour' WHERE request_id=$1`, id)
	exec(`DELETE FROM pipeline_checkpoint_files WHERE request_id=$1`, id)
	check(3)
	exec(`UPDATE retained_file_streams SET expires_at=now() WHERE request_id=$1`, id)
	check(0)
}

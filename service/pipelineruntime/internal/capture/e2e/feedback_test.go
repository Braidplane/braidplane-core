package e2e

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	adapter "github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/depsports"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/postgrescapture"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime/internal/capture"
)

// The logical slot and Core's encrypted checkpoint live on separate servers.
// A completed save can still roll back with the enclosing run transaction.
func TestFeedbackAfterCommit(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL servers")
	}
	ctx := providercall.WithCheck(transportsecurity.WithPlaintext(t.Context()), func(context.Context) error { return nil })
	pool := e2edb.OpenIsolatedPostgresPool(t, "capture checkpoint")
	txm := postgres.NewTransactionManager(pool)
	store, owner, _, _ := seedReader(t, pool, txm)
	run := boundRun(t, pool, owner)
	port := depsports.PostgresConnectorPort()
	admin, err := pgx.Connect(ctx, fmt.Sprintf("host=127.0.0.1 port=%d dbname=braidplane user=postgres password=postgres sslmode=disable", port))
	require.NoError(t, err)
	defer func() { require.NoError(t, admin.Close(ctx)) }()
	cfg := adapter.Config{Host: "127.0.0.1", Port: port, Database: "braidplane", User: "feedback_reader", Password: rand.Text(), SSLMode: "disable", AllowPrivateHosts: true}
	_, err = admin.Exec(ctx, `CREATE SCHEMA feedback;
 CREATE TABLE feedback.orders(id int PRIMARY KEY);
 ALTER TABLE feedback.orders REPLICA IDENTITY FULL;
 INSERT INTO feedback.orders VALUES(1);
 CREATE PUBLICATION feedback_pub FOR TABLE feedback.orders;
 CREATE ROLE feedback_reader LOGIN REPLICATION PASSWORD '`+cfg.Password+`';
 GRANT USAGE ON SCHEMA feedback TO feedback_reader;
 GRANT SELECT ON feedback.orders TO feedback_reader`)
	require.NoError(t, err)
	setup := adapter.CaptureSetup{Schema: "feedback", Table: "orders", Slot: "feedback_slot", Publication: "feedback_pub"}
	const recoverySlot = "feedback_recovery"
	defer func() {
		_, err := admin.Exec(ctx, "DROP PUBLICATION feedback_pub; DROP SCHEMA feedback CASCADE; DROP ROLE feedback_reader")
		require.NoError(t, err)
	}()
	// Either setup can fail after slot creation. A failed replacement can
	// also leave the original name absent.
	defer func() {
		slots := []string{setup.Slot, recoverySlot}
		require.Eventually(t, func() bool {
			var idle bool
			err := admin.QueryRow(ctx, "SELECT NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name::text = ANY($1) AND active)", slots).Scan(&idle)
			return err == nil && idle
		}, 5*time.Second, 20*time.Millisecond)
		_, err := admin.Exec(ctx, "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name::text = ANY($1)", slots)
		require.NoError(t, err)
	}()
	manager, err := connector.NewManager(connector.NewConnectorWithTracing(connector.NewConnectorWithTransportPolicy(connector.NewConnector, true)), connector.RuntimePoolSettings{})
	require.NoError(t, err)
	defer func() { require.NoError(t, manager.Close()) }()
	id := connector.RuntimeIdentity{OrganizationSlug: run.Org, DataSourceType: model.DataSourceTypePostgres}
	credentials, err := json.Marshal(map[string]string{"username": cfg.User, "password": cfg.Password})
	require.NoError(t, err)
	config, err := json.Marshal(map[string]any{
		"host": cfg.Host, "port": cfg.Port, "database": cfg.Database,
		"allow_private_hosts": true, "ssl_mode": "disable",
	})
	require.NoError(t, err)

	require.NoError(t, pool.QueryRow(ctx, "UPDATE data_sources SET slug='physical-source',config=$1 WHERE id=$2 RETURNING slug, config", config, owner.DataSourceID).Scan(&id.DataSourceSlug, &config))
	id.ConfigVersion = fmt.Sprintf("%x", sha256.Sum256(config))
	var updated time.Time
	require.NoError(t, pool.QueryRow(ctx, "SELECT updated_at FROM credentials WHERE organization_id=$1 AND slug='secret'", owner.OrganizationID).Scan(&updated))
	id.CredentialVersion = credentialssvc.RuntimeCredentialVersion("secret", updated)
	_, err = pool.Exec(ctx, `INSERT INTO data_sources(organization_id,credential_id,slug,name,type,config,is_active)
 SELECT organization_id,credential_id,'source','Other',type,config,true FROM data_sources WHERE id=$1`, owner.DataSourceID)
	require.NoError(t, err)

	source, err := manager.PreviewPostgresCapture(ctx, id, config, credentials, setup, types.ExecutionLimits{})
	require.NoError(t, err)
	owner.SystemID, owner.SlotName, owner.Digest = source.SystemID, source.Slot, source.Digest
	approved, err := store.ReviewSetup(ctx, run, id, source, types.ExecutionLimits{})
	require.NoError(t, err)
	require.Equal(t, capture.Assignment{Owner: owner, Run: run, Source: source, Identity: id}, approved)
	confirmedDigest := approved.SetupReviewDigest()
	require.NotEmpty(t, confirmedDigest)
	t.Run("withhold a stale or unauthorized review", func(t *testing.T) {
		stale := id
		stale.CredentialVersion = "earlier"
		got, err := store.ReviewSetup(ctx, run, stale, source, types.ExecutionLimits{})
		require.ErrorIs(t, err, postgrescapture.ErrOwnership)
		require.Zero(t, got)
		checks := 0
		revoked := providercall.WithCheck(ctx, func(context.Context) error {
			checks++
			if checks > 1 {
				return context.Canceled
			}
			return nil
		})
		got, err = store.ReviewSetup(revoked, run, id, source, types.ExecutionLimits{})
		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, got)
	})
	t.Run("check setup binding before opening the connector", func(t *testing.T) {
		var otherID int64
		require.NoError(t, pool.QueryRow(ctx, "SELECT id FROM data_sources WHERE organization_id=$1 AND slug='source'", owner.OrganizationID).Scan(&otherID))
		calls := 0
		probe, err := connector.NewManager(func(context.Context, model.DataSourceType, []byte, []byte) (connector.Connector, error) {
			calls++
			return nil, context.Canceled
		}, connector.RuntimePoolSettings{})
		require.NoError(t, err)
		defer func() { require.NoError(t, probe.Close()) }()
		for _, change := range []func(*capture.Assignment){
			func(p *capture.Assignment) { p.Run.Slug = "another-run" },
			func(p *capture.Assignment) { p.Identity.ConfigVersion = "another-endpoint" },
			func(p *capture.Assignment) { p.Identity.CredentialVersion = "another-login" },
			func(p *capture.Assignment) { p.Source.Publication = "another_publication" },
			func(p *capture.Assignment) { p.Source.Slot, p.Owner.SlotName = "another_slot", "another_slot" },
			func(p *capture.Assignment) { p.Limits.MaxResultRows = 1 },
			func(p *capture.Assignment) { p.Owner.DataSourceRefID++ },
		} {
			changed := approved
			change(&changed)
			_, _, err := store.StartPostgres(ctx, probe, changed, confirmedDigest, credentials)
			require.ErrorIs(t, err, capture.ErrSetupReview)
		}
		_, _, err = store.StartPostgres(ctx, probe, approved, "", credentials)
		require.ErrorIs(t, err, capture.ErrSetupReview)
		require.Zero(t, calls)

		// Even a matching digest cannot authorize an invalid binding.
		for _, change := range []func(*capture.Assignment){
			func(p *capture.Assignment) { p.Owner.OrganizationID++ },
			func(p *capture.Assignment) { p.Owner.ProjectEnvironmentID++ },
			func(p *capture.Assignment) { p.Owner.DataSourceRefID++ },
			func(p *capture.Assignment) {
				p.Identity.DataSourceSlug = run.Ref
				p.Owner.DataSourceID = otherID
			},
			func(p *capture.Assignment) { p.Run.Ref = "other" },
			func(p *capture.Assignment) { p.Run.Project = "second" },
			func(p *capture.Assignment) { p.Run.Environment = "other" },
			func(p *capture.Assignment) { p.Run.Pipeline = "pipeline-1" },
			func(p *capture.Assignment) { p.Run.Step = "other" },
			func(p *capture.Assignment) { p.Run.Slug = "" },
			func(p *capture.Assignment) { p.Run.Version++; p.Owner.PipelineVersionID++ },
		} {
			wrong := approved
			change(&wrong)
			_, _, err := store.StartPostgres(ctx, probe, wrong, wrong.SetupReviewDigest(), credentials)
			require.Zero(t, calls)
			require.ErrorIs(t, err, postgrescapture.ErrOwnership)
		}
		_, _, err = store.StartPostgres(ctx, probe, approved, confirmedDigest, credentials)
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, 1, calls)
	})
	t.Run("source changed since approval", func(t *testing.T) {
		stale := approved
		stale.Source.Digest[0] ^= 1
		stale.Owner.Digest = stale.Source.Digest
		rejected, d, err := store.StartPostgres(ctx, manager, stale, stale.SetupReviewDigest(), credentials)
		require.ErrorIs(t, err, postgrescapture.ErrOwnership)
		require.Zero(t, rejected)
		require.Nil(t, d)
		var reserved bool
		require.NoError(t, pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM postgres_capture_owners WHERE slot_name=$1)", setup.Slot).Scan(&reserved))
		require.False(t, reserved)
	})
	t.Run("read only setup", func(t *testing.T) {
		readOnly := approved
		readOnly.Limits.ReadOnly = true
		_, _, err := store.StartPostgres(ctx, manager, readOnly, readOnly.SetupReviewDigest(), credentials)
		require.ErrorIs(t, err, postgrescapture.ErrOwnership)
		_, err = pool.Exec(ctx, "UPDATE data_sources SET read_only=true WHERE id=$1", owner.DataSourceID)
		require.NoError(t, err)
		_, _, err = store.StartPostgres(ctx, manager, approved, confirmedDigest, credentials)
		require.ErrorIs(t, err, postgrescapture.ErrOwnership)
		_, err = pool.Exec(ctx, "UPDATE data_sources SET read_only=false WHERE id=$1", owner.DataSourceID)
		require.NoError(t, err)
	})
	t.Run("source disabled after reservation", func(t *testing.T) {
		changed := setup
		changed.Slot = "feedback_disabled"
		p := approved
		source, err := manager.PreviewPostgresCapture(ctx, id, config, credentials, changed, types.ExecutionLimits{})
		require.NoError(t, err)
		p.Source = source
		p.Owner.SlotName, p.Owner.Digest = source.Slot, source.Digest
		disabled := false
		attempt := providercall.WithCheck(ctx, func(child context.Context) error {
			if disabled {
				return nil
			}
			tag, err := pool.Exec(child, `UPDATE data_sources SET is_active=false WHERE id=$1
 AND EXISTS (SELECT 1 FROM postgres_capture_owners WHERE data_source_id=$1 AND slot_name=$2 AND claim_token IS NOT NULL)`, owner.DataSourceID, changed.Slot)
			disabled = tag.RowsAffected() == 1
			return err
		})
		rejected, d, err := store.StartPostgres(attempt, manager, p, p.SetupReviewDigest(), credentials)
		_, restoreErr := pool.Exec(ctx, "UPDATE data_sources SET is_active=true WHERE id=$1", owner.DataSourceID)
		require.NoError(t, restoreErr)
		require.True(t, disabled)
		require.ErrorIs(t, err, postgrescapture.ErrOwnership)
		require.Nil(t, d)
		require.Zero(t, rejected)
		var released, exists bool
		require.NoError(t, pool.QueryRow(ctx, "SELECT claim_token IS NULL FROM postgres_capture_owners WHERE slot_name=$1", changed.Slot).Scan(&released))
		require.True(t, released)
		require.NoError(t, admin.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name=$1)", changed.Slot).Scan(&exists))
		require.False(t, exists, "the source was already disabled before slot creation")
	})
	// Once a slot exists, an interrupted copy must release only the claim.
	for _, slot := range []string{"feedback_limited", "feedback_canceled"} {
		t.Run(slot, func(t *testing.T) {
			var err error
			failedSetup := setup
			failedSetup.Slot = slot
			limited := approved
			limited.Source, err = manager.PreviewPostgresCapture(ctx, id, config, credentials, failedSetup, types.ExecutionLimits{})
			require.NoError(t, err)
			limited.Owner.SlotName, limited.Owner.Digest = limited.Source.Slot, limited.Source.Digest

			attempt, cancel := context.WithCancel(ctx)
			defer cancel()
			var expected error = xerror.ExecutionResponseSizeExceeded()
			if slot == "feedback_canceled" {
				expected = context.Canceled
				attempt = providercall.WithCheck(attempt, func(context.Context) error {
					var exists bool
					if err := admin.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name=$1)", slot).Scan(&exists); err != nil {
						return err
					}
					if exists {
						cancel()
						return context.Canceled
					}
					return nil
				})
			} else {
				limited.Limits.MaxResponseBytes = 1
			}
			rejected, d, err := store.StartPostgres(attempt, manager, limited, limited.SetupReviewDigest(), credentials)
			require.ErrorIs(t, err, expected)
			if slot == "feedback_canceled" {
				require.ErrorIs(t, attempt.Err(), context.Canceled)
			}
			require.Nil(t, d)
			require.Zero(t, rejected)
			var abandoned bool
			require.NoError(t, pool.QueryRow(ctx, `SELECT o.claim_token IS NULL AND c.generation IS NULL
 FROM postgres_capture_owners o LEFT JOIN postgres_capture_checkpoints c USING (generation)
 WHERE o.slot_name=$1 AND o.organization_id=$2`, failedSetup.Slot, owner.OrganizationID).Scan(&abandoned))
			require.True(t, abandoned)
			require.Eventually(t, func() bool {
				var inactive bool
				return admin.QueryRow(ctx, "SELECT NOT active FROM pg_replication_slots WHERE slot_name=$1", slot).Scan(&inactive) == nil && inactive
			}, 5*time.Second, 20*time.Millisecond)
			_, err = admin.Exec(ctx, "SELECT pg_drop_replication_slot($1)", failedSetup.Slot)
			require.NoError(t, err)
			limited.Limits.MaxResponseBytes = 0
			_, _, err = store.StartPostgres(ctx, manager, limited, limited.SetupReviewDigest(), credentials)
			require.ErrorIs(t, err, postgrescapture.ErrOwnership)
		})
	}
	rows, first, err := store.StartPostgres(ctx, manager, approved, confirmedDigest, credentials)
	require.NoError(t, err)
	require.Equal(t, 1, rows.RowCount)
	sealed, err := first.Seal(ctx, approved, rows)
	require.NoError(t, err)

	_, err = pool.Exec(ctx, "UPDATE data_sources SET config='{}' WHERE id=$1", owner.DataSourceID)
	require.NoError(t, err)
	bad, err := store.Accept(ctx, approved, [16]byte{}, rows, sealed)
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)
	require.Nil(t, bad)
	_, err = pool.Exec(ctx, "UPDATE data_sources SET config=$1 WHERE id=$2", config, owner.DataSourceID)
	require.NoError(t, err)
	received, err := store.Accept(ctx, approved, [16]byte{}, rows, sealed)
	require.NoError(t, err)
	generation := received.Reader.Generation()
	initial := received.Batch
	require.NoError(t, txm.RunInTx(ctx, func(ctx context.Context, _ postgres.DBTX) error {
		return received.Reader.Complete(ctx, initial)
	}))
	confirmed := func(end uint64) {
		t.Helper()
		lsn := fmt.Sprintf("%X/%X", end>>32, end&0xffffffff)
		require.Eventually(t, func() bool {
			var ok bool
			err := admin.QueryRow(ctx, "SELECT NOT active AND confirmed_flush_lsn=$2::pg_lsn FROM pg_replication_slots WHERE slot_name=$1", setup.Slot, lsn).Scan(&ok)
			return err == nil && ok
		}, 5*time.Second, 20*time.Millisecond)
	}
	confirmed(initial.End)
	_, err = admin.Exec(ctx, "BEGIN; INSERT INTO feedback.orders VALUES(2); DELETE FROM feedback.orders WHERE id=1; COMMIT")
	require.NoError(t, err)
	request := capture.Poll{Assignment: approved, Generation: generation}
	for _, change := range []func(*capture.Poll){
		func(p *capture.Poll) { p.Identity.OrganizationSlug = "other" },
		func(p *capture.Poll) { p.Identity.DataSourceSlug = run.Ref },
		func(p *capture.Poll) { p.Identity.CredentialVersion = "old" },
		func(p *capture.Poll) { p.Identity.ConfigVersion = "outdated" },
		func(p *capture.Poll) { p.Source.Digest[0] ^= 1 },
		func(p *capture.Poll) { p.Source.Slot = "other" },
		func(p *capture.Poll) { p.Source.SystemID++ },
	} {
		wrong := request
		change(&wrong)
		rows, d, err := store.ReadPostgres(ctx, manager, wrong, credentials)
		require.ErrorIs(t, err, postgrescapture.ErrOwnership)
		require.Nil(t, d)
		require.Zero(t, rows.RowCount)
	}
	poll := func() *capture.Delivery {
		t.Helper()
		rows, d, err := store.ReadPostgres(ctx, manager, request, credentials)
		require.NoError(t, err)
		if d != nil {
			require.Equal(t, 2, rows.RowCount)
			require.Equal(t, "insert", rows.Rows[0]["operation"])
			require.Equal(t, "delete", rows.Rows[1]["operation"])
			sealed, err := d.Seal(ctx, approved, rows)
			require.NoError(t, err)
			d, err = store.Accept(ctx, approved, generation, rows, sealed)
			require.NoError(t, err)
		} else {
			require.Zero(t, rows.RowCount)
		}
		return d
	}
	pending := poll()
	require.NotNil(t, pending)
	require.Greater(t, pending.Batch.End, initial.End)
	err = txm.RunInTx(ctx, func(ctx context.Context, _ postgres.DBTX) error {
		require.NoError(t, pending.Reader.Complete(ctx, pending.Batch))
		return context.Canceled
	})
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, pending.Reader.Discard(ctx))
	confirmed(initial.End)
	retry := poll()
	require.NotNil(t, retry)
	require.Equal(t, initial.End, retry.Reader.End())
	require.Equal(t, pending.Batch, retry.Batch)
	require.NoError(t, txm.RunInTx(ctx, func(ctx context.Context, _ postgres.DBTX) error {
		return retry.Reader.Complete(ctx, retry.Batch)
	}))
	confirmed(initial.End)
	for _, phase := range []string{"after poll claim", "before feedback"} {
		t.Run("endpoint changed "+phase, func(t *testing.T) {
			changed := false
			attempt := providercall.WithCheck(ctx, func(child context.Context) error {
				if changed {
					return nil
				}
				if phase == "before feedback" {
					// START_REPLICATION has succeeded once the slot is active.
					var active bool
					if err := admin.QueryRow(child, "SELECT active FROM pg_replication_slots WHERE slot_name=$1", setup.Slot).Scan(&active); err != nil || !active {
						return err
					}
				}
				tag, err := pool.Exec(child, `UPDATE data_sources SET config='{}' WHERE id=$1
 AND EXISTS (SELECT 1 FROM postgres_capture_owners WHERE data_source_id=$1 AND slot_name=$2 AND claim_token IS NOT NULL)`, owner.DataSourceID, setup.Slot)
				changed = tag.RowsAffected() == 1
				return err
			})
			rejected, d, err := store.ReadPostgres(attempt, manager, request, credentials)
			_, restoreErr := pool.Exec(ctx, "UPDATE data_sources SET config=$1 WHERE id=$2", config, owner.DataSourceID)
			require.NoError(t, restoreErr)
			require.True(t, changed)
			require.ErrorIs(t, err, postgrescapture.ErrOwnership)
			require.Nil(t, d)
			require.Zero(t, rejected)
			require.Eventually(t, func() bool {
				var idle bool
				return admin.QueryRow(ctx, "SELECT NOT active FROM pg_replication_slots WHERE slot_name=$1", setup.Slot).Scan(&idle) == nil && idle
			}, 5*time.Second, 20*time.Millisecond)
			var flush string
			require.NoError(t, admin.QueryRow(ctx, "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name=$1", setup.Slot).Scan(&flush))
			require.Equal(t, fmt.Sprintf("%X/%X", initial.End>>32, initial.End&0xffffffff), flush)
		})
	}
	t.Run("replacement login with the same name", func(t *testing.T) {
		_, err := admin.Exec(ctx, `ALTER ROLE feedback_reader RENAME TO original_reader;
 CREATE ROLE feedback_reader LOGIN REPLICATION PASSWORD '`+cfg.Password+`';
 GRANT USAGE ON SCHEMA feedback TO feedback_reader;
 GRANT SELECT ON feedback.orders TO feedback_reader`)
		require.NoError(t, err)
		defer func() {
			_, err := admin.Exec(ctx, `REVOKE SELECT ON feedback.orders FROM feedback_reader;
 REVOKE USAGE ON SCHEMA feedback FROM feedback_reader;
 DROP ROLE feedback_reader;
 ALTER ROLE original_reader RENAME TO feedback_reader`)
			require.NoError(t, err)
		}()
		rejected, d, err := store.ReadPostgres(ctx, manager, request, credentials)
		var failure *xerror.Error
		require.ErrorAs(t, err, &failure)
		require.Equal(t, "PGOUTPUT_CONTINUITY", failure.Code())
		require.Nil(t, d)
		require.Zero(t, rejected)
		confirmed(initial.End)
	})
	require.Nil(t, poll())
	confirmed(retry.Batch.End)

	t.Run("replacement slot starts after a missed write", func(t *testing.T) {
		_, err := admin.Exec(ctx, "SELECT pg_drop_replication_slot($1)", setup.Slot)
		require.NoError(t, err)
		_, err = admin.Exec(ctx, "INSERT INTO feedback.orders VALUES(3)")
		require.NoError(t, err)
		_, err = admin.Exec(ctx, "SELECT pg_create_logical_replication_slot($1, 'pgoutput')", setup.Slot)
		require.NoError(t, err)
		rejected, delivery, err := store.ReadPostgres(ctx, manager, request, credentials)
		var failure *xerror.Error
		require.ErrorAs(t, err, &failure)
		require.Equal(t, "PGOUTPUT_CONTINUITY", failure.Code())
		require.Nil(t, delivery)
		require.Zero(t, rejected)
		var saved string
		require.NoError(t, pool.QueryRow(ctx, `SELECT encode(c.end_lsn,'hex')
 FROM postgres_capture_owners o JOIN postgres_capture_checkpoints c USING (generation)
 WHERE o.slot_name=$1 AND o.organization_id=$2 AND o.claim_token IS NULL`, setup.Slot, owner.OrganizationID).Scan(&saved))
		require.Equal(t, fmt.Sprintf("%016x", retry.Batch.End), saved)

		fresh := setup
		fresh.Slot = recoverySlot
		preview, err := manager.PreviewPostgresCapture(ctx, id, config, credentials, fresh, types.ExecutionLimits{})
		require.NoError(t, err)
		review, err := store.ReviewSetup(ctx, run, id, preview, types.ExecutionLimits{})
		require.NoError(t, err)
		baseline, pendingSnapshot, err := store.StartPostgres(ctx, manager, review, review.SetupReviewDigest(), credentials)
		require.NoError(t, err)
		require.NotNil(t, pendingSnapshot)
		freshGeneration := pendingSnapshot.Reader.Generation()
		require.NotEqual(t, generation, freshGeneration)
		require.Len(t, baseline.Rows, 2)
		for i, want := range []string{`{"id":"2"}`, `{"id":"3"}`} {
			image, ok := baseline.Rows[i]["after_row"].(string)
			require.True(t, ok)
			require.JSONEq(t, want, image)
		}
		require.NoError(t, txm.RunInTx(ctx, func(ctx context.Context, _ postgres.DBTX) error {
			return pendingSnapshot.Reader.Complete(ctx, pendingSnapshot.Batch)
		}))
		next := capture.Poll{Assignment: review, Generation: freshGeneration}
		empty, delivery, err := store.ReadPostgres(ctx, manager, next, credentials)
		require.NoError(t, err)
		require.Nil(t, delivery)
		require.Zero(t, empty.RowCount)
	})
}

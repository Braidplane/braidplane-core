package e2e

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	pg "github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/postgresreceipt"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/testutil/tenantfixture"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	broker "github.com/Braidplane/braidplane-core/service/executionbroker"
)

type receiptFixture struct {
	dropCommit uuid.UUID
	config     pg.Config
	target     broker.ReceiptTarget
	writes     map[uuid.UUID]broker.ReceiptWrite
	claims     map[uuid.UUID]broker.ReceiptClaim
}

func (f *receiptFixture) Check(ctx context.Context, db postgres.DBTX, p broker.ReceiptClaim, write bool) error {
	var allowed bool
	err := db.QueryRow(ctx, `SELECT s.is_active AND (NOT $3 OR NOT s.read_only) FROM data_sources s JOIN organizations o ON o.id=s.organization_id WHERE o.slug=$1 AND s.slug=$2`, p.Organization.String(), p.Source.String(), write).Scan(&allowed)
	if err != nil || !allowed || f.claims[p.ClaimID] != p {
		return postgresreceipt.ErrInvalid
	}
	return nil
}

func (f *receiptFixture) Consume(ctx context.Context, db postgres.DBTX, p broker.ReceiptClaim) error {
	tag, err := db.Exec(ctx, "UPDATE receipt_grants SET spent=true WHERE claim=$1 AND NOT spent", p.ClaimID)
	if err != nil || tag.RowsAffected() != 1 {
		return postgresreceipt.ErrInvalid
	}
	return nil
}

func (f *receiptFixture) ResolveWriter(_ context.Context, p broker.ReceiptClaim) (pg.Config, broker.ReceiptTarget, broker.ReceiptWrite, error) {
	cfg := f.config
	cfg.User = "effect_writer"
	if p.ClaimID == f.dropCommit {
		cfg.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
			conn, err := new(net.Dialer).DialContext(ctx, network, address)
			if err != nil {
				return nil, xerror.Unexpected().With(err)
			}
			return &lostCommitConn{Conn: conn}, nil
		}
	}
	return cfg, f.target, f.writes[p.ClaimID], nil
}

func (f *receiptFixture) ResolveVerifier(_ context.Context, _ broker.ReceiptClaim) (pg.Config, broker.ReceiptTarget, error) {
	cfg := f.config
	cfg.User = "effect_verifier"
	return cfg, f.target, nil
}

// Read the actual server CommandComplete frame before disconnecting. The
// client sees EOF and must leave the effect uncertain despite a real commit.
type lostCommitConn struct {
	net.Conn
	committing atomic.Bool
}

func (c *lostCommitConn) Write(data []byte) (int, error) {
	if bytes.HasSuffix(bytes.ToLower(data), []byte("commit\x00")) {
		c.committing.Store(true)
	}
	return c.Conn.Write(data)
}

func (c *lostCommitConn) Read(data []byte) (int, error) {
	if !c.committing.Load() {
		return c.Conn.Read(data)
	}
	var frame [12]byte
	_, err := io.ReadFull(c.Conn, frame[:])
	if err != nil || string(frame[:]) != "C\x00\x00\x00\x0bCOMMIT\x00" {
		return 0, io.ErrUnexpectedEOF
	}
	_ = c.Close()
	return 0, io.EOF
}

// Lose the worker's encrypted reply after its destination transaction commits.
type lostReceiptReply struct{ crypto.AES256 }

type cancelAfterCommit struct {
	crypto.AES256
	cancel context.CancelFunc
}

func (c cancelAfterCommit) Decrypt(data []byte) ([]byte, error) {
	c.cancel()
	return c.AES256.Decrypt(data)
}

func (lostReceiptReply) Decrypt([]byte) ([]byte, error) { return nil, context.Canceled }

func TestPostgresReceiptAcrossWorkers(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	core := e2edb.OpenIsolatedPostgresPool(t, "PostgreSQL receipt dispatch")
	pool := tenantfixture.OpenDatabase(t)
	ctx, cancel := context.WithTimeout(transportsecurity.WithPlaintext(t.Context()), 45*time.Second)
	defer cancel()
	ctx = providercall.WithCheck(ctx, func(context.Context) error { return nil })
	exec := func(sql string, args ...any) {
		t.Helper()
		_, err := pool.Exec(ctx, sql, args...)
		require.NoError(t, err)
	}
	_, seedErr := core.Exec(ctx, `WITH org AS (INSERT INTO organizations(slug,name) VALUES ('receipts','Receipts') RETURNING id),
 cred AS (INSERT INTO credentials(organization_id,slug,kind,credential_type,status,encrypted_payload)
 SELECT id,'secret','static_secret','postgres','active','\x01' FROM org RETURNING id,organization_id)
 INSERT INTO data_sources(organization_id,credential_id,slug,name,type,config,is_active,read_only)
 SELECT organization_id,id,'reports','Reports','postgres','{}',true,false FROM cred;
 CREATE TABLE receipt_grants(claim uuid PRIMARY KEY,spent boolean NOT NULL DEFAULT false);
`)
	require.NoError(t, seedErr)
	exec(`CREATE ROLE effect_writer LOGIN PASSWORD 'fixture-only';
 CREATE ROLE effect_verifier LOGIN PASSWORD 'fixture-only';
 CREATE SCHEMA braidplane_receipts;
 CREATE TABLE braidplane_receipts.effects_v1(effect_key bytea PRIMARY KEY,evidence_digest bytea NOT NULL);
 CREATE TABLE public.details(id bigint NOT NULL, amount numeric);
 GRANT USAGE ON SCHEMA braidplane_receipts TO effect_writer,effect_verifier;
 GRANT SELECT ON braidplane_receipts.effects_v1 TO effect_writer,effect_verifier;
 GRANT INSERT ON braidplane_receipts.effects_v1 TO effect_writer;
 GRANT INSERT(id, amount) ON public.details TO effect_writer`)
	cfg := pool.Config().ConnConfig
	f := &receiptFixture{
		config: pg.Config{Host: cfg.Host, Port: int(cfg.Port), Database: cfg.Database, Password: "fixture-only", SSLMode: "disable", AllowPrivateHosts: true},
		target: broker.ReceiptTarget{Source: "reports", Config: "fixture", Binding: "first", Destination: postgresreceipt.Destination{Provider: "postgres", Generation: "primary"}},
		writes: map[uuid.UUID]broker.ReceiptWrite{}, claims: map[uuid.UUID]broker.ReceiptClaim{},
	}
	require.NoError(t, pool.QueryRow(ctx, `SELECT oid::text,'public.details'::regclass::oid::text FROM pg_database WHERE datname=current_database()`).Scan(&f.target.Destination.Database, &f.target.Destination.Relation))
	makeClaim := func(n int) broker.ReceiptClaim {
		t.Helper()
		template := "insert_v1"
		step := spec.Step{Slug: "details", Kind: "sink", Sink: &spec.SinkSpec{
			PostgresReceipt: &template, Input: &spec.StepInput{FromStep: "read"}, OperationType: "sql",
			OperationInline: map[string]any{"schema": "public", "table": "details"}, DataSourceSlug: "reports",
			IdempotencyClass: spec.SinkIdempotencyClassDeduplicatedByLedger,
			InputContract: &payload.Contract{
				Name: "rows", Representation: model.ContractRepresentationRows,
				Fields: []payload.ContractField{{Name: "id", Type: model.ContractFieldTypeValueInteger, Required: true}},
			},
		}}
		w := broker.ReceiptWrite{
			Plan: "deployment", Step: step,
			Origin: postgresreceipt.Origin{Installation: "fixture", Root: fmt.Sprintf("run-%d", n), Organization: 1, Project: 2, Environment: 3, Pipeline: 4, Version: 5},
			Input:  &payload.Payload{Representation: model.ContractRepresentationRows, ColumnNames: []string{"id"}, RowCount: 1, Rows: []map[string]any{{"id": n}}},
		}
		if n == 8 {
			template = "grouped_sum_v1"
			precision, scale := 38, 2
			contract := step.Sink.InputContract
			contract.Fields = append(contract.Fields, payload.ContractField{Name: "amount", Type: model.ContractFieldTypeValueDecimal, Required: true, Precision: &precision, Scale: &scale})
			w.Input.ColumnNames = append(w.Input.ColumnNames, "amount")
			w.Input.Rows = []map[string]any{{"id": n, "amount": json.Number("9007199254740993.01")}, {"id": n, "amount": json.Number("0.02")}}
			w.Input.RowCount = 2
		}
		if n == 0 || n == -1 {
			w.Input.Rows = nil
			w.Input.RowCount = 0
			if n == -1 {
				w.Step.Sink.EmptyInputPolicy = "reject"
			}
		}
		pin, err := postgresreceipt.Identify(w.Origin, f.target.Destination, w.Plan, f.target.Binding, f.target.Config, w.Step, w.Input)
		require.NoError(t, err)
		claim := broker.ReceiptClaim{Organization: "receipts", Source: "reports", Step: "details", ClaimID: uuid.New(), Generation: 1, Pin: pin, ConcurrencyLimit: 4, QueueCapacity: 8, QueueTimeout: 5 * time.Second}
		f.writes[claim.ClaimID], f.claims[claim.ClaimID] = w, claim
		_, err = core.Exec(ctx, "INSERT INTO receipt_grants(claim) VALUES ($1)", claim.ClaimID)
		require.NoError(t, err)
		return claim
	}
	first, rollback, race, delayed, conflict := makeClaim(1), makeClaim(2), makeClaim(3), makeClaim(4), makeClaim(5)
	lostCommit, empty, rejected, drift := makeClaim(6), makeClaim(0), makeClaim(-1), makeClaim(7)
	cancelled := makeClaim(10)
	grouped := makeClaim(8)
	queued := makeClaim(9)
	queued.ConcurrencyLimit = 1
	queued.QueueTimeout = 400 * time.Millisecond
	f.claims[queued.ClaimID] = queued
	delayed.ConcurrencyLimit = 1
	f.claims[delayed.ClaimID] = delayed
	f.dropCommit = lostCommit.ClaimID
	f.writes[drift.ClaimID].Input.Rows[0]["id"] = 70
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	makeBroker := func(c crypto.AES256) *broker.Broker {
		t.Helper()
		b, err := broker.New(postgres.NewTransactionManager(core), c, broker.NewPollerDispatcher(), 12*time.Second, func(context.Context, model.DataSourceType, []byte, []byte) (connector.Connector, error) {
			return nil, xerror.Unexpected()
		}, nil, testutil.FakeOperationAdmission{})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, b.Close()) })
		return b
	}
	api, worker := makeBroker(cipher), makeBroker(cipher)
	worker.SetReceiptAuthority(f)
	require.NoError(t, worker.Start(ctx, 3))
	check := func(claim broker.ReceiptClaim, n, rows, receipts int, spent bool) {
		t.Helper()
		var count, evidence int
		var consumed bool
		require.NoError(t, pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM details WHERE id=$1),(SELECT count(*) FROM braidplane_receipts.effects_v1 WHERE effect_key=decode($2,'hex') AND evidence_digest=decode($3,'hex'))`, n, claim.Pin.Key, claim.Pin.Digest).Scan(&count, &evidence))
		require.NoError(t, core.QueryRow(ctx, "SELECT spent FROM receipt_grants WHERE claim=$1", claim.ClaimID).Scan(&consumed))
		require.Equal(t, rows, count)
		require.Equal(t, receipts, evidence)
		require.Equal(t, spent, consumed)
	}
	_, err = core.Exec(ctx, "UPDATE data_sources SET read_only=true WHERE slug='reports'")
	require.NoError(t, err)
	_, err = api.WritePostgresReceipt(ctx, grouped)
	require.True(t, writegate.IsUndispatched(err))
	check(grouped, 8, 0, 0, false)
	_, err = core.Exec(ctx, "UPDATE data_sources SET read_only=false WHERE slug='reports'")
	require.NoError(t, err)
	_, err = api.WritePostgresReceipt(ctx, grouped)
	require.NoError(t, err)
	check(grouped, 8, 1, 1, true)
	var amount string
	require.NoError(t, pool.QueryRow(ctx, "SELECT amount::text FROM details WHERE id=8").Scan(&amount))
	require.Equal(t, "9007199254740993.03", amount)
	cancelCtx, stop := context.WithCancel(ctx)
	defer stop()
	_, err = makeBroker(cancelAfterCommit{cipher, stop}).WritePostgresReceipt(cancelCtx, cancelled)
	require.ErrorIs(t, err, writegate.ErrAcknowledgementUncertain)
	check(cancelled, 10, 1, 1, true)
	require.NoError(t, api.VerifyPostgresReceipt(ctx, cancelled))
	out, err := api.WritePostgresReceipt(ctx, empty)
	require.NoError(t, err)
	require.True(t, out.Empty)
	check(empty, 0, 0, 0, false)
	_, err = api.WritePostgresReceipt(ctx, rejected)
	require.True(t, writegate.IsUndispatched(err))
	check(rejected, -1, 0, 0, false)
	_, err = api.WritePostgresReceipt(ctx, drift)
	require.ErrorIs(t, err, pg.ErrReceiptConflict)
	check(drift, 70, 0, 0, false)
	stale := first
	stale.Generation++
	_, err = api.WritePostgresReceipt(ctx, stale)
	require.True(t, writegate.IsUndispatched(err))
	require.ErrorIs(t, api.VerifyPostgresReceipt(ctx, first), writegate.ErrOutcomeUnknown)
	check(first, 1, 0, 0, false)
	_, err = makeBroker(lostReceiptReply{cipher}).WritePostgresReceipt(ctx, first)
	require.ErrorIs(t, err, writegate.ErrAcknowledgementUncertain)
	check(first, 1, 1, 1, true)
	require.NoError(t, api.VerifyPostgresReceipt(ctx, first))
	_, err = api.WritePostgresReceipt(ctx, lostCommit)
	require.ErrorIs(t, err, writegate.ErrAcknowledgementUncertain)
	check(lostCommit, 6, 1, 1, true)
	require.NoError(t, api.VerifyPostgresReceipt(ctx, lostCommit))
	reused, err := api.WritePostgresReceipt(ctx, first)
	require.NoError(t, err)
	require.True(t, reused.Reused)
	check(first, 1, 1, 1, true)
	exec("ALTER TABLE braidplane_receipts.effects_v1 ADD CONSTRAINT refuse CHECK (effect_key <> decode('" + rollback.Pin.Key + "','hex'))")
	_, err = api.WritePostgresReceipt(ctx, rollback)
	require.ErrorIs(t, err, pg.ErrReceiptRollback)
	check(rollback, 2, 0, 0, true)
	exec("ALTER TABLE braidplane_receipts.effects_v1 DROP CONSTRAINT refuse")
	_, err = api.WritePostgresReceipt(ctx, rollback)
	require.Error(t, err)
	check(rollback, 2, 0, 0, true)
	type reply struct {
		reused bool
		err    error
	}
	done := make(chan reply, 2)
	for range 2 {
		go func() { used, e := api.WritePostgresReceipt(ctx, race); done <- reply{used.Reused, e} }()
	}
	a, b := <-done, <-done
	require.NoError(t, a.err)
	require.NoError(t, b.err)
	require.NotEqual(t, a.reused, b.reused)
	check(race, 3, 1, 1, true)
	exec("INSERT INTO braidplane_receipts.effects_v1 VALUES (decode($1,'hex'),decode($2,'hex'))", conflict.Pin.Key, strings.Repeat("00", 32))
	require.ErrorIs(t, api.VerifyPostgresReceipt(ctx, conflict), pg.ErrReceiptConflict)
	_, err = api.WritePostgresReceipt(ctx, conflict)
	require.ErrorIs(t, err, pg.ErrReceiptConflict)
	check(conflict, 5, 0, 0, false)
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1,0))", delayed.Pin.Key)
	require.NoError(t, err)
	key, err := hex.DecodeString(delayed.Pin.Key)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, "INSERT INTO braidplane_receipts.effects_v1 VALUES ($1,decode($2,'hex'))", key, delayed.Pin.Digest)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, "INSERT INTO details VALUES (4)")
	require.NoError(t, err)
	require.ErrorIs(t, api.VerifyPostgresReceipt(ctx, delayed), pg.ErrReceiptUnavailable)
	check(delayed, 4, 0, 0, false)
	verified := make(chan error, 1)
	go func() { verified <- api.VerifyPostgresReceipt(ctx, delayed) }()
	require.Eventually(t, func() bool {
		var waiting bool
		return pool.QueryRow(ctx, "SELECT EXISTS(SELECT FROM pg_locks WHERE locktype='advisory' AND NOT granted AND database=(SELECT oid FROM pg_database WHERE datname=current_database()))").Scan(&waiting) == nil && waiting
	}, time.Second, 10*time.Millisecond)
	require.ErrorIs(t, api.VerifyPostgresReceipt(ctx, queued), xerror.ExecutionConcurrencyLimitExceeded())
	require.NoError(t, tx.Commit(ctx))
	require.NoError(t, <-verified)
	require.ErrorIs(t, api.VerifyPostgresReceipt(ctx, queued), writegate.ErrOutcomeUnknown)
	check(delayed, 4, 1, 1, false)
	exec("REVOKE SELECT ON braidplane_receipts.effects_v1 FROM effect_verifier")
	require.ErrorIs(t, api.VerifyPostgresReceipt(ctx, first), pg.ErrReceiptUnavailable)
	check(first, 1, 1, 1, true)
}

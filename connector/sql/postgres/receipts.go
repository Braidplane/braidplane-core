package postgres

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/pgreceipt"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/resultcapture"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

var (
	ErrReceiptConflict    = xerror.New(xerror.KindInvalidInput, "POSTGRES_RECEIPT_CONFLICT", "PostgreSQL write evidence differs from the original run")
	ErrReceiptUnavailable = xerror.New(xerror.KindUnavailable, "POSTGRES_RECEIPT_UNAVAILABLE", "PostgreSQL write evidence is unavailable")
	ErrReceiptRollback    = xerror.New(xerror.KindUnavailable, "POSTGRES_RECEIPT_ROLLBACK", "PostgreSQL receipt transaction failed before commit")
)

// Receipt identifies the independently checked database and relation within
// the owner-fenced history. A verifier never needs a business statement.
type Receipt struct{ Database, Relation, Key, Digest string }

const readEffect = "SELECT evidence_digest FROM ONLY braidplane_receipts.effects_v1 WHERE effect_key = $1"

// VerifyReceipt cannot receive a write plan or a dispatch grant.
func (c *Connector) VerifyReceipt(ctx context.Context, pin Receipt) error {
	if writegate.HasGuard(ctx) || sinkbinding.IsSinkExecution(ctx) {
		return pgreceipt.ErrInvalid
	}
	return c.receiptTransaction(ctx, pin, nil)
}

func (c *Connector) WriteWithReceipt(ctx context.Context, pin Receipt, t pgreceipt.Template, input []map[string]any) (bool, error) {
	statement, err := t.Statement()
	if err != nil || !sinkbinding.IsSinkExecution(ctx) || !writegate.HasGuard(ctx) || len(input) == 0 {
		return false, writegate.MarkUndispatched(pgreceipt.ErrInvalid)
	}
	rows, err := json.Marshal(input)
	if err != nil {
		return false, writegate.MarkUndispatched(pgreceipt.ErrInvalid)
	}
	defer clear(rows)
	op := receiptInsert{statement: statement, schema: t.Schema, table: t.Table, rows: rows, count: len(input), grouped: t.Revision == "grouped_sum_v1"}
	err = c.receiptTransaction(ctx, pin, &op)
	return err == nil && !op.dispatched, err
}

type receiptInsert struct {
	statement, schema, table string
	rows                     []byte
	count                    int
	grouped, dispatched      bool
}

func (c *Connector) receiptTransaction(ctx context.Context, pin Receipt, op *receiptInsert) error {
	key, e1 := hex.DecodeString(pin.Key)
	digest, e2 := hex.DecodeString(pin.Digest)
	if e1 != nil || e2 != nil || len(key) != 32 || len(digest) != 32 || pin.Key != strings.ToLower(pin.Key) || pin.Digest != strings.ToLower(pin.Digest) ||
		pin.Database == "" || pin.Relation == "" || resultcapture.From(ctx) != nil || !providercall.HasCheck(ctx) {
		return pgreceipt.ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	ctx = providercall.WithAdditionalCheck(ctx, c.authorize)
	if providercall.Check(ctx) != nil {
		return ErrReceiptUnavailable
	}
	tx, err := c.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted, ReadOnly: op == nil})
	if err != nil {
		return ErrReceiptUnavailable
	}
	defer func() { _ = tx.Rollback() }()
	for _, stmt := range []string{"SET LOCAL search_path = pg_catalog, pg_temp", "SET LOCAL lock_timeout = '2s'", "SET LOCAL statement_timeout = '8s'"} {
		if _, err = tx.ExecContext(ctx, stmt); err != nil {
			return ErrReceiptUnavailable
		}
	}
	// The next statement needs a fresh READ COMMITTED snapshot after any wait.
	if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", pin.Key); err != nil {
		return ErrReceiptUnavailable
	}
	if _, err = tx.ExecContext(ctx, "LOCK TABLE ONLY braidplane_receipts.effects_v1 IN ACCESS SHARE MODE"); err != nil || !receiptObjects(ctx, tx, pin, op != nil) {
		return ErrReceiptUnavailable
	}
	var found []byte
	err = tx.QueryRowContext(ctx, readEffect, key).Scan(&found)
	switch {
	case err == nil:
		if !bytes.Equal(found, digest) {
			return ErrReceiptConflict
		}
	case !xerror.Is(err, sql.ErrNoRows):
		return ErrReceiptUnavailable
	case op == nil:
		return writegate.ErrOutcomeUnknown
	default:
		if err = op.insert(ctx, tx, pin, key, digest); err != nil {
			return err
		}
	}
	if providercall.Check(ctx) != nil {
		return ErrReceiptUnavailable
	}
	if err = tx.Commit(); err != nil {
		if op != nil && op.dispatched {
			return writegate.ErrAcknowledgementUncertain
		}
		return ErrReceiptUnavailable
	}
	return nil
}

// Require ordinary logged objects and separate least-privilege roles even
// when the binding was previously qualified. Never repair destination DDL.
func receiptObjects(ctx context.Context, tx *sql.Tx, d Receipt, writer bool) bool {
	const check = `SELECT NOT pg_is_in_recovery() AND db.oid::text=$1 AND
  r.relkind='r' AND r.relpersistence='p' AND NOT r.relrowsecurity AND NOT r.relhasrules AND NOT r.relhastriggers AND
  b.relkind='r' AND b.relpersistence='p' AND NOT b.relrowsecurity AND NOT b.relhasrules AND NOT b.relhastriggers AND
  b.oid<>r.oid AND NOT b.relispartition AND NOT r.relispartition AND
  NOT has_table_privilege(r.oid,'DELETE,TRUNCATE,TRIGGER') AND NOT has_any_column_privilege(r.oid,'UPDATE') AND
  ($3 OR NOT (has_any_column_privilege(r.oid,'INSERT') OR has_any_column_privilege(b.oid,'INSERT,UPDATE') OR has_table_privilege(b.oid,'DELETE,TRUNCATE,TRIGGER'))) AND
  EXISTS (SELECT FROM pg_attribute WHERE attrelid=r.oid AND attname='evidence_digest' AND attnotnull AND atttypid='bytea'::regtype) AND
  has_table_privilege(r.oid,'SELECT') AND has_table_privilege(r.oid,'INSERT')=$3 AND
  NOT has_schema_privilege(r.relnamespace,'CREATE') AND
  EXISTS (SELECT 1 FROM pg_index i JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=i.indkey[0]
          WHERE i.indrelid=r.oid AND i.indisprimary AND i.indisvalid AND i.indnkeyatts=1 AND a.attname='effect_key' AND a.atttypid='bytea'::regtype)
 FROM pg_database db,pg_class r,pg_class b
 WHERE db.datname=current_database() AND r.oid='braidplane_receipts.effects_v1'::regclass AND b.oid::text=$2`
	var ok bool
	return tx.QueryRowContext(ctx, check, d.Database, d.Relation, writer).Scan(&ok) == nil && ok
}

func (op *receiptInsert) insert(ctx context.Context, tx *sql.Tx, d Receipt, key, digest []byte) error {
	// Both names passed the template's restricted identifier grammar. Hold
	// the relation through commit so a concurrent rename cannot redirect DML.
	name := `"` + op.schema + `"."` + op.table + `"`
	if _, err := tx.ExecContext(ctx, "LOCK TABLE ONLY "+name+" IN ROW EXCLUSIVE MODE"); err != nil {
		return writegate.MarkUndispatched(ErrReceiptUnavailable)
	}
	var oid string
	if tx.QueryRowContext(ctx, "SELECT $1::text::regclass::oid::text", name).Scan(&oid) != nil || oid != d.Relation || !receiptObjects(ctx, tx, d, true) {
		return ErrReceiptConflict
	}
	if providercall.Check(ctx) != nil {
		return writegate.MarkUndispatched(ErrReceiptUnavailable)
	}
	if err := writegate.BeforeWrite(ctx); err != nil {
		return err
	}
	op.dispatched = true
	res, err := tx.ExecContext(ctx, op.statement, op.rows)
	if err != nil {
		return ErrReceiptRollback
	}
	n, err := res.RowsAffected()
	if err != nil || n < 1 || n > int64(op.count) || !op.grouped && n != int64(op.count) {
		return ErrReceiptRollback
	}
	res, err = tx.ExecContext(ctx, "INSERT INTO braidplane_receipts.effects_v1(effect_key,evidence_digest) VALUES ($1,$2)", key, digest)
	if err != nil {
		return ErrReceiptRollback
	}
	n, err = res.RowsAffected()
	var saved []byte
	if err != nil || n != 1 || tx.QueryRowContext(ctx, readEffect, key).Scan(&saved) != nil || !bytes.Equal(saved, digest) {
		return ErrReceiptRollback
	}
	return nil
}

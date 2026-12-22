package postgres

import (
	"bytes"
	"context"
	"database/sql"

	"github.com/Braidplane/braidplane-core/pkg/xerror"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/resultcapture"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
)

// The destination owns this pre-provisioned table. Never create it with runtime privileges.
const receiptLookup = "SELECT digest FROM public.braidplane_result_receipts WHERE effect = $1"

func (c *Connector) captureWrite(ctx context.Context, w *resultcapture.Write, stmt string, args []any) error {
	if !sinkbinding.IsSinkExecution(ctx) || w.Check == nil || w.Key == "" || w.Digest == "" {
		return resultcapture.ErrInvalid
	}
	if c.authorize != nil {
		if err := c.authorize(ctx); err != nil {
			return writegate.MarkUndispatched(err)
		}
	}
	if err := providercall.Check(ctx); err != nil {
		return writegate.MarkUndispatched(err)
	}
	tx, err := c.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return writegate.MarkUndispatched(writegate.ErrPreparationFailed)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", w.Key); err != nil {
		return writegate.MarkUndispatched(writegate.ErrPreparationFailed)
	}
	var digest string
	err = tx.QueryRowContext(ctx, receiptLookup, w.Key).Scan(&digest)
	switch {
	case err == nil:
		if digest != w.Digest {
			return resultcapture.ErrInvalid
		}
		w.Reused = true
	case w.ReconcileOnly:
		return writegate.ErrOutcomeUnknown
	case xerror.Is(err, sql.ErrNoRows):
		if err = w.Check(ctx); err != nil {
			return writegate.MarkUndispatched(err)
		}
		if err = writegate.BeforeWrite(ctx); err != nil {
			return writegate.MarkUndispatched(err)
		}
		rows, queryErr := tx.QueryContext(ctx, stmt, args...)
		if queryErr != nil {
			return resultcapture.ErrInvalid
		}
		if !verifyProjection(rows, w) {
			return resultcapture.ErrInvalid
		}
		res, insertErr := tx.ExecContext(ctx, "INSERT INTO public.braidplane_result_receipts(effect,digest) VALUES ($1,$2)", w.Key, w.Digest)
		if insertErr != nil {
			return resultcapture.ErrInvalid
		}
		n, countErr := res.RowsAffected()
		if countErr != nil || n != 1 || tx.QueryRowContext(ctx, receiptLookup, w.Key).Scan(&digest) != nil || digest != w.Digest {
			return resultcapture.ErrInvalid
		}
	default:
		return writegate.MarkUndispatched(writegate.ErrPreparationFailed)
	}
	if err = providercall.Check(ctx); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return writegate.ErrAcknowledgementUncertain
	}
	w.Confirmed = true
	return nil
}

func verifyProjection(rows *sql.Rows, w *resultcapture.Write) bool {
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil || len(cols) != len(w.Output.Columns) {
		return false
	}
	values := make([]any, len(cols))
	dest := make([]any, len(cols))
	for i, name := range cols {
		if name != w.Output.Columns[i].Name {
			return false
		}
		dest[i] = &values[i]
	}
	var returned []map[string]any
	for rows.Next() {
		if len(returned) >= w.Count || rows.Scan(dest...) != nil {
			return false
		}
		row := map[string]any{}
		for i, name := range cols {
			row[name] = values[i]
		}
		returned = append(returned, row)
	}
	b, err := w.Output.Canonical(returned)
	return rows.Err() == nil && err == nil && len(returned) == w.Count && bytes.Equal(b, w.Payload)
}

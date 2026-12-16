package pgoutput

import (
	"bytes"
	"context"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/jackc/pgx/v5"
)

const (
	snapshotLimit = 8 << 20
	pageSize      = 500
	snapshotRows  = 10_000
)

var (
	errSnapshot      = xerror.New(xerror.KindInternal, "PGOUTPUT_SNAPSHOT", "could not read the initial PostgreSQL snapshot")
	errSnapshotLimit = xerror.New(xerror.KindInvalidInput, "PGOUTPUT_SNAPSHOT_LIMIT", "initial PostgreSQL snapshot exceeds capture limits")
)

// SnapshotTable names an enrolled table and its primary key in index order.
// Enrollment owns the column list, relation lock and schema checks.
type SnapshotTable struct {
	Schema, Table string
	Key           []string
}

// Copy reads a complete baseline inside the caller's read-only, repeatable
// read transaction after snapshot import and table locking. End the dedicated
// transaction after this call, including on failure. No result is durable yet.
// Fields are in table order. Nil means SQL NULL and empty text stays non-nil.
func (s SnapshotTable) Copy(ctx context.Context, tx pgx.Tx, maxResultRows int) ([][][]byte, error) {
	if !providercall.HasCheck(ctx) || !validIdentifier(s.Schema) || !validIdentifier(s.Table) || len(s.Key) == 0 || len(s.Key) > 32 {
		return nil, errSnapshot
	}
	keys := make([]string, len(s.Key))
	for i, k := range s.Key {
		if !validIdentifier(k) {
			return nil, errSnapshot
		}
		keys[i] = pgx.Identifier{k}.Sanitize()
	}
	if limit := tx.Conn().Config().MaxProtocolMessageBodyLen; limit <= 0 || limit > snapshotLimit {
		return nil, errSnapshotLimit
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	// Ask for one extra row to distinguish an exact fit from an incomplete snapshot.
	rowLimit := snapshotRows
	if maxResultRows > 0 {
		rowLimit = min(rowLimit, maxResultRows)
	}
	table := pgx.Identifier{s.Schema, s.Table}.Sanitize()
	query := "DECLARE bp_snapshot NO SCROLL CURSOR FOR SELECT * FROM ONLY " + table + " ORDER BY " + strings.Join(keys, ",") + " LIMIT " + strconv.Itoa(rowLimit+1)
	if err := providercall.CheckDispatch(ctx); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, query); err != nil {
		return nil, errSnapshot.With(err)
	}
	result := make([][][]byte, 0)
	remaining := snapshotLimit
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := providercall.CheckDispatch(ctx); err != nil {
			return nil, err
		}
		rows, err := tx.Query(ctx, "FETCH FORWARD "+strconv.Itoa(pageSize)+" FROM bp_snapshot", pgx.QueryResultFormats{pgx.TextFormatCode})
		if err != nil {
			return nil, errSnapshot.With(err)
		}
		start := len(result)
		for rows.Next() {
			if len(result) == rowLimit {
				rows.Close()
				if rowLimit < snapshotRows {
					return nil, xerror.ExecutionRowLimitExceeded()
				}
				return nil, errSnapshotLimit
			}
			fields := rows.RawValues()
			// Account for row and column slice headers even on all-NULL rows.
			remaining -= 24 * (1 + len(fields))
			for _, field := range fields {
				remaining -= len(field)
			}
			if remaining < 0 {
				rows.Close()
				return nil, errSnapshotLimit
			}
			row := make([][]byte, len(fields))
			for i, v := range fields {
				row[i] = bytes.Clone(v)
			}
			result = append(result, row)
		}
		if err := rows.Err(); err != nil {
			return nil, errSnapshot.With(err)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(result)-start < pageSize {
			if err := providercall.Check(ctx); err != nil {
				return nil, err
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return result, nil
		}
	}
}

func validIdentifier(s string) bool {
	return len(s) > 0 && len(s) <= 63 && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

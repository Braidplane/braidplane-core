package pgoutput

import (
	"bytes"
	"context"
	"encoding/binary"
	"slices"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

var errRelation = xerror.New(xerror.KindInvalidInput, "PGOUTPUT_RELATION", "expected a published table with a stable primary key and supported columns")

// Relation binds the snapshot order, tuple decoding and expected wire
// descriptor to the same table. Persist the key offsets as well as Message.
// With FULL replica identity a change of primary key can leave Message intact.
type Relation struct {
	publicationName string
	columnNames     []string
	Publication     Publication
	Snapshot        SnapshotTable
	Layout          Layout
	Message         []byte
}

// Check compares a fresh inspection with an enrolled table. An identical
// descriptor cannot establish that the slot has retained its history.
func (r Relation) Check(saved Relation) error {
	if r.Publication.TableOID == 0 || r.Publication != saved.Publication || r.publicationName != saved.publicationName ||
		!bytes.Equal(r.Message, saved.Message) || !slices.Equal(r.Layout.Key, saved.Layout.Key) {
		return errRelation
	}
	return nil
}

// InspectRelation takes an access share lock for the caller's transaction.
// Import the slot snapshot first. This lock does not prevent an operator
// from changing the publication, so external DDL control is still required.
func InspectRelation(ctx context.Context, tx pgx.Tx, publication, schema, table string) (Relation, error) {
	if !validIdentifier(schema) || !validIdentifier(table) || !validIdentifier(publication) {
		return Relation{}, errRelation
	}
	name := pgx.Identifier{schema, table}.Sanitize()
	if _, err := tx.Exec(ctx, "LOCK TABLE ONLY "+name+" IN ACCESS SHARE MODE"); err != nil {
		return Relation{}, errRelation.With(err)
	}
	pub, err := InspectPublication(ctx, tx, publication, schema, table)
	if err != nil {
		return Relation{}, err
	}
	rows, err := tx.Query(ctx, columnsSQL, pub.TableOID)
	if err != nil {
		return Relation{}, errRelation.With(err)
	}
	defer rows.Close()
	r := Relation{publicationName: publication, Publication: pub, Snapshot: SnapshotTable{Schema: schema, Table: table}, Layout: Layout{TableOID: pub.TableOID}}
	msg := binary.BigEndian.AppendUint32([]byte{'R'}, pub.TableOID)
	msg = append(msg, schema...)
	msg = append(msg, 0)
	msg = append(msg, table...)
	msg = append(msg, 0, 'f')
	count := len(msg)
	msg = append(msg, 0, 0)
	for rows.Next() {
		var col string
		var oid uint32
		var modifier int32
		var keyCount, keyOffset int
		if err := rows.Scan(&col, &oid, &modifier, &keyCount, &keyOffset); err != nil {
			return Relation{}, errRelation.With(err)
		}
		if !validIdentifier(col) || r.Layout.Columns >= 1600 || keyCount < 1 || keyCount > 32 {
			return Relation{}, errRelation
		}
		switch oid {
		case pgtype.Int2OID, pgtype.Int4OID, pgtype.Int8OID, pgtype.TextOID, pgtype.VarcharOID, pgtype.BoolOID, pgtype.NumericOID, pgtype.UUIDOID:
		default:
			return Relation{}, errRelation
		}
		if r.Layout.Columns == 0 {
			r.Layout.Key = make([]int, keyCount)
			r.Snapshot.Key = make([]string, keyCount)
		}
		if keyCount != len(r.Layout.Key) {
			return Relation{}, errRelation
		}
		// INCLUDE columns are stored after the primary key in indkey.
		if keyOffset >= 0 && keyOffset < keyCount {
			r.Layout.Key[keyOffset] = r.Layout.Columns
			r.Snapshot.Key[keyOffset] = col
		}
		r.columnNames = append(r.columnNames, col)
		r.Layout.Columns++
		// FULL marks every column as part of the replica identity.
		msg = append(msg, 1)
		msg = append(msg, col...)
		msg = append(msg, 0)
		msg = binary.BigEndian.AppendUint32(msg, oid)
		msg, err = binary.Append(msg, binary.BigEndian, modifier)
		if err != nil {
			return Relation{}, errRelation.With(err)
		}
	}
	if err := rows.Err(); err != nil {
		return Relation{}, errRelation.With(err)
	}
	for _, k := range r.Snapshot.Key {
		if k == "" {
			return Relation{}, errRelation
		}
	}
	columns := r.Layout.Columns
	if columns < 1 || columns > 1600 {
		return Relation{}, errRelation
	}
	binary.BigEndian.PutUint16(msg[count:], uint16(columns))
	r.Message = msg
	return r, nil
}

const columnsSQL = `
SELECT a.attname::text,a.atttypid,a.atttypmod,k.indnkeyatts,
       COALESCE(pg_catalog.array_position(k.indkey::smallint[],a.attnum)
                - pg_catalog.array_lower(k.indkey::smallint[],1), -1)
FROM pg_catalog.pg_attribute a
JOIN pg_catalog.pg_index k ON k.indrelid=a.attrelid AND k.indisprimary
WHERE a.attrelid=$1 AND a.attnum>0 AND NOT a.attisdropped
ORDER BY a.attnum`

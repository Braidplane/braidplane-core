package pgoutput

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/jackc/pgx/v5"
)

// Publication identifies the current catalog entries. Matching OIDs alone
// cannot prove continuity across unpublished changes or slot recreation.
type Publication struct {
	PublicationOID uint32
	TableOID       uint32
}

// InspectPublication checks the publication and table shape for single-table
// pgoutput reads. The caller must separately pin the source, slot and schema,
// control DDL during capture and verify grants on the replication connection.
func InspectPublication(ctx context.Context, tx pgx.Tx, publication, schema, table string) (Publication, error) {
	var p Publication
	err := tx.QueryRow(ctx, publicationSQL, publication, schema, table).Scan(&p.PublicationOID, &p.TableOID)
	if xerror.Is(err, pgx.ErrNoRows) {
		return Publication{}, xerror.New(xerror.KindInvalidInput, "PGOUTPUT_PUBLICATION", "expected one explicit publication of the full table with a primary key, full replica identity and all changes enabled")
	}
	if err != nil {
		return Publication{}, xerror.New(xerror.KindInternal, "PGOUTPUT_CATALOG", "could not inspect the PostgreSQL publication").With(err)
	}
	return p, nil
}

// Require truncate visibility so the reader can stop on an unsupported
// truncate. Compare names as text to avoid silent identifier truncation.
const publicationSQL = `
SELECT p.oid, t.oid
FROM pg_catalog.pg_publication p
JOIN pg_catalog.pg_publication_rel r ON r.prpubid = p.oid
JOIN pg_catalog.pg_class t ON t.oid = r.prrelid
JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
WHERE p.pubname::text = $1 AND n.nspname::text = $2 AND t.relname::text = $3
  AND p.pubinsert AND p.pubupdate AND p.pubdelete AND p.pubtruncate
  AND NOT p.puballtables AND NOT p.pubviaroot
  AND r.prqual IS NULL AND r.prattrs IS NULL
  AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_publication_rel other
                  WHERE other.prpubid = p.oid AND other.oid <> r.oid)
  AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_publication_namespace pn WHERE pn.pnpubid = p.oid)
  AND t.relkind = 'r' AND t.relpersistence = 'p' AND t.relreplident = 'f'
  AND NOT t.relrowsecurity AND NOT t.relispartition
  AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits i
                  WHERE i.inhparent = t.oid OR i.inhrelid = t.oid)
  AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute a
                  WHERE a.attrelid = t.oid AND NOT a.attisdropped AND a.attgenerated <> '')
  AND EXISTS (SELECT 1 FROM pg_catalog.pg_index k
              WHERE k.indrelid = t.oid AND k.indisprimary AND k.indisvalid AND k.indimmediate)`

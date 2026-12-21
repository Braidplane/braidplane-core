package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"regexp"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// ReportingSelect describes the approved saved statement. Only identifiers
// from this plan enter the grammar. Values always go through driver arguments.
type ReportingSelect struct {
	Role, Schema, Table, Key string
	Columns, Filters         []string
}

var reportingIdentifier = regexp.MustCompile("^[a-z][a-z0-9_]{0,62}$")

func (p ReportingSelect) Matches(statement json.RawMessage) bool {
	if len(p.Columns) == 0 || len(p.Columns) > 128 || len(p.Filters) > 32 || strings.HasPrefix(p.Schema, "pg_") || p.Schema == "information_schema" {
		return false
	}
	for _, name := range []string{p.Role, p.Schema, p.Table, p.Key} {
		if !reportingIdentifier.MatchString(name) {
			return false
		}
	}
	seen := map[string]bool{}
	for _, name := range p.Columns {
		if !reportingIdentifier.MatchString(name) || seen[name] {
			return false
		}
		seen[name] = true
	}
	if !seen[p.Key] {
		return false
	}
	expected := "SELECT \"" + strings.Join(p.Columns, "\", \"") + "\" FROM ONLY \"" + p.Schema + "\".\"" + p.Table + "\""
	filters := make([]string, 0, len(p.Filters))
	for _, name := range p.Filters {
		if !seen[name] {
			return false
		}
		delete(seen, name)
		filters = append(filters, "\""+name+"\" = {{"+name+"}}")
	}
	if len(filters) > 0 {
		expected += " WHERE " + strings.Join(filters, " AND ")
	}
	expected += " ORDER BY \"" + p.Key + "\""
	var fields map[string]string
	return json.Unmarshal(statement, &fields) == nil && len(fields) == 2 && fields["type"] == "postgres" && fields["sql"] == expected
}

type reportingKey struct{}

func WithReportingSelect(ctx context.Context, p ReportingSelect) context.Context {
	return context.WithValue(ctx, reportingKey{}, p)
}

// Check the actual session inside the transaction that will run the SELECT.
// Limit v1 to plain reporting tables with a single-column primary key.
func (p ReportingSelect) verify(ctx context.Context, tx *sql.Tx) error {
	if _, err := tx.ExecContext(ctx, "SET LOCAL search_path = pg_catalog"); err != nil {
		return xerror.SourceQueryInvalid().With(err)
	}
	// Keep the checked relation and columns stable through statement execution.
	relation := pgx.Identifier{p.Schema, p.Table}.Sanitize()
	if _, err := tx.ExecContext(ctx, "LOCK TABLE ONLY "+relation+" IN ACCESS SHARE MODE"); err != nil {
		return xerror.SourceQueryInvalid().With(err)
	}
	var ok bool
	err := tx.QueryRowContext(ctx, `SELECT current_user = $1 AND session_user = current_user
 AND current_setting('transaction_read_only') = 'on'
 AND NOT (r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolreplication OR r.rolbypassrls)
 AND NOT EXISTS (SELECT FROM pg_auth_members WHERE member=r.oid)
 AND NOT has_schema_privilege(n.oid,'CREATE')
 AND NOT EXISTS (SELECT FROM pg_class other JOIN pg_namespace ns ON ns.oid=other.relnamespace
   WHERE other.oid<>c.oid AND ns.nspname NOT IN ('pg_catalog','information_schema')
   AND other.relkind IN ('r','p','v','m','f') AND has_schema_privilege(ns.oid,'USAGE')
   AND has_any_column_privilege(other.oid,'SELECT,INSERT,UPDATE'))
 AND NOT has_table_privilege(c.oid,'INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER')
 AND has_table_privilege(c.oid,'SELECT')
 AND NOT EXISTS (SELECT FROM unnest($5::text[]) requested(name)
   WHERE NOT EXISTS (SELECT FROM pg_attribute a WHERE a.attrelid=c.oid AND a.attnum>0
     AND NOT a.attisdropped AND a.attname=requested.name))
 AND NOT EXISTS (SELECT FROM pg_attribute a WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
   AND (a.atttypid NOT IN ('text'::regtype,'int4'::regtype,'int8'::regtype,'date'::regtype,'bool'::regtype)
        OR has_column_privilege(c.oid,a.attnum,'INSERT,UPDATE')))
 AND EXISTS (SELECT FROM pg_index i JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum=i.indkey[0]
   WHERE i.indrelid=c.oid AND i.indisprimary AND i.indnkeyatts=1 AND a.attname=$4)
 FROM pg_roles r, pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
 WHERE r.rolname=current_user AND n.nspname=$2 AND c.relname=$3 AND c.relkind='r'
 AND NOT c.relhassubclass AND NOT c.relrowsecurity AND NOT c.relhasrules`, p.Role, p.Schema, p.Table, p.Key, p.Columns).Scan(&ok)
	if err != nil || !ok {
		return xerror.SourceQueryInvalid()
	}
	return nil
}

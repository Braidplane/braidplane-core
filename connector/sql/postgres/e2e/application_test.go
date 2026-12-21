package postgres_test

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/stretchr/testify/require"
)

func TestApplicationReportingRole(t *testing.T) {
	ctx := transportsecurity.WithPlaintext(t.Context())
	cfg := getTestConfig()
	db, err := sql.Open("pgx", fmt.Sprintf("postgres://postgres:postgres@127.0.0.1:%d/braidplane?sslmode=disable", cfg.Port))
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	name := fmt.Sprintf("appreader%d", time.Now().UnixNano())
	run := func(query string) { t.Helper(); _, err := db.ExecContext(ctx, query); require.NoError(t, err) }
	run("CREATE ROLE " + name + " LOGIN PASSWORD 'fixture'")
	defer run("DROP ROLE " + name)
	run("CREATE SCHEMA " + name)
	defer run("DROP SCHEMA " + name + " CASCADE")
	run("CREATE TABLE " + name + ".sales(id bigint PRIMARY KEY, category text)")
	run("INSERT INTO " + name + ".sales VALUES (1,'sale')")
	run("GRANT USAGE ON SCHEMA " + name + " TO " + name)
	run("GRANT SELECT ON " + name + ".sales TO " + name)
	cfg.User, cfg.Password = name, "fixture"
	c, err := postgres.New(ctx, cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, c.Close()) }()
	plan := postgres.ReportingSelect{Role: name, Schema: name, Table: "sales", Columns: []string{"id", "category"}, Filters: []string{"category"}, Key: "id"}
	ctx = postgres.WithReportingSelect(ctx, plan)
	ctx = providercall.WithCheck(ctx, func(context.Context) error { return nil })
	read := func(category string) (*int, error) {
		rows, err := executeSQLWithLimits(ctx, c, `SELECT "id", "category" FROM ONLY "`+name+`"."sales" WHERE "category" = {{category}} ORDER BY "id"`, map[string]any{"category": category}, types.ExecutionLimits{ReadOnly: true})
		if err != nil {
			return nil, err
		}
		return &rows.RowCount, nil
	}
	count, err := read("sale")
	require.NoError(t, err)
	require.Equal(t, 1, *count)
	count, err = read("sale's")
	require.NoError(t, err)
	require.Zero(t, *count)
	// A missing column with the table name would otherwise select the whole row.
	drift := plan
	drift.Columns = []string{"id", "sales"}
	drift.Filters = nil
	_, err = executeSQLWithLimits(postgres.WithReportingSelect(ctx, drift), c, `SELECT "id", "sales" FROM ONLY "`+name+`"."sales" ORDER BY "id"`, nil, types.ExecutionLimits{ReadOnly: true})
	require.Error(t, err)
	run("GRANT UPDATE ON " + name + ".sales TO " + name)
	_, err = read("sale")
	require.Error(t, err)
}

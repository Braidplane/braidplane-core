package postgres_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	sqlconnector "github.com/Braidplane/braidplane-core/connector/sql"
	"github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/decimal"
	"github.com/Braidplane/braidplane-core/pkg/depsports"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func connectorPort() int {
	return depsports.PostgresConnectorPort()
}

// getTestConfig returns a postgres.Config for testing using docker-compose defaults.
func getTestConfig() postgres.Config {
	return postgres.Config{
		Host:              "localhost",
		Port:              connectorPort(),
		Database:          "braidplane",
		SSLMode:           "disable",
		User:              "postgres",
		Password:          "postgres",
		ConnectTimeout:    5,
		AllowPrivateHosts: true,
	}
}

func executeSQL(
	ctx context.Context,
	conn *postgres.Connector,
	statement string,
	params map[string]any,
) (*result.SQLResult, error) {
	return executeSQLWithLimits(ctx, conn, statement, params, types.ExecutionLimits{})
}

func executeSQLWithLimits(
	ctx context.Context,
	conn *postgres.Connector,
	statement string,
	params map[string]any,
	limits types.ExecutionLimits,
) (*result.SQLResult, error) {
	// Create polymorphic PostgresStatement: {"type": "postgres", "sql": "..."}
	queryData, err := json.Marshal(map[string]string{"type": "postgres", "sql": statement})
	if err != nil {
		return nil, err
	}

	// Convert plain params to TypedParam map (use "text" for E2E tests)
	typedParams := make(map[string]types.TypedParam, len(params))
	for name, value := range params {
		typedParams[name] = types.TypedParam{
			Value:    value,
			DataType: "text", // E2E tests don't test normalization
		}
	}

	execResult, err := conn.Execute(ctx, queryData, typedParams, limits)
	if err != nil {
		return nil, err
	}

	// Check for execution error
	if execResult.Error() != nil {
		return nil, execResult.Error()
	}

	// Extract SQL result
	sqlResult, ok := execResult.SQL()
	if !ok {
		return nil, fmt.Errorf("expected SQL result, got: %s", execResult.Type())
	}

	return sqlResult, nil
}

func TestNew(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	t.Parallel()

	tests := []struct {
		name      string
		config    postgres.Config
		wantErr   bool
		errIs     error
		errString string
	}{
		{
			name:    "ValidConfig",
			config:  getTestConfig(),
			wantErr: false,
		},
		{
			name: "MissingHost",
			config: postgres.Config{
				Host:           "",
				Port:           connectorPort(),
				Database:       "braidplane",
				User:           "postgres",
				Password:       "postgres",
				ConnectTimeout: 5,
			},
			wantErr:   true,
			errString: "host is required",
		},
		{
			name: "MissingPort",
			config: postgres.Config{
				Host:              "localhost",
				Port:              0,
				Database:          "braidplane",
				User:              "postgres",
				Password:          "postgres",
				ConnectTimeout:    5,
				AllowPrivateHosts: true,
			},
			wantErr:   true,
			errString: "port is required",
		},
		{
			name: "MissingDatabase",
			config: postgres.Config{
				Host:              "localhost",
				Port:              connectorPort(),
				Database:          "",
				User:              "postgres",
				Password:          "postgres",
				ConnectTimeout:    5,
				AllowPrivateHosts: true,
			},
			wantErr:   true,
			errString: "database is required",
		},
		{
			name: "MissingUser",
			config: postgres.Config{
				Host:              "localhost",
				Port:              connectorPort(),
				Database:          "braidplane",
				User:              "",
				Password:          "postgres",
				ConnectTimeout:    5,
				AllowPrivateHosts: true,
			},
			wantErr:   true,
			errString: "user is required",
		},
		{
			name: "MissingPassword",
			config: postgres.Config{
				Host:              "localhost",
				Port:              connectorPort(),
				Database:          "braidplane",
				User:              "postgres",
				Password:          "",
				ConnectTimeout:    5,
				AllowPrivateHosts: true,
			},
			wantErr:   true,
			errString: "password is required",
		},
		{
			name: "InvalidHost",
			config: postgres.Config{
				Host:              "invalid-host-12345",
				Port:              connectorPort(),
				Database:          "braidplane",
				User:              "postgres",
				Password:          "postgres",
				ConnectTimeout:    1,
				AllowPrivateHosts: true,
			},
			wantErr:   true,
			errString: "failed to connect",
		},
		{
			name: "InvalidPort",
			config: postgres.Config{
				Host:              "localhost",
				Port:              99999,
				Database:          "braidplane",
				User:              "postgres",
				Password:          "postgres",
				ConnectTimeout:    1,
				AllowPrivateHosts: true,
			},
			wantErr:   true,
			errString: "invalid port",
		},
		{
			name: "InvalidCredentials",
			config: postgres.Config{
				Host:              "localhost",
				Port:              connectorPort(),
				Database:          "braidplane",
				SSLMode:           "disable",
				User:              "invalid_user",
				Password:          "invalid_password",
				ConnectTimeout:    1,
				AllowPrivateHosts: true,
			},
			wantErr: true,
			errIs:   xerror.InvalidCredentials(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			conn, err := postgres.New(transportsecurity.WithPlaintext(ctx), tt.config)

			if tt.wantErr {
				require.Error(t, err)
				if tt.errIs != nil {
					require.ErrorIs(t, err, tt.errIs)
				}
				if tt.errString != "" {
					assert.Contains(t, err.Error(), tt.errString)
				}
				assert.Nil(t, conn)
			} else {
				require.NoError(t, err)
				require.NotNil(t, conn)
				defer func() {
					closeErr := conn.Close()
					assert.NoError(t, closeErr)
				}()
			}
		})
	}
}

func TestConnector_TestConnection(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	t.Parallel()

	ctx := context.Background()
	config := getTestConfig()

	conn, err := postgres.New(transportsecurity.WithPlaintext(ctx), config)
	require.NoError(t, err)
	require.NotNil(t, conn)
	defer func() {
		closeErr := conn.Close()
		assert.NoError(t, closeErr)
	}()

	// Test connection should succeed
	err = conn.TestConnection(ctx)
	assert.NoError(t, err)
}

func TestConnector_Execute(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	t.Parallel()

	ctx := context.Background()
	config := getTestConfig()

	conn, err := postgres.New(transportsecurity.WithPlaintext(ctx), config)
	require.NoError(t, err)
	require.NotNil(t, conn)
	defer func() {
		closeErr := conn.Close()
		assert.NoError(t, closeErr)
	}()

	// Create a temporary table for testing
	tableName := fmt.Sprintf("test_execute_%d", time.Now().UnixNano())
	createTableQuery := fmt.Sprintf(`
		CREATE TEMP TABLE %s (
			id SERIAL PRIMARY KEY,
			name VARCHAR(100) NOT NULL,
			value INTEGER
		)
	`, tableName)

	_, err = executeSQL(ctx, conn, createTableQuery, nil)
	require.NoError(t, err)

	tests := []struct {
		name         string
		query        string
		assertErr    func(t *testing.T, err error)
		assertResult func(t *testing.T, result *result.SQLResult)
	}{
		{
			name:  "InsertSingleRow",
			query: fmt.Sprintf("INSERT INTO %s (name, value) VALUES ('test1', 100)", tableName),
			assertResult: func(t *testing.T, result *result.SQLResult) {
				assert.Equal(t, 1, result.RowCount, "should affect 1 row")
				assert.Nil(
					t,
					result.LastInsertID,
					"PostgreSQL INSERT without RETURNING has no insert ID",
				)
				assert.Empty(t, result.Rows, "exec should not return rows")
				assert.Empty(t, result.ColumnNames, "exec should not have columns")
			},
		},
		{
			name: "InsertMultipleRows",
			query: fmt.Sprintf(
				"INSERT INTO %s (name, value) VALUES ('test2', 200), ('test3', 300)",
				tableName,
			),
			assertResult: func(t *testing.T, result *result.SQLResult) {
				assert.Equal(t, 2, result.RowCount, "should affect 2 rows")
				assert.Nil(
					t,
					result.LastInsertID,
					"PostgreSQL INSERT without RETURNING has no insert ID",
				)
				assert.Empty(t, result.Rows, "exec should not return rows")
				assert.Empty(t, result.ColumnNames, "exec should not have columns")
			},
		},
		{
			name:  "SelectAllRows",
			query: fmt.Sprintf("SELECT * FROM %s ORDER BY id", tableName),
			assertResult: func(t *testing.T, result *result.SQLResult) {
				assert.Equal(t, 3, result.RowCount, "should return 3 rows")
				assert.Len(t, result.Rows, 3, "rows slice should have 3 elements")
				assert.Nil(t, result.LastInsertID, "SELECT has no insert ID")
				assert.Equal(
					t,
					[]string{"id", "name", "value"},
					result.ColumnNames,
					"should have id, name, value columns",
				)
			},
		},
		{
			name:  "SelectWithFilter",
			query: fmt.Sprintf("SELECT * FROM %s WHERE value > 150", tableName),
			assertResult: func(t *testing.T, result *result.SQLResult) {
				assert.Equal(t, 2, result.RowCount, "should return 2 rows with value > 150")
				assert.Len(t, result.Rows, 2, "rows slice should have 2 elements")
				assert.Nil(t, result.LastInsertID, "SELECT has no insert ID")
				assert.Equal(
					t,
					[]string{"id", "name", "value"},
					result.ColumnNames,
					"should have id, name, value columns",
				)
			},
		},
		{
			name:  "UpdateRows",
			query: fmt.Sprintf("UPDATE %s SET value = 999 WHERE name = 'test1'", tableName),
			assertResult: func(t *testing.T, result *result.SQLResult) {
				assert.Equal(t, 1, result.RowCount, "should affect 1 row")
				assert.Nil(t, result.LastInsertID, "UPDATE has no insert ID")
				assert.Empty(t, result.Rows, "exec should not return rows")
				assert.Empty(t, result.ColumnNames, "exec should not have columns")
			},
		},
		{
			name:  "DeleteRows",
			query: fmt.Sprintf("DELETE FROM %s WHERE value = 200", tableName),
			assertResult: func(t *testing.T, result *result.SQLResult) {
				assert.Equal(t, 1, result.RowCount, "should delete 1 row")
				assert.Nil(t, result.LastInsertID, "DELETE has no insert ID")
				assert.Empty(t, result.Rows, "exec should not return rows")
				assert.Empty(t, result.ColumnNames, "exec should not have columns")
			},
		},
		{
			name:  "CountRows",
			query: fmt.Sprintf("SELECT COUNT(*) FROM %s", tableName),
			assertResult: func(t *testing.T, result *result.SQLResult) {
				assert.Equal(t, 1, result.RowCount, "COUNT query should return 1 row")
				assert.Len(t, result.Rows, 1, "rows slice should have 1 element")
				assert.Nil(t, result.LastInsertID, "SELECT has no insert ID")
				assert.Len(t, result.ColumnNames, 1, "COUNT query should have 1 column")
			},
		},
		{
			name:  "InvalidSQL",
			query: "SELECT * FROM non_existent_table",
			assertErr: func(t *testing.T, err error) {
				require.Error(t, err)
				require.ErrorIs(t, err, xerror.SourceSchemaReferenceInvalid())
			},
		},
		{
			name:  "MissingColumn",
			query: "SELECT synthetic_absent_column FROM (SELECT 1 AS present) AS fixture",
			assertErr: func(t *testing.T, err error) {
				require.ErrorIs(t, err, xerror.SourceSchemaReferenceInvalid())
			},
		},
		{
			name:  "SyntaxError",
			query: "SELCT * FRM invalid syntax",
			assertErr: func(t *testing.T, err error) {
				require.Error(t, err)
				require.ErrorIs(t, err, xerror.SourceQueryInvalid())
			},
		},
		{
			name:  "EmptyQuery",
			query: "",
			assertErr: func(t *testing.T, err error) {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "statement is empty")
			},
		},
	}

	// Subtests share connection and temp table, must run sequentially
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := executeSQL(ctx, conn, tt.query, nil)

			if tt.assertErr != nil {
				tt.assertErr(t, err)
				return
			}

			require.NoError(t, err)
			if tt.assertResult != nil {
				tt.assertResult(t, result)
			}
		})
	}

	// Verify final state with comprehensive assertions
	result, err := executeSQL(
		ctx,
		conn,
		fmt.Sprintf("SELECT * FROM %s ORDER BY id", tableName),
		nil,
	)
	require.NoError(t, err)
	assert.Equal(t, 2, result.RowCount, "Should have 2 rows remaining (test1 updated, test3)")
	assert.Len(t, result.Rows, 2, "Rows slice length should match RowCount")
	assert.ElementsMatch(
		t,
		[]string{"id", "name", "value"},
		result.ColumnNames,
		"Column names should match table schema",
	)

	// Verify row contents
	require.Len(t, result.Rows, 2)
	assert.Equal(t, "test1", result.Rows[0]["name"])

	// Values may be int64 or float64 depending on JSON marshaling
	value999 := result.Rows[0]["value"]
	switch v := value999.(type) {
	case int64:
		assert.Equal(t, int64(999), v, "test1 value should be updated to 999")
	case float64:
		assert.InEpsilon(t, 999.0, v, 0.000001, "test1 value should be updated to 999")
	default:
		t.Fatalf("unexpected type for value: %T", v)
	}

	assert.Equal(t, "test3", result.Rows[1]["name"])

	value300 := result.Rows[1]["value"]
	switch v := value300.(type) {
	case int64:
		assert.Equal(t, int64(300), v)
	case float64:
		assert.InEpsilon(t, 300.0, v, 0.000001)
	default:
		t.Fatalf("unexpected type for value: %T", v)
	}
}

func TestConnector_ExecuteReadOnlyUsesNativeTransaction(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	t.Parallel()

	ctx := context.Background()
	conn, err := postgres.New(transportsecurity.WithPlaintext(ctx), getTestConfig())
	require.NoError(t, err)
	defer func() { require.NoError(t, conn.Close()) }()

	tableName := fmt.Sprintf("test_read_only_%d", time.Now().UnixNano())
	_, err = executeSQL(
		ctx,
		conn,
		fmt.Sprintf("CREATE TABLE %s (id INTEGER PRIMARY KEY, value INTEGER NOT NULL)", tableName),
		nil,
	)
	require.NoError(t, err)
	defer func() {
		_, cleanupErr := executeSQL(ctx, conn, "DROP TABLE "+tableName, nil)
		assert.NoError(t, cleanupErr)
	}()

	_, err = executeSQL(
		ctx,
		conn,
		fmt.Sprintf("INSERT INTO %s (id, value) VALUES (1, 10)", tableName),
		nil,
	)
	require.NoError(t, err)

	readResult, err := executeSQLWithLimits(
		ctx,
		conn,
		"SELECT value FROM "+tableName+" WHERE id = 1",
		nil,
		types.ExecutionLimits{ReadOnly: true},
	)
	require.NoError(t, err)
	require.EqualValues(t, 10, readResult.Rows[0]["value"])

	transactionMode, err := executeSQLWithLimits(
		ctx,
		conn,
		"SELECT current_setting('transaction_read_only') AS transaction_read_only",
		nil,
		types.ExecutionLimits{ReadOnly: true},
	)
	require.NoError(t, err)
	require.Equal(t, "on", transactionMode.Rows[0]["transaction_read_only"])

	_, err = executeSQLWithLimits(
		ctx,
		conn,
		"UPDATE "+tableName+" SET value = 20 WHERE id = 1",
		nil,
		types.ExecutionLimits{ReadOnly: true},
	)
	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr)
	require.Equal(t, "25006", pgErr.Code)

	verifyResult, err := executeSQL(
		ctx,
		conn,
		"SELECT value FROM "+tableName+" WHERE id = 1",
		nil,
	)
	require.NoError(t, err)
	require.EqualValues(t, 10, verifyResult.Rows[0]["value"])
}

func TestIntrospectSchemaSingleConnection(t *testing.T) {
	if testing.Short() {
		t.Skip("requires the seeded PostgreSQL fixture")
	}
	// Run before parallel tests can drop a table between listing it and
	// reading its columns on the same connection.

	config := getTestConfig()
	config.MaxConns = 1 // Match the pinned private PostgreSQL endpoint.
	conn, err := postgres.New(transportsecurity.WithPlaintext(t.Context()), config)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, conn.Close()) })

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	schema, err := conn.IntrospectSchema(ctx)
	require.NoError(t, err)
	requireSeededSchema(t, schema)
}

func TestConnector_IntrospectSchema(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	t.Parallel()

	ctx := context.Background()
	config := getTestConfig()

	conn, err := postgres.New(transportsecurity.WithPlaintext(ctx), config)
	require.NoError(t, err)
	require.NotNil(t, conn)
	defer func() {
		closeErr := conn.Close()
		assert.NoError(t, closeErr)
	}()

	schema, err := conn.IntrospectSchema(ctx)
	require.NoError(t, err)
	requireSeededSchema(t, schema)
}

func requireSeededSchema(t *testing.T, schema *sqlconnector.Schema) {
	t.Helper()
	require.NotNil(t, schema)
	require.NotNil(t, schema.Tables)

	// Build table map for easier lookup
	tableMap := make(map[string]*sqlconnector.Table)
	for i := range schema.Tables {
		tableMap[schema.Tables[i].Name] = &schema.Tables[i]
	}

	// Parallel tests can drop their own tables between the table and column
	// queries. Only the tables seeded by init.sql are guaranteed to persist.
	expectedTables := []string{"users", "products", "orders", "order_items"}
	for _, tableName := range expectedTables {
		table, exists := tableMap[tableName]
		require.True(t, exists, "Expected table %s to exist", tableName)
		require.NotEmpty(t, table.Columns, "Table %s should have columns", tableName)
	}

	// Verify users table structure
	usersTable := tableMap["users"]
	require.NotNil(t, usersTable)
	userColumns := make(map[string]string)
	for _, col := range usersTable.Columns {
		userColumns[col.Name] = col.Type
	}
	assert.Contains(t, userColumns, "id")
	assert.Contains(t, userColumns, "email")
	assert.Contains(t, userColumns, "full_name")
	assert.Contains(t, userColumns, "age")
	assert.Contains(t, userColumns, "is_active")
	assert.Contains(t, userColumns, "balance")
	assert.Contains(t, userColumns, "created_at")

	// Verify products table structure
	productsTable := tableMap["products"]
	require.NotNil(t, productsTable)
	productColumns := make(map[string]string)
	for _, col := range productsTable.Columns {
		productColumns[col.Name] = col.Type
	}
	assert.Contains(t, productColumns, "id")
	assert.Contains(t, productColumns, "sku")
	assert.Contains(t, productColumns, "name")
	assert.Contains(t, productColumns, "price")
	assert.Contains(t, productColumns, "stock_quantity")

	// Verify all tables have proper structure
	for _, table := range schema.Tables {
		assert.NotEmpty(t, table.Name)
		assert.NotNil(t, table.Columns)
		for _, col := range table.Columns {
			assert.NotEmpty(t, col.Name)
			assert.NotEmpty(t, col.Type)
		}
	}
}

func TestConnector_SchemaRechecksBeforeColumns(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	ctx := t.Context()
	conn, err := postgres.New(transportsecurity.WithPlaintext(ctx), getTestConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

	denied := xerror.Forbidden(xerror.DataSource)
	var checks int
	ctx = providercall.WithCheck(ctx, func(context.Context) error {
		checks++
		if checks > 3 {
			return denied
		}
		return nil
	})
	schema, err := conn.IntrospectSchema(ctx)
	require.ErrorIs(t, err, denied)
	require.Nil(t, schema)
	require.Equal(t, 4, checks, "the table query checks preparation and execution before the column lookup")
}

func TestConnector_QueuedAuthorityPreventsStatementOnAnOpenPool(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	ctx := transportsecurity.WithPlaintext(t.Context())
	conn, err := postgres.New(ctx, getTestConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	_, err = conn.ExecuteStatement(ctx, "CREATE TABLE fixture_queued_provider_dispatch (id integer)", nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_, err := conn.ExecuteStatement(cleanupCtx, "DROP TABLE fixture_queued_provider_dispatch", nil)
		require.NoError(t, err)
	})
	revoked := xerror.Forbidden(xerror.DataSource).Detail("synthetic run grant revoked")
	denied := providercall.WithCheck(ctx, func(context.Context) error { return revoked })
	_, err = executeSQL(denied, conn, "INSERT INTO fixture_queued_provider_dispatch VALUES (1)", nil)
	require.ErrorIs(t, err, revoked)
	const preparedInsert = "INSERT INTO fixture_queued_provider_dispatch VALUES ({{id}})"
	var checks int
	deniedAfterPrepare := providercall.WithCheck(ctx, func(context.Context) error {
		checks++
		if checks == 3 {
			return revoked
		}
		return nil
	})
	_, err = executeSQL(deniedAfterPrepare, conn, preparedInsert, map[string]any{"id": 3})
	require.ErrorIs(t, err, revoked)
	require.Equal(t, 3, checks)
	allowed := providercall.WithCheck(ctx, func(context.Context) error { return nil })
	_, err = executeSQL(allowed, conn, preparedInsert, map[string]any{"id": 2})
	require.NoError(t, err)
	rows, err := executeSQL(allowed, conn, "SELECT id FROM fixture_queued_provider_dispatch ORDER BY id", nil)
	require.NoError(t, err)
	require.Len(t, rows.Rows, 1)
	require.EqualValues(t, 2, rows.Rows[0]["id"])
}

func TestConnector_ExecuteReturnsRowLimitViolation(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, err := postgres.New(transportsecurity.WithPlaintext(ctx), getTestConfig())
	require.NoError(t, err)
	require.NotNil(t, conn)
	defer func() {
		closeErr := conn.Close()
		assert.NoError(t, closeErr)
	}()

	_, err = executeSQLWithLimits(
		ctx,
		conn,
		"SELECT * FROM (VALUES (1), (2)) AS limited_rows(id)",
		nil,
		types.ExecutionLimits{MaxResultRows: 1},
	)
	require.ErrorIs(t, err, xerror.ExecutionRowLimitExceeded())
}

func TestConnector_Close(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	t.Parallel()

	ctx := context.Background()
	config := getTestConfig()

	conn, err := postgres.New(transportsecurity.WithPlaintext(ctx), config)
	require.NoError(t, err)
	require.NotNil(t, conn)

	// Close should succeed
	err = conn.Close()
	require.NoError(t, err)

	// Operations after close should fail
	err = conn.TestConnection(ctx)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "closed")
}

func TestConnector_ConcurrentQueries(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	t.Parallel()

	ctx := context.Background()
	config := getTestConfig()

	conn, err := postgres.New(transportsecurity.WithPlaintext(ctx), config)
	require.NoError(t, err)
	require.NotNil(t, conn)
	defer func() {
		closeErr := conn.Close()
		assert.NoError(t, closeErr)
	}()

	// Create a regular table (temp tables are session-specific and won't work with connection pool)
	tableName := fmt.Sprintf("test_concurrent_%d", time.Now().UnixNano())
	createTableQuery := fmt.Sprintf(`
		CREATE TABLE %s (
			id SERIAL PRIMARY KEY,
			value INTEGER NOT NULL
		)
	`, tableName)

	_, err = executeSQL(ctx, conn, createTableQuery, nil)
	require.NoError(t, err)

	// Ensure cleanup
	defer func() {
		dropQuery := fmt.Sprintf("DROP TABLE IF EXISTS %s", tableName)
		_, _ = executeSQL(ctx, conn, dropQuery, nil)
	}()

	// Execute concurrent inserts
	const numConcurrent = 10
	var wg sync.WaitGroup
	errChan := make(chan error, numConcurrent)

	for i := range numConcurrent {
		wg.Add(1)
		go func(value int) {
			defer wg.Done()
			query := fmt.Sprintf("INSERT INTO %s (value) VALUES (%d)", tableName, value)
			_, execErr := executeSQL(ctx, conn, query, nil)
			if execErr != nil {
				errChan <- execErr
			}
		}(i)
	}

	wg.Wait()
	close(errChan)

	// Check for errors
	for execErr := range errChan {
		t.Errorf("Concurrent query failed: %v", execErr)
	}

	// Verify all rows were inserted
	countQuery := fmt.Sprintf("SELECT COUNT(*) FROM %s", tableName)
	result, err := executeSQL(ctx, conn, countQuery, nil)
	require.NoError(t, err)
	require.Equal(t, 1, result.RowCount)
	require.NotEmpty(t, result.Rows)

	// Get count from the result map
	count := 0
	for _, v := range result.Rows[0] {
		switch val := v.(type) {
		case float64:
			count = int(val)
		case int64:
			count = int(val)
		case int:
			count = val
		case string:
			_, _ = fmt.Sscanf(val, "%d", &count)
		default:
			// Try sql.Scanner interface
			if scanner, ok := val.(sql.Scanner); ok {
				var scanVal int64
				err := scanner.Scan(&scanVal)
				require.NoError(t, err)
				count = int(scanVal)
			}
		}
		break // Only need the first (and only) column
	}

	assert.Equal(t, numConcurrent, count)
}

func TestConnector_ExecuteNativeInputWriteCounts(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	t.Parallel()
	conn, err := postgres.New(transportsecurity.WithPlaintext(t.Context()), getTestConfig())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, conn.Close()) })
	table := fmt.Sprintf("test_input_write_%d", time.Now().UnixNano())
	_, err = executeSQL(t.Context(), conn, "CREATE TABLE "+table+" (id BIGINT PRIMARY KEY)", nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, dropErr := executeSQL(context.Background(), conn, "DROP TABLE "+table, nil)
		assert.NoError(t, dropErr)
	})
	params := map[string]any{
		sinkbinding.InternalInputRows:    []map[string]any{{"id": int64(1)}, {"id": int64(2)}, {"id": int64(3)}},
		sinkbinding.InternalInputColumns: []string{"id"},
		"returning":                      int64(0),
	}
	statement := "INSERT INTO " + table + " (id) SELECT id + {{returning}} FROM input ON CONFLICT (id) DO UPDATE SET id = EXCLUDED.id"
	for _, returning := range []bool{false, true} {
		t.Run(fmt.Sprintf("returning=%t", returning), func(t *testing.T) {
			query := statement
			if returning {
				query += " RETURNING id"
			}
			got, execErr := executeSQL(t.Context(), conn, query, params)
			require.NoError(t, execErr)
			require.Equal(t, 3, got.RowCount)
			if returning {
				require.Len(t, got.Rows, 3)
			} else {
				require.Empty(t, got.Rows)
			}
		})
	}
	got, err := executeSQL(t.Context(), conn, "SELECT id FROM input ORDER BY id", params)
	require.NoError(t, err)
	require.Len(t, got.Rows, 3)
	_, err = executeSQLWithLimits(t.Context(), conn, statement, params, types.ExecutionLimits{ReadOnly: true})
	require.Error(t, err)
}

func TestNativeInputKeepsMixedNumbersInEitherOrder(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	t.Parallel()
	conn, err := postgres.New(transportsecurity.WithPlaintext(t.Context()), getTestConfig())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, conn.Close()) })

	exact, err := decimal.Parse("12345678901234567890.123456789")
	require.NoError(t, err)
	const query = `SELECT pg_typeof(min(amount))::text AS input_type,
		string_agg(amount::text, ',' ORDER BY amount) AS amounts FROM input`
	for _, tc := range []struct {
		name          string
		first, second any
		wantType      string
		want          string
	}{
		{"whole and fractional prices", 10.0, 12.25, "double precision", "10,12.25"},
		{"large integer and fraction", int64(9007199254740993), 1.25, "numeric", "1.25,9007199254740993"},
		{"unsigned above bigint", int64(1), uint64(18446744073709551615), "numeric", "1,18446744073709551615"},
		{"JSON integers", json.Number("1"), json.Number("2"), "numeric", "1,2"},
		{"JSON and native integers", json.Number("9007199254740993"), int64(1), "bigint", "1,9007199254740993"},
		{"explicit decimal", exact, int64(1), "numeric", "1,12345678901234567890.123456789"},
		{"float at bigint minimum", -0x1p63, int64(1), "numeric", "-9223372036854776000,1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := []map[string]any{{"amount": tc.first}, {"amount": tc.second}}
			for range 2 {
				got, err := executeSQL(t.Context(), conn, query, map[string]any{
					sinkbinding.InternalInputRows:    rows,
					sinkbinding.InternalInputColumns: []string{"amount"},
				})
				if assert.NoError(t, err) {
					require.Len(t, got.Rows, 1)
					assert.Equal(t, tc.wantType, got.Rows[0]["input_type"])
					assert.Equal(t, tc.want, got.Rows[0]["amounts"])
				}
				rows[0], rows[1] = rows[1], rows[0]
			}
		})
	}
}

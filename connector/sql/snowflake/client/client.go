package client

import (
	"context"
	"crypto/x509"
	stdsql "database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"net"
	"strings"
	"time"

	"github.com/snowflakedb/gosnowflake/v2"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/snowflakewif"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// Snowflake verification includes session setup and a warehouse-backed grants query.
const defaultConnectTimeoutSeconds = 30

const (
	maxOpenConnections    = 5
	maxIdleConnections    = 2
	maxSchemaColumns      = 10_000
	connectionMaxIdleTime = 5 * time.Minute
	connectionMaxLifetime = 30 * time.Minute
)

const listColumnsSQL = `
SELECT table_schema, table_name, column_name, data_type, is_nullable
FROM %s
WHERE table_schema = ?
ORDER BY table_schema, table_name, ordinal_position
LIMIT %d`

var (
	listColumnsQuery          = fmt.Sprintf(listColumnsSQL, "information_schema.columns", maxSchemaColumns+1)
	delegatedListColumnsQuery = fmt.Sprintf(listColumnsSQL, "IDENTIFIER(?)", maxSchemaColumns+1)
)

type Config struct {
	WIFObjects     []snowflakewif.ObjectGrant            `json:"wif_objects,omitempty"`
	Account        string                                `json:"account" validate:"required"`
	Warehouse      string                                `json:"warehouse" validate:"required"`
	Database       string                                `json:"database" validate:"required"`
	Schema         string                                `json:"schema" validate:"required"`
	Role           string                                `json:"role,omitempty"`
	ConnectTimeout int                                   `json:"connect_timeout,omitempty"`
	WIFTokenFile   string                                `json:"_wif_token_file,omitempty"`
	WIFTokenSource func(context.Context) (string, error) `json:"-"`
}

type Credentials struct {
	AuthType string `json:"auth_type" validate:"required"`
	Username string `json:"username,omitempty"`
	Password string `json:"password,omitempty"`
}

const (
	AuthTypePassword         = "password"
	AuthTypeWorkloadIdentity = "workload_identity"
)

type Column struct {
	Schema, Table, Name, DataType, IsNullable string
}

type Result struct {
	Rows        []map[string]any
	ColumnNames []string
	RowCount    int
}

// RowScanner consumes rows synchronously under the adapter's resource policy.
type RowScanner func(*stdsql.Rows) (Result, error)

type Client struct {
	db                    *stdsql.DB
	connectTimeoutSeconds int
	schema                string
	wifSetup              *snowflakewif.Setup
	delegated             *delegatedTransport
}

func New(ctx context.Context, config Config, credentials Credentials) (*Client, error) {
	schemaOnly, _ := ctx.Value(delegatedSchemaKey{}).(bool)
	read, _ := ctx.Value(savedReadKey{}).(*SavedRead)
	guarded := schemaOnly || read != nil
	if providercall.HasCheck(ctx) != guarded || schemaOnly && read != nil ||
		read != nil && (read.Account != config.Account || read.Database != config.Database || read.Schema != config.Schema) {
		return nil, xerror.Forbidden(xerror.DataSource).Detail("Snowflake does not support delegated dispatch")
	}
	if strings.TrimSpace(config.Account) == "" ||
		strings.TrimSpace(config.Warehouse) == "" ||
		strings.TrimSpace(config.Database) == "" ||
		strings.TrimSpace(config.Schema) == "" {
		return nil, xerror.InvalidInput(xerror.DataSource).Detail(
			"account, warehouse, database, and schema are required",
		)
	}
	if config.ConnectTimeout <= 0 {
		config.ConnectTimeout = defaultConnectTimeoutSeconds
	}
	driverConfig, err := newDriverConfig(config, credentials)
	if err != nil {
		return nil, err
	}
	return openClient(ctx, config, credentials, driverConfig, guarded, publicSchemaDial, nil)
}

func openClient(ctx context.Context, config Config, credentials Credentials, driverConfig *gosnowflake.Config, guarded bool, dial schemaDial, roots *x509.CertPool) (*Client, error) {
	client := &Client{connectTimeoutSeconds: config.ConnectTimeout, schema: config.Schema}
	if guarded {
		if driverConfig.Authenticator == gosnowflake.AuthTypeWorkloadIdentityFederation && config.WIFTokenSource == nil {
			return nil, xerror.Forbidden(xerror.DataSource).Detail("Delegated Snowflake sessions require a customer workload identity")
		}
		driverConfig.LoginTimeout = time.Duration(config.ConnectTimeout) * time.Second
		transport, err := newDelegatedTransport(ctx, driverConfig, dial, roots)
		if err != nil {
			return nil, err
		}
		client.delegated = transport
	}
	driverConnector := gosnowflake.NewConnector(gosnowflake.SnowflakeDriver{}, *driverConfig)
	if strings.TrimSpace(credentials.AuthType) == AuthTypeWorkloadIdentity && config.WIFTokenSource != nil {
		driverConnector = &workloadConnector{config: *driverConfig, token: config.WIFTokenSource, authority: client.delegated}
	}
	db := stdsql.OpenDB(driverConnector)
	db.SetMaxOpenConns(maxOpenConnections)
	db.SetMaxIdleConns(maxIdleConnections)
	db.SetConnMaxIdleTime(connectionMaxIdleTime)
	db.SetConnMaxLifetime(connectionMaxLifetime)
	client.db = db
	if guarded {
		return client, nil
	}
	timeoutCtx, cancel := context.WithTimeout(ctx, time.Duration(config.ConnectTimeout)*time.Second)
	defer cancel()
	if err := db.PingContext(timeoutCtx); err != nil {
		_ = db.Close()
		return nil, mapConnectionError(err, credentials.AuthType)
	}
	if credentials.AuthType == AuthTypeWorkloadIdentity && config.WIFTokenSource != nil {
		client.wifSetup = &snowflakewif.Setup{Warehouse: config.Warehouse, Database: config.Database, Schema: config.Schema, Role: config.Role, Objects: config.WIFObjects}
	}
	return client, nil
}

func newDriverConfig(config Config, credentials Credentials) (*gosnowflake.Config, error) {
	if err := ValidateCredentials(credentials); err != nil {
		return nil, err
	}
	driverConfig := &gosnowflake.Config{
		Protocol: "https",
		Account:  config.Account, User: credentials.Username, Password: credentials.Password,
		Warehouse: config.Warehouse, Database: config.Database, Schema: config.Schema, Role: config.Role,
	}
	switch strings.TrimSpace(credentials.AuthType) {
	case AuthTypePassword:
		driverConfig.Authenticator = gosnowflake.AuthTypeSnowflake
	case AuthTypeWorkloadIdentity:
		if strings.TrimSpace(config.WIFTokenFile) == "" && config.WIFTokenSource == nil {
			return nil, xerror.Unavailable(xerror.DataSource).Detail(
				"Snowflake workload identity is not configured for this runtime",
			)
		}
		driverConfig.Authenticator = gosnowflake.AuthTypeWorkloadIdentityFederation
		driverConfig.WorkloadIdentityProvider = "OIDC"
		driverConfig.TokenFilePath = config.WIFTokenFile
		if config.WIFTokenSource != nil {
			driverConfig.TokenFilePath = ""
		}
	}
	if err := driverConfig.Validate(); err != nil {
		return nil, xerror.InvalidInput(xerror.DataSource).With(err)
	}
	return driverConfig, nil
}

// A new physical session must fetch its own identity; a long-running SQL
// operation can outlive the JWT used to open its first session.
type workloadConnector struct {
	config    gosnowflake.Config
	token     func(context.Context) (string, error)
	authority *delegatedTransport
}

func (c *workloadConnector) Connect(ctx context.Context) (driver.Conn, error) {
	if c.authority != nil {
		ctx = providercall.WithCheck(ctx, func(context.Context) error { return c.authority.check() })
	}
	if err := providercall.CheckDispatch(ctx); err != nil {
		return nil, err
	}
	token, err := c.token(ctx)
	if err != nil {
		return nil, err
	}
	if token == "" {
		return nil, xerror.Unavailable(xerror.DataSource).Detail("Snowflake runtime identity is unavailable")
	}
	if err := providercall.CheckDispatch(ctx); err != nil {
		return nil, err
	}
	config := c.config
	config.Token = token
	config.TokenFilePath = ""
	conn, err := gosnowflake.NewConnector(gosnowflake.SnowflakeDriver{}, config).Connect(ctx)
	if err != nil {
		return nil, mapConnectionError(err, AuthTypeWorkloadIdentity)
	}
	return conn, nil
}

func (c *workloadConnector) Driver() driver.Driver { return gosnowflake.SnowflakeDriver{} }

// ValidateCredentials enforces the persisted Snowflake authentication shape.
func ValidateCredentials(credentials Credentials) error {
	switch strings.TrimSpace(credentials.AuthType) {
	case AuthTypePassword:
		if strings.TrimSpace(credentials.Username) == "" || credentials.Password == "" {
			return xerror.InvalidCredentials().Detail(
				"Snowflake username and password are required for password authentication",
			)
		}
	case AuthTypeWorkloadIdentity:
		if strings.TrimSpace(credentials.Username) != "" || credentials.Password != "" {
			return xerror.InvalidCredentials().Detail(
				"Snowflake workload identity must not include username or password",
			)
		}
	default:
		return xerror.InvalidCredentials().Detail(
			"Snowflake auth_type must be password or workload_identity",
		)
	}
	return nil
}

func mapStartupError(err error) error {
	return mapProviderError(err, xerror.Unexpected(), "Snowflake connection failed")
}

func mapConnectionError(err error, authType string) error {
	mapped := mapStartupError(err)
	if strings.TrimSpace(authType) == AuthTypeWorkloadIdentity && xerror.Is(mapped, xerror.InvalidCredentials()) {
		detail := "Snowflake rejected workload identity authentication. Check the connection's issuer, subject, audience, and Snowflake authentication policy."
		return xerror.InvalidCredentials().WithPublicDetail(detail).Detail(detail)
	}
	return mapped
}

func mapProviderError(err error, fallback *xerror.Error, safeDetail string) error {
	var localErr *xerror.Error
	if xerror.As(err, &localErr) {
		return err
	}

	var providerErr *gosnowflake.SnowflakeError
	if xerror.As(err, &providerErr) {
		// gosnowflake reports failed logins under 08004, including role
		// and account errors. Only 390100 identifies a rejected identity.
		const rejectedIdentity = 390100
		if providerErr.SQLState == "28000" ||
			providerErr.SQLState == gosnowflake.SQLStateConnectionRejected && providerErr.Number == rejectedIdentity {
			return xerror.InvalidCredentials().Detail("Snowflake credentials were rejected")
		}
		return fallback.Detail(safeDetail)
	}
	return fallback.Detail(safeDetail)
}

type mergeInputCount struct{}

// WithMergeInputCount requires a MERGE receipt accounting for every supplied row.
// The adapter only uses this for unconditional update-or-insert statements.
func WithMergeInputCount(ctx context.Context, count int) context.Context {
	return context.WithValue(ctx, mergeInputCount{}, count)
}

func unconfirmedWrite(ctx context.Context) error {
	if _, ok := ctx.Value(mergeInputCount{}).(int); ok {
		return writegate.ErrAcknowledgementUncertain.WithPublicDetail("Snowflake did not confirm the merge. Compare the destination with the input before retrying.")
	}
	return writegate.ErrAcknowledgementUncertain.WithPublicDetail("Snowflake did not confirm the append. Compare the destination with the input before retrying.")
}

func mapAppendError(ctx context.Context, err error) error {
	if sinkbinding.IsSinkExecution(ctx) {
		var networkErr net.Error
		var providerErr *gosnowflake.SnowflakeError
		if xerror.Is(err, context.Canceled) || xerror.Is(err, context.DeadlineExceeded) ||
			xerror.Is(err, io.EOF) || xerror.Is(err, io.ErrUnexpectedEOF) || xerror.As(err, &networkErr) ||
			(xerror.As(err, &providerErr) && providerErr.Number == gosnowflake.ErrFailedToPostQuery) {
			return unconfirmedWrite(ctx)
		}
	}
	return mapProviderError(err, xerror.Unexpected(), "Snowflake query failed")
}

func (c *Client) Close() error {
	if c.delegated != nil {
		defer c.delegated.stop(nil)
		defer c.delegated.CloseIdleConnections()
	}
	if err := c.db.Close(); err != nil {
		return mapProviderError(
			err, xerror.Unavailable(xerror.DataSource), "Snowflake connection close failed",
		)
	}
	return nil
}

func (c *Client) TestConnection(ctx context.Context) error {
	if c.delegated != nil {
		return xerror.Forbidden(xerror.DataSource).Detail("Delegated Snowflake sessions cannot test connections")
	}
	timeoutCtx, cancel := context.WithTimeout(
		ctx, time.Duration(c.connectTimeoutSeconds)*time.Second,
	)
	defer cancel()
	if c.wifSetup != nil {
		err := c.verifySetup(timeoutCtx)
		if err != nil && timeoutCtx.Err() != nil {
			detail := "Snowflake verification was canceled. Retry Verify."
			if xerror.Is(timeoutCtx.Err(), context.DeadlineExceeded) {
				detail = "Snowflake verification timed out. Retry Verify or increase the connection timeout; this does not establish that grants are missing."
			}
			return xerror.Unavailable(xerror.DataSource).With(timeoutCtx.Err()).Detail(detail).WithPublicDetail(detail)
		}
		return err
	}
	if err := c.db.PingContext(timeoutCtx); err != nil {
		return mapProviderError(
			err, xerror.Unavailable(xerror.DataSource), "Snowflake connection test failed",
		)
	}
	return nil
}

func (c *Client) Execute(
	ctx context.Context, statement string, args []any, query bool, scanRows RowScanner,
) (Result, error) {
	var read *SavedRead
	if c.delegated != nil {
		read = c.delegated.read
		if read == nil || !query || statement != read.Original {
			return Result{}, xerror.Forbidden(xerror.DataSource).Detail("Statement is outside the authorized Snowflake saved query")
		}
	}
	if query && scanRows == nil {
		return Result{}, xerror.Unexpected().Detail("Snowflake row scanner is required")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	queryRows := c.db.QueryContext
	if read != nil {
		if err := c.delegated.check(); err != nil {
			return Result{}, err
		}
		//nolint:contextcheck // A provider refusal also stops driver retries during the authorized read.
		stop := context.AfterFunc(c.delegated.ctx, cancel)
		defer stop()
		conn, err := c.db.Conn(ctx)
		if err != nil {
			return Result{}, mapProviderError(c.providerError(err), xerror.Unexpected(), "Snowflake login failed")
		}
		defer func() { _ = conn.Close() }()
		reference, err := read.reference(ctx, conn)
		if err != nil {
			return Result{}, mapProviderError(c.providerError(err), xerror.Unexpected(), "Snowflake table reference failed")
		}
		queryRows, statement, args = conn.QueryContext, read.Referencing, append([]any{reference}, args...)
	}
	if !query {
		if sinkbinding.IsSinkExecution(ctx) {
			return c.writeRows(ctx, statement, args)
		}
		execResult, err := c.db.ExecContext(ctx, statement, args...)
		if err != nil {
			return Result{}, mapAppendError(ctx, err)
		}
		rowsAffected, _ := execResult.RowsAffected()
		return Result{Rows: []map[string]any{}, ColumnNames: []string{}, RowCount: int(rowsAffected)}, nil
	}
	rows, err := queryRows(ctx, statement, args...)
	if err != nil {
		return Result{}, mapProviderError(c.providerError(err), xerror.Unexpected(), "Snowflake query failed")
	}
	defer func() { _ = rows.Close() }()
	providerResult, err := scanRows(rows)
	if err != nil {
		cancel()
	}
	if err == nil {
		err = rows.Err()
	}
	if err != nil {
		for _, limitErr := range []error{xerror.ExecutionRowLimitExceeded(), xerror.ExecutionResponseSizeExceeded()} {
			if xerror.Is(err, limitErr) {
				return Result{}, limitErr
			}
		}
		return Result{}, c.providerError(xerror.Unexpected().Detail("Snowflake result decoding failed"))
	}
	if c.delegated != nil {
		if err := c.delegated.check(); err != nil {
			return Result{}, err
		}
	}
	return providerResult, nil
}

func (c *Client) ListColumns(ctx context.Context) ([]Column, error) {
	statement, args := listColumnsQuery, []any{c.schema}
	if c.delegated != nil {
		if c.delegated.read != nil {
			return nil, xerror.Forbidden(xerror.DataSource).Detail("Snowflake saved queries cannot refresh the schema")
		}
		if err := c.delegated.check(); err != nil {
			return nil, err
		}
		callCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		//nolint:contextcheck // A provider refusal also stops driver retries during the catalog read.
		stop := context.AfterFunc(c.delegated.ctx, cancel)
		defer stop()
		ctx = callCtx
		statement = delegatedListColumnsQuery
		args = []any{snowflakewif.QuoteIdentifier(c.delegated.session.DatabaseName) + ".INFORMATION_SCHEMA.COLUMNS", c.schema}
	}
	rows, err := c.db.QueryContext(ctx, statement, args...)
	if err != nil {
		return nil, mapProviderError(c.providerError(err), xerror.Unexpected(), "Snowflake schema query failed")
	}
	defer func() { _ = rows.Close() }()
	var columns []Column
	for rows.Next() {
		var column Column
		if err := rows.Scan(&column.Schema, &column.Table, &column.Name, &column.DataType, &column.IsNullable); err != nil {
			return nil, mapProviderError(err, xerror.Unexpected(), "Snowflake schema result decoding failed")
		}
		if c.delegated != nil && column.Schema != c.schema {
			return nil, xerror.Forbidden(xerror.DataSource).Detail("Snowflake catalog result is outside the saved schema")
		}
		columns = append(columns, column)
		if len(columns) > maxSchemaColumns {
			detail := fmt.Sprintf(
				"Snowflake schema exceeds the %d-column introspection limit",
				maxSchemaColumns,
			)
			return nil, xerror.ExecutionUnavailable().WithPublicDetail(detail).Detail(detail)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, mapProviderError(c.providerError(err), xerror.Unexpected(), "Snowflake schema result iteration failed")
	}
	if c.delegated != nil {
		if err := c.delegated.check(); err != nil {
			return nil, err
		}
	}
	return columns, nil
}

func (c *Client) providerError(err error) error {
	if c.delegated != nil {
		if cause := context.Cause(c.delegated.ctx); cause != nil {
			return xerror.Wrapf("Snowflake provider request: %w", cause)
		}
	}
	return err
}

// writeRows reads the sink result directly. RowsAffected can return zero
// both for a missing row set and for a SELECT that matched no rows.
func (c *Client) writeRows(ctx context.Context, statement string, args []any) (Result, error) {
	rows, err := c.db.QueryContext(ctx, statement, args...)
	if err != nil {
		return Result{}, mapAppendError(ctx, err)
	}
	defer func() { _ = rows.Close() }()

	columns, err := rows.Columns()
	if err != nil || !rows.Next() {
		return Result{}, unconfirmedWrite(ctx)
	}
	var count int
	if expected, merge := ctx.Value(mergeInputCount{}).(int); merge {
		var inserted, updated int
		if len(columns) != 2 || !strings.EqualFold(columns[0], "number of rows inserted") || !strings.EqualFold(columns[1], "number of rows updated") ||
			rows.Scan(&inserted, &updated) != nil || inserted < 0 || updated < 0 || inserted > expected || updated != expected-inserted {
			return Result{}, unconfirmedWrite(ctx)
		}
		count = expected
	} else if len(columns) != 1 || !strings.EqualFold(columns[0], "number of rows inserted") || rows.Scan(&count) != nil || count < 0 {
		return Result{}, unconfirmedWrite(ctx)
	}
	if rows.Next() || rows.NextResultSet() || rows.Err() != nil {
		return Result{}, unconfirmedWrite(ctx)
	}
	return Result{Rows: []map[string]any{}, ColumnNames: []string{}, RowCount: count}, nil
}

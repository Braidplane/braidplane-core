package postgres

import (
	"context"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	sqlconnector "github.com/Braidplane/braidplane-core/connector/sql"
	"github.com/Braidplane/braidplane-core/connector/sql/postgres/internal/pgoutput"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/dbpool"
	"github.com/Braidplane/braidplane-core/pkg/hostguard"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

var errCaptureSource = xerror.New(xerror.KindInvalidInput, "POSTGRES_CAPTURE_SOURCE", "PostgreSQL capture requires an authorized enrolled source")

// CaptureSource comes from the operator's enrollment. Never construct it
// from statement parameters or a replay payload.
type CaptureSource struct {
	Schema, Table, Publication, Slot string
	SystemID                         uint64
	Digest                           [32]byte
}

// CaptureResult keeps the checkpoint separate from the SQL result.
type CaptureResult struct {
	Result result.SQLResult
	End    uint64 `json:"-"`
	Data   []byte `json:"-"`
}

// ReadCapture runs outside the SQL pool. The runner must acquire the claim
// in progress and return only the authenticated committed position. Keep
// that claim through delivery, or discard it on failure or an empty result.
func ReadCapture(ctx context.Context, c Config, s CaptureSource, limits types.ExecutionLimits, progress func(context.Context) (uint64, error)) (CaptureResult, error) {
	if !providercall.HasCheck(ctx) || progress == nil || s.SystemID == 0 || s.Digest == [32]byte{} ||
		s.Slot == "" || s.Schema == "" || s.Table == "" || s.Publication == "" {
		return CaptureResult{}, errCaptureSource
	}
	timeout := 30 * time.Second
	if limits.ConnectorTimeout > 0 && limits.ConnectorTimeout < timeout {
		timeout = limits.ConnectorTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if c.Authorize != nil {
		parent := ctx
		ctx = providercall.WithCheck(ctx, func(_ context.Context) error {
			if err := providercall.Check(parent); err != nil {
				return err
			}
			// Authorize can itself call providercall.Check. Keep the original callback.
			return c.Authorize(parent)
		})
	}
	cfg, err := captureConfig(ctx, c)
	if err != nil {
		return CaptureResult{}, err
	}
	guard, err := openCapture(ctx, cfg)
	if err != nil {
		return CaptureResult{}, err
	}
	defer func() { _ = guard.Close(ctx) }()
	if err := providercall.CheckDispatch(ctx); err != nil {
		return CaptureResult{}, err
	}
	tx, err := guard.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return CaptureResult{}, mapPostgresError(err)
	}
	relation, err := pgoutput.InspectRelation(ctx, tx, s.Publication, s.Schema, s.Table)
	closeErr := tx.Rollback(ctx)
	if err != nil {
		return CaptureResult{}, err
	}
	if closeErr != nil {
		return CaptureResult{}, mapPostgresError(closeErr)
	}

	stream, err := openCapture(ctx, cfg)
	if err != nil {
		return CaptureResult{}, err
	}
	rows := 10000
	if limits.MaxResultRows > 0 {
		rows = min(rows, limits.MaxResultRows)
	}
	poll := pgoutput.Poll{
		Relation: relation, Rows: rows, Bytes: 8 << 20,
		Enrolled: pgoutput.SourceIdentity{SystemID: s.SystemID, Slot: s.Slot, Digest: s.Digest},
	}
	batch, err := poll.Read(ctx, guard, stream, func(ctx context.Context, _ pgoutput.SlotState) (uint64, error) {
		return progress(ctx)
	})
	if err != nil {
		return CaptureResult{}, err
	}
	out, err := relation.ChangeResult(ctx, batch.Commits, limits)
	if err != nil {
		return CaptureResult{}, err
	}
	if err := providercall.Check(ctx); err != nil {
		return CaptureResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return CaptureResult{}, err
	}
	return CaptureResult{Result: out, End: batch.End, Data: batch.Data}, nil
}

func openCapture(ctx context.Context, cfg *pgx.ConnConfig) (*pgx.Conn, error) {
	if err := providercall.CheckDispatch(ctx); err != nil {
		return nil, err
	}
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		// Startup errors can contain credential and endpoint details.
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var denied providercall.DispatchDeniedError
		if xerror.As(err, &denied) {
			return nil, denied
		}
		if isPostgresCredentialFailure(err) {
			return nil, xerror.InvalidCredentials()
		}
		return nil, xerror.ConnectionFailed(xerror.DataSource)
	}
	return conn, nil
}

func captureConfig(ctx context.Context, c Config) (*pgx.ConnConfig, error) {
	if c.Host == "" || strings.ContainsAny(c.Host, "/\\, \t\r\n\x00") || c.Port < 1 || c.Port > 65535 ||
		c.User == "" || c.Password == "" || c.Database == "" || c.ConnectTimeout < 0 ||
		strings.ContainsRune(c.User, 0) || strings.ContainsRune(c.Database, 0) || strings.ContainsRune(c.Password, 0) {
		return nil, errCaptureSource
	}
	plain := c.SSLMode == "disable" && transportsecurity.PlaintextAllowed(ctx) && net.ParseIP(c.Host).IsLoopback()
	if !plain && c.SSLMode != "" && c.SSLMode != "verify-full" {
		return nil, errCaptureSource
	}
	// Parse a fixed template so runtime credentials cannot introduce
	// connection options. Install only the selected host and startup values.
	cfg, err := pgx.ParseConfig("host=localhost dbname=postgres sslmode=disable")
	if err != nil {
		return nil, errCaptureSource
	}
	cfg.Host, cfg.Port, cfg.Database, cfg.User, cfg.Password = c.Host, uint16(c.Port), c.Database, c.User, c.Password
	cfg.Fallbacks = nil
	cfg.TLSConfig = nil
	if !plain {
		cfg.TLSConfig = transportsecurity.TLS(c.Host)
	}
	if err := dbpool.RestrictAuthentication(&cfg.Config); err != nil {
		return nil, err
	}
	cfg.RuntimeParams = map[string]string{"replication": "database", "client_encoding": "UTF8", "search_path": "pg_catalog"}
	cfg.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	cfg.MaxProtocolMessageBodyLen = 8 << 20
	cfg.ConnectTimeout = time.Duration(min(30, sqlconnector.ResolveConnectTimeoutSeconds(c.ConnectTimeout))) * time.Second
	dial := c.DialFunc
	if dial == nil {
		dial = hostguard.NewDestinationPolicy(c.AllowPrivateHosts).DialContext
	}
	cfg.LookupFunc = func(_ context.Context, host string) ([]string, error) { return []string{host}, nil }
	cfg.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
		if network != "tcp" || address != net.JoinHostPort(c.Host, strconv.Itoa(c.Port)) {
			return nil, errCaptureSource
		}
		if err := providercall.CheckDispatch(ctx); err != nil {
			return nil, err
		}
		return dial(ctx, network, address)
	}
	// Check again after dialing, before pgx sends its startup message.
	cfg.AfterNetConnect = func(ctx context.Context, _ *pgconn.Config, conn net.Conn) (net.Conn, error) {
		return conn, providercall.CheckDispatch(ctx)
	}
	return cfg, nil
}

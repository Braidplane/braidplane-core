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
	ctx, cancel := captureContext(ctx, c, limits)
	defer cancel()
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

func captureContext(ctx context.Context, c Config, limits types.ExecutionLimits) (context.Context, context.CancelFunc) {
	timeout := 30 * time.Second
	if limits.ConnectorTimeout > 0 && limits.ConnectorTimeout < timeout {
		timeout = limits.ConnectorTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)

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
	return ctx, cancel
}

// CaptureSetup names the new slot and the table the operator approved.
// It takes no previous identity or position.
type CaptureSetup struct {
	Schema, Table, Publication, Slot string
}

func (setup CaptureSetup) request() pgoutput.Setup {
	return pgoutput.Setup{Slot: setup.Slot, Publication: setup.Publication, Schema: setup.Schema, Table: setup.Table}
}

func (setup CaptureSetup) source(id pgoutput.SourceIdentity) CaptureSource {
	return CaptureSource{Slot: id.Slot, SystemID: id.SystemID, Digest: id.Digest, Schema: setup.Schema, Table: setup.Table, Publication: setup.Publication}
}

// PreviewCapture resolves the identity an operator can approve for setup.
// The caller must already have permission to inspect this database.
func PreviewCapture(ctx context.Context, c Config, setup CaptureSetup, limits types.ExecutionLimits) (CaptureSource, error) {
	if !providercall.HasCheck(ctx) || setup.Slot == "" || setup.Publication == "" || setup.Schema == "" || setup.Table == "" {
		return CaptureSource{}, errCaptureSource
	}
	ctx, cancel := captureContext(ctx, c, limits)
	defer cancel()
	cfg, err := captureConfig(ctx, c)
	if err != nil {
		return CaptureSource{}, err
	}
	conn, err := openCapture(ctx, cfg)
	if err != nil {
		return CaptureSource{}, err
	}
	defer func() { _ = conn.Close(ctx) }()
	id, err := setup.request().Preview(ctx, conn)
	if err != nil {
		return CaptureSource{}, err
	}
	return setup.source(id), nil
}

// StartCapture is for explicit setup only. The caller must validate the
// observed source and reserve its ownership in reserve before slot creation.
// If setup fails after reservation, release the claim and inspect the slot.
// Never retry automatically. A persistent slot can retain WAL even on error.
func StartCapture(ctx context.Context, c Config, setup CaptureSetup, limits types.ExecutionLimits, reserve func(context.Context, CaptureSource) error) (CaptureResult, error) {
	if !providercall.HasCheck(ctx) || reserve == nil || setup.Slot == "" || setup.Publication == "" || setup.Schema == "" || setup.Table == "" {
		return CaptureResult{}, errCaptureSource
	}
	ctx, cancel := captureContext(ctx, c, limits)
	defer cancel()
	cfg, err := captureConfig(ctx, c)
	if err != nil {
		return CaptureResult{}, err
	}
	exporter, err := openCapture(ctx, cfg)
	if err != nil {
		return CaptureResult{}, err
	}
	reader, err := openCapture(ctx, cfg)
	if err != nil {
		_ = exporter.Close(ctx)
		return CaptureResult{}, err
	}
	// Create owns both connections on every return path.
	request := setup.request()
	request.MaxResultRows = limits.MaxResultRows
	initial, err := request.Create(ctx, exporter, reader, func(ctx context.Context, id pgoutput.SourceIdentity) error {
		return reserve(ctx, setup.source(id))
	})
	if err != nil {
		return CaptureResult{}, err
	}
	out, err := initial.Relation.SnapshotResult(ctx, initial.End, initial.Rows, limits)
	if err != nil {
		return CaptureResult{}, err
	}
	if err := providercall.Check(ctx); err != nil {
		return CaptureResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return CaptureResult{}, err
	}
	return CaptureResult{Result: out, End: initial.End, Data: initial.Data}, nil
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

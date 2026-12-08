package ftp

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"io"
	"net"
	"net/textproto"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"

	ftpclient "github.com/jlaffaye/ftp"

	"github.com/Braidplane/braidplane-core/connector/filedata"
	"github.com/Braidplane/braidplane-core/connector/remotefile"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/hostguard"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// Config holds configuration for FTP connections.
type Config struct {
	Host              string `json:"host"                          validate:"required,hostname|ip"`
	Port              int    `json:"port"                          validate:"required,min=1,max=65535"`
	BasePath          string `json:"base_path,omitempty"`
	ConnectTimeout    int    `json:"connect_timeout,omitempty"     validate:"omitempty,min=1,max=300"`
	AllowPrivateHosts bool   `json:"allow_private_hosts,omitempty"`
}

// ValidateBasePath checks the configured directory before it is persisted or used.
func (cfg Config) ValidateBasePath() error {
	if !validFTPPathText(cfg.BasePath) {
		return xerror.InvalidInput(xerror.DataSource).WithPublicDetail("FTP base path must use UTF-8 without control characters or backslashes.")
	}
	return nil
}

// Credentials holds FTP authentication values.
type Credentials struct {
	Username string `json:"username" validate:"required,min=1"`
	Password string `json:"password" validate:"required,min=1"`
}

// Connector connects to FTP servers and executes file-backed row queries.
type Connector struct {
	conn     *ftpclient.ServerConn
	basePath string

	operation    chan struct{}
	mu           sync.Mutex
	operationCtx context.Context
	control      net.Conn
	data         net.Conn
	store        *ftpStoreDispatch
	closed       bool
	config       Config
	credentials  Credentials
	tlsConfig    *tls.Config
}

// QueryFormat is an alias for filedata.QueryFormat.
type QueryFormat = filedata.QueryFormat

const (
	QueryFormatUnknown     = filedata.QueryFormatUnknown
	QueryFormatAuto        = filedata.QueryFormatAuto
	QueryFormatCSV         = filedata.QueryFormatCSV
	QueryFormatJSON        = filedata.QueryFormatJSON
	QueryFormatFile        = filedata.QueryFormatFile
	QueryFormatSpreadsheet = filedata.QueryFormatSpreadsheet
)

type ftpQueryData = remotefile.Statement

const (
	ftpOperationRead  = remotefile.OperationRead
	ftpOperationWrite = remotefile.OperationWrite
)

var ftpFileAdapter = remotefile.Adapter{
	ConnectorName: "FTP",
	LimitPolicy: remotefile.LimitPolicy{
		UseHTTPFallbackForRead: true,
	},
}

// New creates a new FTP connector.
func New(ctx context.Context, config Config, creds Credentials) (*Connector, error) {
	var tlsConfig *tls.Config
	if !transportsecurity.PlaintextAllowed(ctx) {
		tlsConfig = transportsecurity.TLS(config.Host)
	}
	return dialFTP(ctx, config, creds, tlsConfig)
}

func dialFTP(ctx context.Context, config Config, creds Credentials, tlsConfig *tls.Config) (*Connector, error) {
	if err := config.ValidateBasePath(); err != nil {
		return nil, err
	}
	if strings.ContainsAny(creds.Username, "\r\n") || strings.ContainsAny(creds.Password, "\r\n") {
		return nil, xerror.InvalidCredentials().Detail("FTP credentials must fit on one protocol line")
	}
	if config.ConnectTimeout == 0 {
		config.ConnectTimeout = 5
	}

	connectTimeout := time.Duration(config.ConnectTimeout) * time.Second
	connectCtx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	policy := hostguard.NewDestinationPolicy(config.AllowPrivateHosts)
	if _, err := policy.Resolve(connectCtx, config.Host); err != nil {
		return nil, xerror.Wrapf("connect to FTP server: %w", err)
	}

	addr := net.JoinHostPort(config.Host, strconv.Itoa(config.Port))
	dialer := &net.Dialer{Timeout: connectTimeout}
	connector := &Connector{operation: make(chan struct{}, 1), operationCtx: connectCtx}
	var control net.Conn
	var stopHandshake func() bool
	defer func() {
		if stopHandshake != nil {
			stopHandshake()
		}
	}()
	dial := func(network, address string) (net.Conn, error) {
		if control != nil {
			return connector.dialData(policy, dialer, network, address)
		}
		if err := providercall.CheckDispatch(connectCtx); err != nil {
			return nil, err
		}
		socket, err := ftpDialFunc(connectCtx, policy, dialer)(network, address)
		if err != nil {
			return nil, err
		}
		deadline, _ := connectCtx.Deadline()
		if err := socket.SetDeadline(deadline); err != nil {
			_ = socket.Close()
			return nil, xerror.Wrapf("set FTP control connection deadline: %w", err)
		}
		control = socket
		connector.control = socket
		stopHandshake = context.AfterFunc(connectCtx, func() { _ = socket.Close() })
		return ftpAuthorityConn{Conn: socket, connector: connector, control: true}, nil
	}
	options := []ftpclient.DialOption{
		ftpclient.DialWithContext(ctx),
		ftpclient.DialWithTimeout(connectTimeout),
	}
	if tlsConfig != nil {
		options = append(options, ftpclient.DialWithExplicitTLS(tlsConfig))
		dial = ftpTLSDataDialFunc(dial, tlsConfig)
	}
	options = append(options, ftpclient.DialWithDialFunc(dial))
	conn, err := ftpclient.Dial(
		addr, options...,
	)
	if err != nil {
		return nil, mapConnectionError(err)
	}

	if err := conn.Login(creds.Username, creds.Password); err != nil {
		_ = conn.Quit()
		return nil, mapConnectionError(err)
	}

	if !stopHandshake() {
		_ = control.Close()
		return nil, mapConnectionError(connectCtx.Err())
	}
	if err := control.SetDeadline(time.Time{}); err != nil {
		_ = control.Close()
		return nil, mapConnectionError(err)
	}

	connector.conn, connector.basePath, connector.operationCtx = conn, config.BasePath, nil
	connector.config, connector.credentials, connector.tlsConfig = config, creds, tlsConfig
	return connector, nil
}

// ftpDialFunc adapts the shared destination policy to both FTP control and passive data dials.
func ftpDialFunc(ctx context.Context, policy hostguard.DestinationPolicy, dialer *net.Dialer) func(string, string) (net.Conn, error) {
	return ftpDialFuncWithLookup(ctx, policy, net.DefaultResolver.LookupIPAddr, dialer.DialContext)
}

// ftpDialFuncWithLookup is the testable FTP dial adapter and never passes a hostname to dial.
func ftpDialFuncWithLookup(
	ctx context.Context,
	policy hostguard.DestinationPolicy,
	lookup func(context.Context, string) ([]net.IPAddr, error),
	dial func(context.Context, string, string) (net.Conn, error),
) func(string, string) (net.Conn, error) {
	return func(network, address string) (net.Conn, error) {
		return policy.DialContextWithDialer(ctx, network, address, lookup, dial)
	}
}

// TestConnection verifies that a connection to the FTP server is still alive.
func (c *Connector) TestConnection(ctx context.Context) (err error) {
	finish, err := c.beginOperation(ctx)
	if err != nil {
		return err
	}
	defer func() {
		if ctxErr := finish(); ctxErr != nil {
			err = mapConnectionError(ctxErr)
		}
	}()

	if err := c.conn.NoOp(); err != nil {
		return mapConnectionError(err)
	}

	return nil
}

func mapConnectionError(err error) error {
	var protocolErr *textproto.Error
	if xerror.As(err, &protocolErr) && protocolErr.Code == ftpclient.StatusNotLoggedIn {
		return xerror.InvalidCredentials().With(err)
	}

	return xerror.ConnectionFailed(xerror.DataSource).With(err)
}

// Close closes the FTP connection.
func (c *Connector) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}

	c.credentials = Credentials{}
	if err := c.closeSockets(); err != nil && !xerror.Is(err, net.ErrClosed) {
		return xerror.Unexpected().With(err)
	}

	return nil
}

// Execute runs an FTP file operation (read or write) and returns an FTP execution result.
func (c *Connector) Execute(
	ctx context.Context,
	queryData json.RawMessage,
	params map[string]types.TypedParam,
	limits ...types.ExecutionLimits,
) (*result.ExecutionResult, error) {
	execLimits := types.ResolveExecutionLimits(limits...)

	start := time.Now()

	normalized, err := types.NormalizeParams(params)
	if err != nil {
		duration := time.Since(start).Milliseconds()
		return result.NewFTPResult(
			nil,
			duration,
			xerror.Wrapf("parameter normalization failed: %w", err),
		), nil
	}

	qd, err := remotefile.DecodeStatement(queryData)
	if err != nil {
		duration := time.Since(start).Milliseconds()
		return result.NewFTPResult(
			nil,
			duration,
			xerror.InvalidInput(xerror.Query).Detailf("invalid FTP operation: %w", err),
		), nil
	}

	operation := remotefile.OperationOrDefault(qd.Operation)
	if execLimits.ReadOnly && operation != ftpOperationRead {
		return result.NewFTPResult(nil, time.Since(start).Milliseconds(), xerror.Forbidden(xerror.DataSource).Detail("FTP data source is read-only")), nil
	}
	if operation == remotefile.OperationWrite {
		if providercall.HasCheck(ctx) && !sinkbinding.IsSinkExecution(ctx) {
			return nil, xerror.SourceQueryInvalid().Detail("Delegated FTP writes require a sink step")
		}
		if err := ApplyWriteParamOverrides(&qd, normalized); err != nil {
			return result.NewFTPResult(nil, time.Since(start).Milliseconds(), err), nil
		}
	}

	if err := substituteSpreadsheetParams(&qd, normalized); err != nil {
		duration := time.Since(start).Milliseconds()
		return result.NewFTPResult(nil, duration, err), nil
	}

	if qd.Path == "" {
		duration := time.Since(start).Milliseconds()
		return result.NewFTPResult(
			nil,
			duration,
			xerror.InvalidInput(xerror.Query).WithPublicDetail("FTP query data must specify a path."),
		), nil
	}

	joinedPath, err := joinFTPPath(c.basePath, qd.Path)
	if err != nil {
		duration := time.Since(start).Milliseconds()
		return result.NewFTPResult(
			nil,
			duration,
			xerror.Wrapf("invalid FTP path: %w", err),
		), nil
	}

	ftpResult, err := ftpFileAdapter.ExecuteOperation(
		ctx,
		ftpProvider{connector: c},
		joinedPath,
		qd,
		execLimits,
	)
	if err != nil {
		duration := time.Since(start).Milliseconds()
		return result.NewFTPResult(nil, duration, err), nil
	}

	duration := time.Since(start).Milliseconds()
	return result.NewFTPResult(ftpResult, duration, nil), nil
}

// ApplyWriteParamOverrides applies FTP sink parameters to the write statement.
func ApplyWriteParamOverrides(qd *remotefile.Statement, params map[string]any) error {
	if value, supplied := params["path"]; supplied {
		target, ok := value.(string)
		if !ok || target == "" || !validFTPPathText(target) {
			return xerror.InvalidInput(xerror.Query).WithPublicDetail("FTP write path must be non-empty text without control characters or backslashes.")
		}
		qd.Path = target
	}
	remotefile.ApplyWriteParamOverrides(
		qd,
		params,
		remotefile.WriteOverrideOptions{TargetParamName: "path"},
	)
	return nil
}

// ResolveWritePath checks and resolves the target against the saved FTP base directory.
func (cfg Config) ResolveWritePath(target string) (string, error) {
	if err := cfg.ValidateBasePath(); err != nil {
		return "", err
	}
	if target == "" {
		return "", xerror.InvalidInput(xerror.Query).WithPublicDetail("FTP write path is required.")
	}
	return joinFTPPath(cfg.BasePath, target)
}

// substituteSpreadsheetParams resolves sheet and range placeholders for spreadsheet operations.
func substituteSpreadsheetParams(qd *ftpQueryData, params map[string]any) error {
	return remotefile.SubstituteCommonParams(qd, params, "path")
}

func validFTPPathText(value string) bool {
	return utf8.ValidString(value) && !strings.ContainsFunc(value, func(r rune) bool {
		return unicode.IsControl(r) || r == '\\'
	})
}

func joinFTPPath(basePath, relativePath string) (string, error) {
	if !validFTPPathText(relativePath) {
		return "", xerror.InvalidInput(xerror.Query).WithPublicDetail("FTP file path must use UTF-8 without control characters or backslashes.")
	}
	baseClean := path.Clean("/" + strings.TrimSpace(basePath))
	rel := relativePath
	if rel == "" {
		return baseClean, nil
	}
	if strings.HasPrefix(rel, "/") {
		return "", xerror.Unexpected().Detail("absolute paths are not allowed")
	}
	for _, segment := range strings.Split(rel, "/") {
		if segment == ".." {
			return "", xerror.Unexpected().Detail("path traversal is not allowed")
		}
	}

	joined := path.Clean(path.Join(baseClean, rel))
	if baseClean == "/" {
		return joined, nil
	}
	if joined != baseClean && !strings.HasPrefix(joined, baseClean+"/") {
		return "", xerror.Unexpected().Detail("path escapes configured base path")
	}

	return joined, nil
}

// executeWrite runs a shared remote-file write through the FTP provider.
func (c *Connector) executeWrite(targetPath string, qd ftpQueryData) (*result.FileResult, error) {
	return ftpFileAdapter.ExecuteWrite(context.Background(), ftpProvider{connector: c}, targetPath, qd)
}

func (c *Connector) fileExists(path string) (bool, error) {
	_, err := c.conn.FileSize(path)
	if err == nil {
		return true, nil
	}
	var reply *textproto.Error
	if !xerror.As(err, &reply) || reply.Code < 500 {
		return false, xerror.Unexpected().With(err)
	}

	reader, err := c.conn.Retr(path)
	if err != nil {
		c.mu.Lock()
		dataConnected := c.data != nil
		c.mu.Unlock()
		if dataConnected && xerror.As(err, &reply) && reply.Code == ftpclient.StatusFileUnavailable {
			// A generic 550 can mean either a missing file or denied access.
			message := strings.TrimPrefix(strings.TrimSpace(reply.Msg), path+": ")
			switch strings.ToLower(strings.TrimSuffix(message, ".")) {
			case "file not found", "no such file", "no such file or directory", "the system cannot find the file specified":
				return false, nil
			}
		}
		return false, xerror.Unexpected().With(err).WithPublicDetail(
			"Core could not confirm the FTP target is absent. Check the writer's inspection permissions and the server's reply.",
		)
	}
	// RETR proved existence. Close the session before Close waits for a transfer reply.
	_ = c.closeSockets()
	_ = reader.Close()
	return true, nil
}

// serializeWriteContent converts FTP write content through the shared remote-file adapter.
func serializeWriteContent(qd ftpQueryData, path string) ([]byte, QueryFormat, int, error) {
	return ftpFileAdapter.SerializeWriteContent(qd, path)
}

type ftpProvider struct {
	connector *Connector
}

// ReadFile retrieves bytes from FTP while keeping protocol errors in the provider boundary.
func (provider ftpProvider) ReadFile(
	ctx context.Context,
	target string,
	maxBytes int64,
) (readResult *remotefile.ReadResult, err error) {
	finish, err := provider.connector.beginOperation(ctx)
	if err != nil {
		return nil, err
	}
	defer func() {
		if ctxErr := finish(); ctxErr != nil {
			readResult, err = nil, xerror.Unexpected().With(ctxErr)
		}
	}()
	reader, err := provider.connector.conn.Retr(target)
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	defer func() {
		if closeErr := reader.Close(); closeErr != nil {
			_ = provider.connector.closeSockets()
			if err == nil {
				readResult, err = nil, xerror.Unexpected().With(closeErr)
			}
		}
	}()

	content, err := remotefile.ReadAllLimited(reader, maxBytes)
	if err != nil {
		return nil, err
	}

	return &remotefile.ReadResult{Content: content}, nil
}

// WriteFile stores bytes on FTP and enforces FTP overwrite semantics.
func (provider ftpProvider) WriteFile(
	ctx context.Context,
	req remotefile.WriteRequest,
) (writeResult *remotefile.WriteResult, err error) {
	c := provider.connector
	guarded := providercall.HasCheck(ctx)
	// A buffered write under delegated authority covers the authorized target path.
	if req.Overwrite && !guarded {
		if err := c.writeStagedFile(ctx, ctx, req.Target, bytes.NewReader(req.Content)); err != nil {
			return nil, err
		}
		return &remotefile.WriteResult{WrittenBytes: len(req.Content)}, nil
	}

	finish, err := c.beginOperation(ctx)
	if err != nil {
		return nil, err
	}
	var attempted bool
	defer func() {
		checkErr := finish()
		if !guarded {
			if checkErr != nil {
				writeResult, err = nil, xerror.Unexpected().With(checkErr)
			}
			return
		}
		checkErr = xerror.Join(checkErr, providercall.Check(ctx))
		if checkErr != nil {
			if attempted {
				checkErr = xerror.Join(writegate.ErrAcknowledgementUncertain, checkErr)
			}
			writeResult, err = nil, xerror.Unexpected().With(xerror.Join(err, checkErr))
		}
	}()
	if !req.Overwrite {
		exists, err := c.fileExists(req.Target)
		if err != nil {
			return nil, err
		}
		if exists {
			return nil, xerror.Unexpected().Detailf("target FTP file %q already exists", req.Target)
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	attempted, storeErr := c.storeFile(ctx, req.Target, bytes.NewReader(req.Content))
	if storeErr != nil {
		if attempted {
			_ = c.closeSockets()
			return nil, writegate.ErrAcknowledgementUncertain.With(storeErr)
		}
		return nil, xerror.Unexpected().With(storeErr)
	}

	return &remotefile.WriteResult{WrittenBytes: len(req.Content)}, nil
}

func (c *Connector) storeFile(ctx context.Context, target string, content io.Reader) (bool, error) {
	var dispatch ftpStoreDispatch
	if providercall.HasCheck(ctx) {
		c.mu.Lock()
		c.store = &dispatch
		c.mu.Unlock()
		defer func() {
			c.mu.Lock()
			c.store = nil
			c.mu.Unlock()
		}()
	}
	err := c.conn.Stor(target, content)
	// An initial rejection is returned directly. The driver wraps final replies with transfer errors.
	return dispatch.attempted && !ftpActionNotTaken(err), err //nolint:wrapcheck // Callers classify the protocol error for buffered and staged writes.
}

func ftpActionNotTaken(err error) bool {
	reply, ok := err.(*textproto.Error) //nolint:errorlint // Only an unwrapped reply is an initial rejection in the pinned FTP client.
	if !ok {
		return false
	}
	switch reply.Code {
	case ftpclient.StatusFileActionIgnored, ftpclient.StatusNotLoggedIn, ftpclient.StatusFileUnavailable, ftpclient.StatusBadFileName:
		return true
	default:
		return false
	}
}

// ftpTLSDataDialFunc preserves the control upgrade while encrypting every passive data socket.
// The FTP library bypasses data-channel TLS when a custom dial function is supplied.
func ftpTLSDataDialFunc(dial func(string, string) (net.Conn, error), tlsConfig *tls.Config) func(string, string) (net.Conn, error) {
	control := true
	return func(network, address string) (net.Conn, error) {
		conn, err := dial(network, address)
		if err != nil {
			return nil, err
		}
		if control {
			control = false
			return conn, nil
		}
		return tls.Client(conn, tlsConfig), nil
	}
}

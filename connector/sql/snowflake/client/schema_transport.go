package client

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"github.com/snowflakedb/gosnowflake/v2"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/hostguard"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

type delegatedSchemaKey struct{}

// WithDelegatedSchema limits the connection to catalog discovery.
func WithDelegatedSchema(ctx context.Context) context.Context {
	return context.WithValue(ctx, delegatedSchemaKey{}, true)
}

var accountLabel = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`)

// ValidSchemaAccount admits account identifiers on Snowflake's public .com service.
func ValidSchemaAccount(account string) bool {
	if len(account) > 226 || strings.HasSuffix(account, ".snowflakecomputing.com") {
		return false
	}
	for label := range strings.SplitSeq(account, ".") {
		if !accountLabel.MatchString(label) || label == "privatelink" {
			return false
		}
	}
	return true
}

type schemaDial func(context.Context, string, string) (net.Conn, error)

type delegatedTransport struct {
	ctx     context.Context
	stop    context.CancelCauseFunc
	account string
	session schemaSession
	dial    schemaDial
	http    *http.Transport
	status  *http.Transport
	poll    atomic.Pointer[string]
	read    *SavedRead
}

type schemaSession struct {
	DatabaseName  string
	SchemaName    string
	WarehouseName string
	RoleName      string
}

func newDelegatedTransport(ctx context.Context, config *gosnowflake.Config, dial schemaDial, roots *x509.CertPool) (*delegatedTransport, error) {
	if !strings.EqualFold(os.Getenv("SNOWFLAKE_DISABLE_PLATFORM_DETECTION"), "true") {
		return nil, xerror.Unavailable(xerror.DataSource).Detail("Delegated Snowflake sessions require platform detection to be disabled")
	}
	if !ValidSchemaAccount(config.Account) || config.Transporter != nil {
		return nil, xerror.Forbidden(xerror.DataSource).Detail("Snowflake account is outside the supported delegated endpoint scope")
	}
	if err := providercall.CheckDispatch(ctx); err != nil {
		return nil, err
	}
	config.Host, config.Port = config.Account+".snowflakecomputing.com", 443
	config.CleanupTimeout = 2 * time.Second
	resultFormat := "JSON"
	config.Params = map[string]*string{"GO_QUERY_RESULT_FORMAT": &resultFormat}
	ctx, cancel := context.WithCancelCause(ctx)
	transport := &delegatedTransport{
		ctx: ctx, stop: cancel, account: config.Host, dial: dial,
		session: schemaSession{DatabaseName: config.Database, SchemaName: config.Schema, WarehouseName: config.Warehouse, RoleName: config.Role},
	}
	transport.read, _ = ctx.Value(savedReadKey{}).(*SavedRead)
	transport.status = &http.Transport{DialContext: transport.open, DisableKeepAlives: true}
	tlsConfig := transportsecurity.TLS(config.Host)
	tlsConfig.RootCAs = roots
	// A custom driver transport replaces the driver's OCSP check. Require an authenticated status before sending login.
	tlsConfig.VerifyConnection = transport.verifyCertificate
	transport.http = &http.Transport{
		DialContext: transport.open, TLSClientConfig: tlsConfig, TLSHandshakeTimeout: 10 * time.Second,
		MaxIdleConnsPerHost: 1, IdleConnTimeout: time.Minute,
	}
	config.Transporter = transport
	return transport, nil
}

func (s *delegatedTransport) check() error {
	if err := context.Cause(s.ctx); err != nil {
		return xerror.Wrapf("Snowflake provider authority: %w", err)
	}
	if err := providercall.CheckDispatch(s.ctx); err != nil {
		s.stop(err)
		return err
	}
	if err := context.Cause(s.ctx); err != nil {
		return xerror.Wrapf("Snowflake provider authority: %w", err)
	}
	return nil
}

func (s *delegatedTransport) open(ctx context.Context, network, address string) (net.Conn, error) {
	if err := s.check(); err != nil {
		return nil, err
	}
	conn, err := s.dial(ctx, network, address)
	if err != nil {
		return nil, xerror.Unavailable(xerror.DataSource).With(err)
	}
	return schemaConnection{Conn: conn, transport: s}, nil
}

func (s *delegatedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if !s.allowed(req) {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		err := xerror.Forbidden(xerror.DataSource).Detail("Snowflake request is outside the authorized account or operation")
		s.stop(err)
		return nil, err
	}
	ctx, cancel := context.WithCancel(req.Context())
	defer cancel()
	//nolint:contextcheck // The driver can detach session cleanup and result fetches from its request context.
	stop := context.AfterFunc(s.ctx, cancel)
	defer stop()
	if err := s.check(); err != nil {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, err
	}
	if req.URL.Path == "/queries/v1/query-request" {
		s.poll.Store(nil)
	}
	response, err := s.http.RoundTrip(req.WithContext(ctx))
	if err != nil {
		return nil, xerror.Wrapf("Snowflake account request: %w", err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode >= 300 && response.StatusCode < 400 {
		err := xerror.Forbidden(xerror.DataSource).Detail("Delegated Snowflake requests cannot follow redirects")
		s.stop(err)
		return nil, err
	}
	const maxReplyBytes = 16 << 20
	payload, err := io.ReadAll(io.LimitReader(response.Body, maxReplyBytes+1))
	if err != nil || len(payload) > maxReplyBytes {
		err := xerror.Unavailable(xerror.DataSource).Detail("Snowflake returned an incomplete or oversized reply")
		s.stop(err)
		return nil, err
	}
	if response.StatusCode == http.StatusOK && (req.URL.Path == "/queries/v1/query-request" || req.Method == http.MethodGet) {
		if !s.completeSchemaReply(req, payload) {
			err := xerror.Unavailable(xerror.DataSource).Detail("Delegated Snowflake queries require a complete inline rowset")
			s.stop(err)
			return nil, err
		}
	}
	if response.StatusCode == http.StatusOK && req.URL.Path == "/session/v1/login-request" && !s.matchesSession(payload) {
		err := xerror.Forbidden(xerror.DataSource).Detail("Snowflake session is outside the saved database, schema, warehouse or role")
		s.stop(err)
		return nil, err
	}
	result := *response
	result.Body = io.NopCloser(bytes.NewReader(payload))
	return &result, nil
}

func (s *delegatedTransport) matchesSession(payload []byte) bool {
	var reply struct {
		Success bool
		Data    struct{ SessionInfo schemaSession }
	}
	if err := json.Unmarshal(payload, &reply); err != nil {
		return false
	}
	if !reply.Success {
		return true
	}
	actual := reply.Data.SessionInfo
	if s.session.RoleName == "" {
		actual.RoleName = ""
	}
	return actual == s.session
}

func (s *delegatedTransport) completeSchemaReply(req *http.Request, payload []byte) bool {
	var reply struct {
		Success bool
		Code    string
		Data    struct {
			QueryID           string
			GetResultURL      string
			Total             *int
			Rowset            json.RawMessage
			Chunks            json.RawMessage
			QueryResultFormat string
		}
	}
	if err := json.Unmarshal(payload, &reply); err != nil {
		return false
	}
	expectedPoll := "/queries/" + reply.Data.QueryID + "/result"
	if reply.Code == "333333" || reply.Code == "333334" {
		if !schemaPollPath.MatchString(expectedPoll) || expectedPoll != reply.Data.GetResultURL ||
			(req.Method == http.MethodGet && req.URL.Path != expectedPoll) {
			return false
		}
		s.poll.Store(&expectedPoll)
		return true
	}
	if !reply.Success {
		return true
	}
	if req.Method == http.MethodGet && req.URL.Path != expectedPoll {
		return false
	}
	d := reply.Data
	chunks := strings.TrimSpace(string(d.Chunks))
	if d.Total == nil || *d.Total < 0 || *d.Total > len(d.Rowset) ||
		(s.read == nil && *d.Total > maxSchemaColumns+1) ||
		(chunks != "" && chunks != "null" && chunks != "[]") ||
		(d.QueryResultFormat != "" && !strings.EqualFold(d.QueryResultFormat, "json")) {
		return false
	}
	rows := json.NewDecoder(bytes.NewReader(d.Rowset))
	opening, err := rows.Token()
	if err != nil || opening != json.Delim('[') {
		return false
	}
	var row json.RawMessage
	for i := 0; i < *d.Total; i++ {
		if err := rows.Decode(&row); err != nil {
			return false
		}
	}
	closing, err := rows.Token()
	return err == nil && closing == json.Delim(']')
}

var schemaPollPath = regexp.MustCompile(`^/queries/[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}/result$`)

func (s *delegatedTransport) allowed(req *http.Request) bool {
	u := req.URL
	address := net.JoinHostPort(s.account, "443")
	if u.Scheme != "https" || (u.Host != s.account && u.Host != address) ||
		(req.Host != "" && req.Host != s.account && req.Host != address) ||
		u.User != nil || u.Opaque != "" || u.RawPath != "" || u.Fragment != "" {
		return false
	}
	if req.Method == http.MethodGet {
		poll := s.poll.Load()
		return poll != nil && u.Path == *poll
	}
	if req.Method != http.MethodPost {
		return false
	}
	switch u.Path {
	case "/session/v1/login-request", "/session/token-request", "/session", "/session/heartbeat",
		"/queries/v1/query-request", "/queries/v1/abort-request", "/telemetry/send":
		return true
	default:
		return false
	}
}

func (s *delegatedTransport) CloseIdleConnections() {
	s.http.CloseIdleConnections()
}

type schemaConnection struct {
	net.Conn
	transport *delegatedTransport
}

func (c schemaConnection) Write(data []byte) (int, error) {
	if err := c.transport.check(); err != nil {
		_ = c.Close()
		return 0, err
	}
	//nolint:wrapcheck // Preserve the socket error for TLS and the driver.
	return c.Conn.Write(data)
}

var publicSchemaDial = (hostguard.DestinationPolicy{}).DialContext

package mongo

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/hostguard"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// SupportsGuardedRead checks whether the saved configuration identifies a single server and database.
func SupportsGuardedRead(raw []byte) bool {
	var config Config
	return json.Unmarshal(raw, &config) == nil && config.validGuardedTarget()
}

func (c Config) validGuardedTarget() bool {
	validDatabase := func(name string) bool {
		return name != "" && len(name) < 64 && !strings.ContainsAny(name, "/\\. \t\r\n\"$\x00")
	}
	return c.Host != "" && (net.ParseIP(c.Host) != nil || !strings.ContainsAny(c.Host, ":@,[]/\\%?# \t\r\n\x00")) &&
		c.Port > 0 && c.Port <= 65535 && validDatabase(c.Database) &&
		(c.AuthDatabase == "" || validDatabase(c.AuthDatabase))
}

type providerAuthority struct {
	ctx        context.Context
	stop       context.CancelCauseFunc
	address    string
	collection string
	allowLocal bool
	ocsp       *http.Transport
}

type schemaCursorCollectionKey struct{}

func bindProviderAuthority(ctx context.Context, stop context.CancelCauseFunc, opts *options.ClientOptions, config Config, address string, timeout time.Duration) *providerAuthority {
	savedCollection, _ := ctx.Value(delegatedCollectionKey{}).(string)
	a := &providerAuthority{ctx: ctx, stop: stop, address: address, collection: savedCollection, allowLocal: config.AllowPrivateHosts}
	var dataCursor, catalogCursor atomic.Int64
	cursorCollection := func(ctx context.Context) string {
		if savedCollection != "" {
			return savedCollection
		}
		name, _ := ctx.Value(schemaCursorCollectionKey{}).(string)
		return name
	}
	a.ocsp = &http.Transport{
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			return a.dial(ctx, network, address, false)
		},
		TLSClientConfig: transportsecurity.TLS(""),
	}
	opts.SetHosts([]string{address}).SetDirect(true).SetDialer(a).
		SetMaxPoolSize(1).SetServerMonitoringMode(options.ServerMonitoringModePoll).
		SetRetryReads(false).SetRetryWrites(false).
		SetHTTPClient(&http.Client{
			Timeout: timeout, Transport: a,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}).SetMonitor(&event.CommandMonitor{
		Started: func(ctx context.Context, ev *event.CommandStartedEvent) {
			// The driver uses the returned cursor namespace to choose the database for follow-ups.
			var name string
			switch ev.CommandName {
			case "listCollections", "find", "aggregate":
				if savedCollection != "" {
					target := ev.Command.Lookup(ev.CommandName)
					if ev.CommandName == "listCollections" {
						target = ev.Command.Lookup("filter", "name")
					}
					name, _ = target.StringValueOK()
					if ev.DatabaseName != config.Database || name != savedCollection {
						a.stop(errForeignCursor)
					}
				}
				return
			case "getMore":
				name, _ = ev.Command.Lookup("collection").StringValueOK()
			case "killCursors":
				name, _ = ev.Command.Lookup("killCursors").StringValueOK()
			default:
				return
			}
			closingCatalog := ev.CommandName == "killCursors" && name == "$cmd.listCollections"
			expected := cursorCollection(ctx)
			if ev.DatabaseName != config.Database || expected != "" && name != expected && !closingCatalog {
				a.stop(errForeignCursor)
				return
			}
			if savedCollection != "" {
				id := dataCursor.Load()
				if closingCatalog {
					id = catalogCursor.Load()
				}
				if !matchesCursorCommand(ev.CommandName, ev.Command, id) {
					a.stop(errForeignCursor)
				}
			}
		},
		Succeeded: func(ctx context.Context, ev *event.CommandSucceededEvent) {
			batch := "firstBatch"
			expected := cursorCollection(ctx)
			switch ev.CommandName {
			case "aggregate", "find":
			case "listCollections":
				if expected != "" {
					expected = "$cmd.listCollections"
				}
			case "getMore":
				batch = "nextBatch"
			default:
				return
			}
			cursor, _ := ev.Reply.Lookup("cursor").DocumentOK()
			id, hasID := cursor.Lookup("id").Int64OK()
			_, hasBatch := cursor.Lookup(batch).ArrayOK()
			partial := cursor.Lookup("partialResultsReturned")
			isPartial, isBool := partial.BooleanOK()
			namespace, _ := cursor.Lookup("ns").StringValueOK()
			database, collection, found := strings.Cut(namespace, ".")
			switch {
			case !found || database != config.Database || collection == "" || expected != "" && collection != expected:
				a.stop(errForeignCursor)
				return
			case !hasID || !hasBatch || partial.Type != 0 && (!isBool || isPartial):
				a.stop(xerror.Unavailable(xerror.DataSource).Detail("MongoDB returned an incomplete cursor response"))
				return
			case savedCollection == "":
				return
			case ev.CommandName == "listCollections":
				catalogCursor.Store(id)
			case ev.CommandName == "getMore" && id != 0 && id != dataCursor.Load():
				a.stop(errForeignCursor)
			default:
				dataCursor.Store(id)
			}
		},
	})
	if !transportsecurity.PlaintextAllowed(ctx) {
		opts.SetTLSConfig(transportsecurity.TLS(config.Host))
	}
	return a
}

func matchesCursorCommand(command string, raw bson.Raw, cursorID int64) bool {
	if cursorID == 0 {
		return false
	}
	if command == "getMore" {
		id, ok := raw.Lookup("getMore").Int64OK()
		return ok && id == cursorID
	}
	ids, ok := raw.Lookup("cursors").ArrayOK()
	if !ok {
		return false
	}
	values, err := ids.Values()
	if err != nil || len(values) != 1 {
		return false
	}
	id, ok := values[0].Int64OK()
	return ok && id == cursorID
}

var errForeignCursor = xerror.Forbidden(xerror.DataSource).Detail("MongoDB cursor is outside the saved scope")

func (a *providerAuthority) check() error {
	if err := context.Cause(a.ctx); err != nil {
		return xerror.Wrapf("MongoDB provider authority: %w", err)
	}
	if err := providercall.CheckDispatch(a.ctx); err != nil {
		a.stop(err)
		return err
	}
	if err := context.Cause(a.ctx); err != nil {
		return xerror.Wrapf("MongoDB provider authority: %w", err)
	}
	return nil
}

func (a *providerAuthority) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	if !strings.EqualFold(address, a.address) {
		return nil, xerror.Forbidden(xerror.DataSource).Detail("MongoDB dial is outside the saved endpoint")
	}
	return a.dial(ctx, network, address, a.allowLocal)
}

func (a *providerAuthority) dial(ctx context.Context, network, address string, allowLocal bool) (net.Conn, error) {
	if err := a.check(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	//nolint:contextcheck // A driver-owned dial must also cancel with the authorized execution.
	stop := context.AfterFunc(a.ctx, cancel)
	defer stop()
	policy := hostguard.NewDestinationPolicy(allowLocal)
	dialer := &net.Dialer{}
	return policy.DialContextWithDialer(ctx, network, address, net.DefaultResolver.LookupIPAddr, func(ctx context.Context, network, address string) (net.Conn, error) {
		if err := a.check(); err != nil {
			return nil, err
		}
		conn, err := dialer.DialContext(ctx, network, address)
		if err != nil {
			return nil, xerror.ConnectionFailed(xerror.DataSource).With(err)
		}
		return providerConn{Conn: conn, authority: a}, nil
	})
}

func (a *providerAuthority) RoundTrip(req *http.Request) (*http.Response, error) {
	// This client is reserved for certificate responders reported by the verified peer.
	if req.Method != http.MethodPost || req.URL.User != nil || (req.URL.Scheme != "http" && req.URL.Scheme != "https") {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, xerror.Forbidden(xerror.DataSource).Detail("Invalid MongoDB certificate responder request")
	}
	transport := providercall.HTTPTransport{Base: a.ocsp, MaxResponseBytes: 64 << 10}
	return transport.RoundTrip(req.WithContext(providercall.WithCheck(req.Context(), func(context.Context) error { return a.check() })))
}

type providerConn struct {
	net.Conn
	authority *providerAuthority
}

func (c providerConn) Write(data []byte) (int, error) {
	if err := c.authority.check(); err != nil {
		_ = c.Close()
		return 0, err
	}
	//nolint:wrapcheck // TLS and the driver must receive the original socket error.
	return c.Conn.Write(data)
}

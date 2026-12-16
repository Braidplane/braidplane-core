package stripe

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/schemaquota"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

type provider func(*http.Request) (*http.Response, error)

func (p provider) RoundTrip(req *http.Request) (*http.Response, error) { return p(req) }
func response(code int, body string) *http.Response {
	return &http.Response{StatusCode: code, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}
}

func TestRestrictedKeyAndAccountSelection(t *testing.T) {
	for _, tc := range []struct {
		mode, key string
		ok        bool
	}{
		{"test", "rk_test_fixture", true},
		{"live", "rk_live_fixture", true},
		{"live", "rk_test_fixture", false},
		{"test", "rk_live_fixture", false},
		{"test", "sk_test_fixture", false},
		{"live", "pk_live_fixture", false},
		{"test", "rk_test_", false},
		{"other", "rk_other_fixture", false},
		{"test", "rk_test_x\nsecret", false},
	} {
		_, err := New(t.Context(), Config{Mode: tc.mode}, Credentials{APIKey: tc.key})
		if tc.ok {
			require.NoError(t, err)
		} else {
			require.Error(t, err)
			require.NotContains(t, err.Error(), tc.key)
		}
	}
	for _, tenant := range []string{"a", "b"} {
		key := "rk_test_fixture_" + tenant
		c, err := New(t.Context(), Config{Mode: "test"}, Credentials{APIKey: key})
		require.NoError(t, err)
		c.transport = provider(func(req *http.Request) (*http.Response, error) {
			require.Equal(t, "Bearer "+key, req.Header.Get("Authorization"))
			require.Empty(t, req.Header.Get("Stripe-Account"))
			require.Empty(t, req.Header.Get("X-Stripe-Client-Telemetry"))
			require.NotContains(t, req.Header.Get("X-Stripe-Client-User-Agent"), "telemetry_id")
			require.Equal(t, "https://api.stripe.com/v1/customers?limit=1", req.URL.String())
			return response(200, `{"object":"list","data":[],"has_more":false}`), nil
		})
		require.NoError(t, c.TestConnection(t.Context()))
		require.NoError(t, c.Close())
	}
}

func TestOAuthGrantIsBoundToMode(t *testing.T) {
	for _, mode := range []string{"test", "live"} {
		cfg := Config{Mode: mode}
		grant := Credentials{AccessToken: "synthetic-access-token", OAuthMode: mode}
		require.Error(t, ValidateRestrictedKey(&cfg, grant))
		c, err := New(t.Context(), cfg, grant)
		require.NoError(t, err)
		c.transport = provider(func(req *http.Request) (*http.Response, error) {
			require.Equal(t, "Bearer synthetic-access-token", req.Header.Get("Authorization"))
			require.Empty(t, req.Header.Get("Stripe-Account"))
			return response(200, `{"object":"list","data":[],"has_more":false}`), nil
		})
		require.NoError(t, c.TestConnection(t.Context()))
		for _, invalid := range []Credentials{
			{AccessToken: grant.AccessToken},
			{OAuthMode: mode},
			{AccessToken: grant.AccessToken, OAuthMode: mode, APIKey: "rk_" + mode + "_fixture"},
		} {
			_, err = New(t.Context(), cfg, invalid)
			require.ErrorIs(t, err, xerror.InvalidCredentials())
		}
		grant.OAuthMode = "other"
		require.ErrorIs(t, Validate(&cfg, grant), xerror.InvalidCredentials())
	}
}

func TestReadsAndSchema(t *testing.T) {
	c, err := New(t.Context(), Config{Mode: "test"}, Credentials{APIKey: "rk_test_fixture"})
	require.NoError(t, err)
	schema, err := c.IntrospectSchema(t.Context())
	require.NoError(t, err)
	require.Len(t, schema.Objects, 4)
	for i, r := range resources {
		t.Run(r.name, func(t *testing.T) {
			var calls int
			c.transport = provider(func(req *http.Request) (*http.Response, error) {
				calls++
				require.Equal(t, http.MethodGet, req.Method)
				require.Equal(t, "api.stripe.com", req.URL.Host)
				require.Equal(t, r.path, req.URL.Path)
				require.Equal(t, "2", req.URL.Query().Get("limit"))
				if r.name == "subscriptions" {
					require.Equal(t, "all", req.URL.Query().Get("status"))
				}
				switch calls {
				case 1:
					require.Empty(t, req.URL.Query().Get("starting_after"))
					body := fmt.Sprintf(`{"object":"list","data":[{"id":%q,"created":123,"livemode":false,"amount":9007199254740993,"client_secret":"synthetic-private","metadata":{"private":true}}],"has_more":true}`, r.prefix+"first")
					return response(200, body), nil
				case 2:
					require.Equal(t, r.prefix+"first", req.URL.Query().Get("starting_after"))
					return response(200, `{"object":"list","data":[],"has_more":false}`), nil
				default:
					t.Fatal("unexpected pagination or retry")
					return nil, xerror.Unexpected()
				}
			})
			raw := json.RawMessage(fmt.Sprintf(`{"type":"stripe","object_type":%q,"operation":"list","starting_after":"{{cursor}}","limit":3}`, r.name))
			require.True(t, IsReadStatement(raw))
			cursor := ""
			for page := 1; page <= 2; page++ {
				out, err := c.Execute(t.Context(), raw, map[string]types.TypedParam{"cursor": {Value: cursor}}, types.ExecutionLimits{MaxResultRows: 2})
				require.NoError(t, err)
				require.NoError(t, out.Error())
				rows, ok := out.ObjectRows()
				require.True(t, ok)
				require.Equal(t, schema.Objects[i].Name, rows.ObjectType)
				for j, f := range schema.Objects[i].Properties {
					require.Equal(t, f.Name, rows.ColumnNames[j])
				}
				if page == 1 {
					require.Equal(t, 1, rows.RowCount)
					require.Equal(t, int64(123), rows.Rows[0]["created"])
					require.NotContains(t, rows.Rows[0], "client_secret")
					require.NotContains(t, rows.Rows[0], "metadata")
					if r.name == "payments" {
						require.Equal(t, int64(9007199254740993), rows.Rows[0]["amount"])
					}
					require.True(t, rows.HasMore)
					require.NotNil(t, rows.NextCursor)
					cursor = *rows.NextCursor
				} else {
					require.Zero(t, rows.RowCount)
					require.False(t, rows.HasMore)
					require.Nil(t, rows.NextCursor)
				}
			}
			require.Equal(t, 2, calls)
		})
	}
	_, err = c.IntrospectSchema(schemaquota.WithQuota(t.Context(), 1, 100))
	require.Error(t, err)
}

func TestGuardedStripeChecksEachPageAtDispatch(t *testing.T) {
	c, err := New(t.Context(), Config{Mode: "test"}, Credentials{APIKey: "rk_test_fixture"})
	require.NoError(t, err)
	var calls, checks int
	c.transport = provider(func(req *http.Request) (*http.Response, error) {
		calls++
		require.Equal(t, "api.stripe.com", req.URL.Host)
		return response(200, `{"object":"list","data":[{"id":"cus_first","livemode":false}],"has_more":true}`), nil
	})
	revoked := xerror.Forbidden(xerror.DataSource).Detail("fixture authority expired")
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error {
		checks++
		if checks > 1 {
			return revoked
		}
		return nil
	})
	_, err = c.IntrospectSchema(ctx)
	require.NoError(t, err)
	require.Zero(t, calls)
	require.Zero(t, checks)
	out, err := c.Execute(ctx, json.RawMessage(`{"object_type":"customers"}`), nil)
	require.NoError(t, err)
	require.NoError(t, out.Error())
	rows, ok := out.ObjectRows()
	require.True(t, ok)
	require.Equal(t, "cus_first", *rows.NextCursor)

	out, err = c.Execute(ctx, json.RawMessage(`{"object_type":"customers","starting_after":"cus_first"}`), nil)
	require.NoError(t, err)
	require.ErrorIs(t, out.Error(), revoked)
	var denied providercall.DispatchDeniedError
	require.ErrorAs(t, out.Error(), &denied)
	require.Equal(t, 1, calls)

	override := "https://private.example.test"
	c.apiURL = &override
	out, err = c.Execute(ctx, json.RawMessage(`{"object_type":"customers"}`), nil)
	require.NoError(t, err)
	require.ErrorIs(t, out.Error(), xerror.Forbidden(xerror.DataSource))
	require.Equal(t, 1, calls)
	require.Equal(t, 2, checks)
}

func TestProviderErrorsAndLimits(t *testing.T) {
	const secret = "synthetic-sensitive-body"
	for _, tc := range []struct {
		status int
		body   string
		budget int64
		want   error
	}{
		{401, secret, 100, xerror.InvalidCredentials()},
		{403, secret, 100, xerror.Forbidden(xerror.DataSource)},
		{429, secret, 100, xerror.Unavailable(xerror.DataSource)},
		{302, secret, 100, xerror.ConnectionFailed(xerror.DataSource)},
		{500, secret, 100, xerror.ConnectionFailed(xerror.DataSource)},
		{200, strings.Repeat(secret, 10), 16, xerror.ExecutionResponseSizeExceeded()},
		{200, `{"object":"list","has_more":false,"data":[{},{}]}`, 100, xerror.ExecutionRowLimitExceeded()},
		{200, `{"object":"list","has_more":false,"data":[{"id":"cus_x","livemode":true}]}`, 100, xerror.ConnectionFailed(xerror.DataSource)},
		{200, `{"object":"list","has_more":true,"data":[]}`, 100, xerror.ConnectionFailed(xerror.DataSource)},
		{200, secret, 100, xerror.ConnectionFailed(xerror.DataSource)},
	} {
		t.Run(strconv.Itoa(tc.status), func(t *testing.T) {
			calls := 0
			c := &Connector{key: "rk_test_fixture", transport: provider(func(*http.Request) (*http.Response, error) { calls++; return response(tc.status, tc.body), nil })}
			out, err := c.Execute(t.Context(), json.RawMessage(`{"object_type":"customers","limit":1}`), nil, types.ExecutionLimits{HTTPMaxResponseBytes: tc.budget})
			require.NoError(t, err)
			require.ErrorIs(t, out.Error(), tc.want)
			require.NotContains(t, out.Error().Error(), secret)
			require.NotContains(t, out.Error().Error(), c.key)
			require.Equal(t, 1, calls)
		})
	}
}

func TestStatementAndCancellation(t *testing.T) {
	for _, raw := range []string{
		`{"object_type":"refunds"}`, `{"object_type":"customers","operation":"delete"}`,
		`{"object_type":"customers","limit":101}`, `{"object_type":"customers","limit":0}`,
		`{"object_type":"customers","starting_after":"pi_wrong"}`, `{"object_type":"customers","account":"acct_other"}`,
		`{"object_type":"customers"}{}`, `{"type":"http","object_type":"customers"}`,
	} {
		require.False(t, IsReadStatement(json.RawMessage(raw)))
	}
	ctx, cancel := context.WithCancel(t.Context())
	c := &Connector{key: "rk_test_fixture", transport: provider(func(req *http.Request) (*http.Response, error) {
		cancel()
		<-req.Context().Done()
		return nil, req.Context().Err()
	})}
	out, err := c.Execute(ctx, json.RawMessage(`{"object_type":"customers"}`), nil)
	require.NoError(t, err)
	require.ErrorIs(t, out.Error(), context.Canceled)
	_, err = c.IntrospectSchema(ctx)
	require.ErrorIs(t, err, context.Canceled)
}

func TestInvoiceReadKeepsCreationWindowAcrossPages(t *testing.T) {
	raw := json.RawMessage(`{"object_type":"invoices","created":{"from":"{{from}}","before":"1970-01-01T00:03:20Z"},"starting_after":"{{cursor}}"}`)
	require.True(t, IsReadStatement(raw))
	const newest = `{"object":"list","data":[{"id":"in_newest","created":199,"livemode":false}],"has_more":true}`
	const oldest = `{"object":"list","data":[{"id":"in_oldest","created":100,"livemode":false}],"has_more":false}`
	const outside = `{"object":"list","data":[{"id":"in_outside","created":200,"livemode":false}],"has_more":false}`
	bodies := []string{newest, oldest, outside}
	calls := 0
	c := &Connector{key: "rk_test_fixture", transport: provider(func(req *http.Request) (*http.Response, error) {
		require.Equal(t, "/v1/invoices", req.URL.Path)
		require.Equal(t, "100", req.URL.Query().Get("created[gte]"))
		require.Equal(t, "200", req.URL.Query().Get("created[lt]"))
		if calls == 0 {
			require.Empty(t, req.URL.Query().Get("starting_after"))
		} else {
			require.Equal(t, "in_newest", req.URL.Query().Get("starting_after"))
		}
		body := bodies[calls]
		calls++
		return response(http.StatusOK, body), nil
	})}
	params := map[string]types.TypedParam{"from": {Value: "1970-01-01T00:01:40Z"}, "cursor": {Value: ""}}
	first, err := c.Execute(t.Context(), raw, params)
	require.NoError(t, err)
	require.NoError(t, first.Error())
	rows, ok := first.ObjectRows()
	require.True(t, ok)
	require.NotNil(t, rows.NextCursor)
	params["cursor"] = types.TypedParam{Value: *rows.NextCursor}
	second, err := c.Execute(t.Context(), raw, params)
	require.NoError(t, err)
	require.NoError(t, second.Error())
	rows, ok = second.ObjectRows()
	require.True(t, ok)
	require.Equal(t, "in_oldest", rows.Rows[0]["id"])
	require.False(t, rows.HasMore)
	bad, err := c.Execute(t.Context(), raw, params)
	require.NoError(t, err)
	require.ErrorIs(t, bad.Error(), xerror.ConnectionFailed(xerror.DataSource))
	require.Equal(t, 3, calls)
}

func TestInvoiceCreationWindowRejectsInvalidBounds(t *testing.T) {
	for _, raw := range []string{
		`{"object_type":"payments","created":{"from":"{{from}}","before":"{{before}}"}}`,
		`{"object_type":"invoices","created":{"from":"1970-01-01T00:00:02Z","before":"1970-01-01T00:00:01Z"}}`,
		`{"object_type":"invoices","created":{"from":"1970-01-01T00:00:01.5Z","before":"1970-01-01T00:00:02Z"}}`,
		`{"object_type":"invoices","created":{"from":"1970-01-01T00:00:01.0000000001Z","before":"1970-01-01T00:00:02Z"}}`,
		`{"object_type":"invoices","created":{"from":"1970-01-01T00:00:01Z","before":"1970-01-01T00:00:02.0000000001Z"}}`,
		`{"object_type":"invoices","created":{"from":"{{from}}"}}`,
		`{"object_type":"invoices","max_pages":2}`,
		`{"object_type":"invoices","max_pages":null,"created":{"from":"{{from}}","before":"{{before}}"}}`,
		`{"object_type":"invoices","max_pages":101,"created":{"from":"{{from}}","before":"{{before}}"}}`,
		`{"object_type":"invoices","max_pages":2,"starting_after":"in_old","created":{"from":"{{from}}","before":"{{before}}"}}`,
	} {
		require.False(t, IsReadStatement(json.RawMessage(raw)), raw)
	}
	c := &Connector{key: "rk_test_fixture", transport: provider(func(*http.Request) (*http.Response, error) {
		t.Fatal("invalid bounds reached Stripe")
		return nil, xerror.Unexpected()
	})}
	raw := json.RawMessage(`{"object_type":"invoices","created":{"from":"{{from}}","before":"1970-01-01T00:00:02Z"}}`)
	for _, params := range []map[string]types.TypedParam{
		nil, {"from": {Value: 1}}, {"from": {Value: "1970-01-01T00:00:02Z"}},
	} {
		out, err := c.Execute(t.Context(), raw, params)
		require.NoError(t, err)
		require.ErrorIs(t, out.Error(), xerror.InvalidInput(xerror.Query))
	}
}

func TestInvoiceReadSendsEpochLowerBound(t *testing.T) {
	t.Parallel()
	c := &Connector{key: "rk_test_fixture", transport: provider(func(req *http.Request) (*http.Response, error) {
		require.Equal(t, []string{"0"}, req.URL.Query()["created[gte]"])
		require.Equal(t, []string{"1"}, req.URL.Query()["created[lt]"])
		return response(http.StatusOK, `{"object":"list","data":[],"has_more":false}`), nil
	})}
	raw := json.RawMessage(`{"object_type":"invoices","created":{"from":"1970-01-01T00:00:00.000Z","before":"1970-01-01T00:00:01Z"}}`)
	result, err := c.Execute(t.Context(), raw, nil)
	require.NoError(t, err)
	require.NoError(t, result.Error())
}

func TestInvoiceBackfillRequiresBothPinnedBoundsAndPageTraversal(t *testing.T) {
	t.Parallel()
	const lower = "2026-01-01T00:00:00Z"
	const upper = "2026-02-01T00:00:00Z"
	const base = `{"type":"stripe","object_type":"invoices","max_pages":3,"created":{"from":"{{window_from}}","before":"{{window_before}}"}}`
	params := map[string]types.TypedParam{"window_from": {Value: lower}, "window_before": {Value: upper}}
	require.NoError(t, ValidateInvoiceBackfillStatement([]byte(base), params, lower, upper))
	for _, statement := range []string{
		strings.Replace(base, `"max_pages":3,`, "", 1),
		strings.Replace(base, "{{window_from}}", "2026-01-02T00:00:00Z", 1),
		strings.Replace(base, "{{window_before}}", "{{window_from}}", 1),
		strings.Replace(base, `"invoices"`, `"payments"`, 1),
	} {
		require.ErrorIs(t, ValidateInvoiceBackfillStatement([]byte(statement), params, lower, upper), xerror.SourceQueryInvalid())
	}
}

func TestBoundedInvoiceReadCompletesWindowOrReturnsNoRows(t *testing.T) {
	const fields = `"object":"invoice","livemode":false,"currency":"usd","status":null,"customer":"cus_1","amount_due":1250,"amount_paid":0,"amount_remaining":1250`
	const first = `{"object":"list","data":[{"id":"in_newest","created":199,` + fields + `}],"has_more":true}`
	const last = `{"object":"list","data":[{"id":"in_oldest","created":100,` + fields + `}],"has_more":false}`
	const late = `{"object":"list","data":[{"id":"in_late","created":200,` + fields + `}],"has_more":false}`
	for _, tc := range []struct {
		name      string
		pageCap   int
		second    string
		status    int
		limits    types.ExecutionLimits
		revoke    bool
		calls     int
		wantError error
	}{
		{name: "full window", pageCap: 2, second: last, status: 200, calls: 2},
		{name: "page cap", pageCap: 1, calls: 1, wantError: xerror.ExecutionFailed()},
		{name: "row cap", pageCap: 2, limits: types.ExecutionLimits{MaxResultRows: 1}, calls: 1, wantError: xerror.ExecutionRowLimitExceeded()},
		{name: "cumulative byte cap", pageCap: 2, second: last, status: 200, limits: types.ExecutionLimits{HTTPMaxResponseBytes: int64(len(first) + len(last) - 1)}, calls: 2, wantError: xerror.ExecutionResponseSizeExceeded()},
		{name: "missing payment", pageCap: 2, second: strings.Replace(last, `"amount_paid":0,`, "", 1), status: 200, calls: 2, wantError: xerror.ConnectionFailed(xerror.DataSource)},
		{name: "null amount", pageCap: 2, second: strings.Replace(last, `"amount_due":1250`, `"amount_due":null`, 1), status: 200, calls: 2, wantError: xerror.ConnectionFailed(xerror.DataSource)},
		{name: "missing balance", pageCap: 2, second: strings.Replace(last, `,"amount_remaining":1250`, "", 1), status: 200, calls: 2, wantError: xerror.ConnectionFailed(xerror.DataSource)},
		{name: "missing currency", pageCap: 2, second: strings.Replace(last, `"currency":"usd",`, "", 1), status: 200, calls: 2, wantError: xerror.ConnectionFailed(xerror.DataSource)},
		{name: "late invoice", pageCap: 2, second: late, status: 200, calls: 2, wantError: xerror.ConnectionFailed(xerror.DataSource)},
		{name: "duplicate invoice", pageCap: 2, second: first, status: 200, calls: 2, wantError: xerror.ConnectionFailed(xerror.DataSource)},
		{name: "second request throttled", pageCap: 2, second: `{}`, status: 429, calls: 2, wantError: xerror.Unavailable(xerror.DataSource)},
		{name: "second dispatch no longer authorized", pageCap: 2, revoke: true, calls: 1, wantError: xerror.Forbidden(xerror.DataSource)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			c := &Connector{key: "rk_test_fixture", transport: provider(func(req *http.Request) (*http.Response, error) {
				calls++
				query := req.URL.Query()
				require.Equal(t, "/v1/invoices", req.URL.Path)
				require.Equal(t, "100", query.Get("created[gte]"))
				require.Equal(t, "200", query.Get("created[lt]"))
				require.Equal(t, "1", query.Get("limit"))
				if calls == 1 {
					require.Empty(t, query.Get("starting_after"))
					return response(http.StatusOK, first), nil
				}
				require.Equal(t, 2, calls)
				require.Equal(t, "in_newest", query.Get("starting_after"))
				return response(tc.status, tc.second), nil
			})}
			statement := fmt.Sprintf(`{"object_type":"invoices","limit":1,"max_pages":%d,"created":{"from":"{{lower}}","before":"1970-01-01T00:03:20Z"}}`, tc.pageCap)
			params := map[string]types.TypedParam{"lower": {Value: "1970-01-01T00:01:40Z"}}
			ctx := t.Context()
			if tc.revoke {
				ctx = providercall.WithCheck(ctx, func(context.Context) error {
					if calls != 0 {
						return xerror.Forbidden(xerror.DataSource)
					}
					return nil
				})
			}
			out, err := c.Execute(ctx, json.RawMessage(statement), params, tc.limits)
			require.NoError(t, err)
			require.Equal(t, tc.calls, calls)
			if tc.wantError != nil {
				require.ErrorIs(t, out.Error(), tc.wantError)
				rows, _ := out.ObjectRows()
				require.Empty(t, rows.Rows)
				return
			}
			require.NoError(t, out.Error())
			rows, ok := out.ObjectRows()
			require.True(t, ok)
			require.Len(t, rows.Rows, 2)
			require.Equal(t, "in_newest", rows.Rows[0]["id"])
			require.Equal(t, "in_oldest", rows.Rows[1]["id"])
			require.Equal(t, int64(0), rows.Rows[1]["amount_paid"])
			require.Nil(t, rows.Rows[1]["status"])
			require.Equal(t, 2, rows.RowCount)
			require.False(t, rows.HasMore)
			require.Nil(t, rows.NextCursor)
		})
	}
}

func TestRetainedBudgetAndInvalidCursorBindings(t *testing.T) {
	calls := 0
	c := &Connector{key: "rk_test_fixture", transport: provider(func(*http.Request) (*http.Response, error) {
		calls++
		return response(200, `{"object":"list","has_more":false,"data":[]}`), nil
	})}
	raw := json.RawMessage(`{"object_type":"customers","starting_after":"{{cursor}}"}`)
	for _, params := range []map[string]types.TypedParam{
		nil, {"cursor": {Value: 1}}, {"cursor": {Value: "pi_wrong"}},
	} {
		out, err := c.Execute(t.Context(), raw, params)
		require.NoError(t, err)
		require.ErrorIs(t, out.Error(), xerror.InvalidInput(xerror.Query))
	}
	require.Zero(t, calls)
	out, err := c.Execute(t.Context(), raw, map[string]types.TypedParam{"cursor": {Value: ""}}, types.ExecutionLimits{MaxResponseBytes: 64})
	require.NoError(t, err)
	require.ErrorIs(t, out.Error(), xerror.ExecutionResponseSizeExceeded())
	require.Equal(t, 1, calls)
}

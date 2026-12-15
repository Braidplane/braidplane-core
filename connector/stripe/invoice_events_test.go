package stripe

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func syntheticInvoiceEvent(id, kind, invoice string, stamp time.Time) string {
	return fmt.Sprintf(`{"id":"%s","object":"event","type":"invoice.%s","created":%d,"livemode":false,"data":{"object":{"object":"invoice","id":"%s"}}}`, id, kind, stamp.Unix(), invoice)
}

func eventList(more bool, events ...string) string {
	return fmt.Sprintf(`{"object":"list","has_more":%t,"data":[%s]}`, more, strings.Join(events, ","))
}

func TestInvoiceEvents(t *testing.T) {
	t.Parallel()
	before := time.Now().UTC().Truncate(time.Second)
	from := before.Add(-time.Hour)
	first := eventList(true, syntheticInvoiceEvent("evt_1", "deleted", "in_draft", from), syntheticInvoiceEvent("evt_2", "paid", "in_old", from))
	second := eventList(false, syntheticInvoiceEvent("evt_3", "updated", "in_draft", from), syntheticInvoiceEvent("evt_4", "payment_succeeded", "in_old", from))
	for _, creds := range []Credentials{{APIKey: "rk_test_example"}, {AccessToken: "sk_test_fixture", OAuthMode: "test"}} {
		c, err := New(t.Context(), Config{Mode: "test"}, creds)
		require.NoError(t, err)
		calls := 0
		c.transport = provider(func(req *http.Request) (*http.Response, error) {
			calls++
			require.Equal(t, "GET", req.Method)
			require.Equal(t, "https://api.stripe.com/v1/events", req.URL.Scheme+"://"+req.URL.Host+req.URL.Path)
			require.Empty(t, req.Header.Get("Stripe-Account"))
			require.Equal(t, "Bearer "+c.key, req.Header.Get("Authorization"))
			q := req.URL.Query()
			require.Equal(t, strconv.FormatInt(from.Unix(), 10), q.Get("created[gte]"))
			require.Equal(t, strconv.FormatInt(before.Unix(), 10), q.Get("created[lt]"))
			require.Equal(t, "100", q.Get("limit"))
			require.Contains(t, req.URL.RawQuery, "invoice.deleted")
			require.Contains(t, req.URL.RawQuery, "invoice.paid")
			require.NotContains(t, req.URL.RawQuery, "invoice.upcoming")
			if calls == 1 {
				require.Empty(t, q.Get("starting_after"))
				return response(200, first), nil
			}
			require.Equal(t, "evt_2", q.Get("starting_after"))
			return response(200, second), nil
		})
		changes, used, err := c.InvoiceEvents(t.Context(), from, before, 2, 2, maxResponseBytes)
		require.NoError(t, err)
		require.Equal(t, 2, calls)
		require.Equal(t, int64(len(first)+len(second)), used)
		require.Equal(t, []InvoiceChange{{ID: "in_draft", Deleted: true, EventCreated: from.Unix()}, {ID: "in_old", EventCreated: from.Unix()}}, changes)
	}
}

func TestInvoiceEventsDiscardPartialRead(t *testing.T) {
	t.Parallel()
	before := time.Now().UTC().Truncate(time.Second)
	from := before.Add(-time.Hour)
	event := syntheticInvoiceEvent("evt_1", "created", "in_one", from)
	first := eventList(true, event)
	next := syntheticInvoiceEvent("evt_2", "updated", "in_two", from)
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   error
	}{
		{"permission", 403, "", xerror.Forbidden(xerror.DataSource)},
		{"throttle", 429, "", xerror.Unavailable(xerror.DataSource)},
		{"duplicate", 200, eventList(false, event), nil},
		{"wrong mode", 200, eventList(false, strings.Replace(next, "false", "true", 1)), nil},
		{"foreign account", 200, eventList(false, strings.Replace(next, `"id":`, `"account":"acct_1","id":`, 1)), nil},
		{"cutoff", 200, eventList(false, syntheticInvoiceEvent("evt_2", "updated", "in_two", before)), nil},
		{"no invoice", 200, eventList(false, syntheticInvoiceEvent("evt_2", "deleted", "", from)), nil},
		{"unexpected type", 200, eventList(false, syntheticInvoiceEvent("evt_2", "upcoming", "in_two", from)), nil},
		{"truncated", 200, `{"object":"list","data":[]}`, nil},
		{"no progress", 200, eventList(true), nil},
		{"bytes", 200, eventList(false, next), xerror.ExecutionResponseSizeExceeded()},
		{"rows", 200, eventList(false, next), xerror.ExecutionRowLimitExceeded()},
		{"pages", 200, eventList(false, next), xerror.ExecutionRowLimitExceeded()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &Connector{key: "rk_test_fixture", transport: provider(func(req *http.Request) (*http.Response, error) {
				if req.URL.Query().Get("starting_after") == "" {
					return response(200, first), nil
				}
				return response(tc.status, tc.body), nil
			})}
			budget := int64(maxResponseBytes)
			rows, pages := 2, 2
			switch tc.name {
			case "bytes":
				budget = int64(len(first) + len(tc.body) - 1)
			case "rows":
				rows = 1
			case "pages":
				pages = 1
			}
			changes, _, err := c.InvoiceEvents(t.Context(), from, before, pages, rows, budget)
			require.Error(t, err)
			require.Nil(t, changes)
			if tc.want != nil {
				require.ErrorIs(t, err, tc.want)
			}
		})
	}
}

func TestInvoiceEventRetentionAndEmptyRead(t *testing.T) {
	t.Parallel()
	before := time.Now().UTC().Truncate(time.Second)
	calls := 0
	c := &Connector{key: "rk_test_fixture", transport: provider(func(*http.Request) (*http.Response, error) {
		calls++
		return response(200, eventList(false)), nil
	})}
	_, _, err := c.InvoiceEvents(t.Context(), before.Add(-31*24*time.Hour), before, 1, 1, maxResponseBytes)
	require.ErrorIs(t, err, xerror.SourceQueryInvalid())
	require.Zero(t, calls)
	changes, _, err := c.InvoiceEvents(t.Context(), before.Add(-time.Hour), before, 1, 1, maxResponseBytes)
	require.NoError(t, err)
	require.Empty(t, changes)
	require.Equal(t, 1, calls)
}

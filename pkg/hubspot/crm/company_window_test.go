package crm

import (
	"encoding/json"
	"io"
	"math"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/stretchr/testify/require"
)

const (
	firstCompanyPage = `{"total":2,"results":[{"id":"11","archived":false,"properties":{"hs_lastmodifieddate":"2026-01-01T00:00:00Z"}}],"paging":{"next":{"after":"1"}}}`
	lastCompanyPage  = `{"total":2,"results":[{"id":"22","archived":false,"properties":{"hs_lastmodifieddate":"2026-01-01T00:00:00Z"}}]}`
)

func companySearchWindow() CompanyWindow {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	return CompanyWindow{From: start, Before: start.Add(time.Hour), PageSize: 1, Properties: []string{"name"}}
}

func windowReply(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}
}

func TestCompanySearchWindow(t *testing.T) {
	t.Parallel()
	calls := 0
	c := companyClient(t, func(r *http.Request) (*http.Response, error) {
		calls++
		require.Equal(t, "POST", r.Method)
		require.Equal(t, "/crm/objects/2026-03/companies/search", r.URL.RequestURI())
		raw, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		var data map[string]any
		require.NoError(t, json.Unmarshal(raw, &data))
		require.Equal(t, []any{"hs_object_id"}, data["sorts"])
		require.Equal(t, []any{"name", "hs_lastmodifieddate"}, data["properties"])
		require.InDelta(t, 1, data["limit"], 0)
		filters, err := json.Marshal(data["filterGroups"])
		require.NoError(t, err)
		require.JSONEq(t, `[{"filters":[{"propertyName":"hs_lastmodifieddate","operator":"GTE","value":"1767225600000"},{"propertyName":"hs_lastmodifieddate","operator":"LT","value":"1767229200000"}]}]`, string(filters))
		if calls == 1 {
			require.NotContains(t, data, "after")
			return windowReply(200, firstCompanyPage), nil
		}
		require.Equal(t, "1", data["after"])
		return windowReply(200, lastCompanyPage), nil
	})
	w := companySearchWindow()
	w.MaxResponseBytes = math.MaxInt64
	rows, err := c.SearchCompanyWindow(t.Context(), w)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.Equal(t, "11", rows[0].ID)
	require.Equal(t, "22", rows[1].ID)
	require.Equal(t, 2, calls)
}

func TestCompanyWindowDiscardsPartialResults(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"interrupted", 0, ""},
		{"throttled", 429, "{}"},
		{"partial", 206, lastCompanyPage},
		{"pending", 202, lastCompanyPage},
		{"missing total", 200, `{"results":[]}`},
		{"missing row", 200, `{"total":2,"results":[]}`},
		{"total changed", 200, strings.Replace(lastCompanyPage, "total\":2", "total\":3", 1)},
		{"repeated ID", 200, strings.Replace(lastCompanyPage, "22", "11", 1)},
		{"archived", 200, strings.Replace(lastCompanyPage, "false", "true", 1)},
		{"upper boundary", 200, strings.Replace(lastCompanyPage, "T00", "T01", 1)},
		{"before window", 200, strings.Replace(lastCompanyPage, "2026", "2025", 1)},
		{"invalid time", 200, strings.Replace(lastCompanyPage, "2026", "oops", 1)},
		{"extra page", 200, strings.Replace(firstCompanyPage, "11", "22", 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			c := companyClient(t, func(*http.Request) (*http.Response, error) {
				calls++
				if calls == 1 {
					return windowReply(200, firstCompanyPage), nil
				}
				if tc.status == 0 {
					return nil, io.ErrUnexpectedEOF
				}
				return windowReply(tc.status, tc.body), nil
			})
			rows, err := c.SearchCompanyWindow(t.Context(), companySearchWindow())
			require.Error(t, err)
			require.Nil(t, rows)
			require.Equal(t, 2, calls)
		})
	}
}

func TestCompanyWindowBounds(t *testing.T) {
	t.Parallel()
	calls := 0
	c := companyClient(t, func(*http.Request) (*http.Response, error) {
		calls++
		if calls == 3 {
			return windowReply(200, lastCompanyPage), nil
		}
		return windowReply(200, firstCompanyPage), nil
	})
	w := companySearchWindow()
	w.From = w.Before
	_, err := c.SearchCompanyWindow(t.Context(), w)
	require.Error(t, err)
	require.Zero(t, calls)
	w = companySearchWindow()
	w.MaxRows = 1
	rows, err := c.SearchCompanyWindow(t.Context(), w)
	require.ErrorIs(t, err, xerror.ExecutionRowLimitExceeded())
	require.Nil(t, rows)
	w = companySearchWindow()
	w.MaxResponseBytes = int64(len(firstCompanyPage) + len(lastCompanyPage) - 1)
	rows, err = c.SearchCompanyWindow(t.Context(), w)
	require.ErrorIs(t, err, xerror.ExecutionResponseSizeExceeded())
	require.Nil(t, rows)
	require.Equal(t, 3, calls)
}

func TestCompanyWindowOverlap(t *testing.T) {
	t.Parallel()
	w := companySearchWindow()
	calls := 0
	c := companyClient(t, func(req *http.Request) (*http.Response, error) {
		calls++
		if calls == 1 {
			return windowReply(200, `{"total":0,"results":[]}`), nil
		}
		raw, err := io.ReadAll(req.Body)
		require.NoError(t, err)
		require.Contains(t, string(raw), `"value":"1767228900000"`)
		return windowReply(200, `{"total":1,"results":[{"id":"33","archived":false,"properties":{"hs_lastmodifieddate":"2026-01-01T00:59:00Z"}}]}`), nil
	})
	rows, err := c.SearchCompanyWindow(t.Context(), w)
	require.NoError(t, err)
	require.Empty(t, rows)
	w.From = w.Before.Add(-5 * time.Minute)
	w.Before = w.Before.Add(time.Hour)
	rows, err = c.SearchCompanyWindow(t.Context(), w)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "33", rows[0].ID)
}

func TestCompanyWindowStalledCursor(t *testing.T) {
	t.Parallel()
	calls := 0
	c := companyClient(t, func(*http.Request) (*http.Response, error) {
		calls++
		body := strings.Replace(firstCompanyPage, `"total":2`, `"total":3`, 1)
		if calls == 2 {
			body = strings.Replace(body, `"id":"11"`, `"id":"22"`, 1)
		}
		return windowReply(200, body), nil
	})
	rows, err := c.SearchCompanyWindow(t.Context(), companySearchWindow())
	require.Error(t, err)
	require.Nil(t, rows)
	require.Equal(t, 2, calls)
}

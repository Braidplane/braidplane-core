package gitlab_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	gitlabprovider "github.com/Braidplane/braidplane-core/pkg/gitprovider/gitlab"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestReadMergeRequests(t *testing.T) {
	const first = `[{"project_id":42,"target_project_id":42,"source_project_id":99,"iid":7,"state":"opened","description":"private","updated_at":"2026-01-01T00:00:00Z"}]`
	const last = `[{"project_id":42,"target_project_id":42,"iid":8,"state":"merged","updated_at":"2026-01-01T01:00:00Z"}]`
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	for _, tc := range []struct {
		name, body, next string
		status           int
	}{
		{"both bounds", last, "", 200},
		{"missing record", last, "", 200},
		{"excess record", last, "", 200},
		{"changed count", last, "", 200},
		{"duplicate count", last, "", 200},
		{"duplicate", first, "", 200},
		{"wrong target", strings.Replace(last, `"target_project_id":42`, `"target_project_id":43`, 1), "", 200},
		{"wrong project", strings.Replace(last, `"project_id":42`, `"project_id":43`, 1), "", 200},
		{"past end", strings.Replace(last, "01:00:00", "01:00:01", 1), "", 200},
		{"missing headers", last, "", 200},
		{"bad link", last, "", 200},
		{"short total", last, "", 200},
		{"empty next", last, "", 200},
		{"large error", strings.Repeat("x", 2<<20), "", 500},
		{"invalid page", last, "invalid", 200},
		{"cycle", last, "2", 200},
		{"missing", "null", "", 200},
		{"malformed", "[null]", "", 200},
		{"trailing", last + "[]", "", 200},
		{"large", last + strings.Repeat(" ", 1<<20), "", 200},
		{"denied", "private", "", 403},
		{"expired", "private", "", 401},
		{"limited", `{"message":"private"}`, "", 429},
		{"revoked", last, "", 200},
		{"overflow", last, "", 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodGet, r.Method)
				assert.Equal(t, "/api/v4/projects/42/merge_requests", r.URL.Path)
				assert.Equal(t, "Bearer synthetic", r.Header.Get("Authorization"))
				q := r.URL.Query()
				assert.Equal(t, "updated_at", q.Get("order_by"))
				assert.Equal(t, "asc", q.Get("sort"))
				assert.Equal(t, start.Format(time.RFC3339), q.Get("updated_after"))
				assert.Equal(t, end.Format(time.RFC3339), q.Get("updated_before"))
				if calls.Add(1) == 1 {
					assert.Equal(t, "1", q.Get("page"))
					if tc.name == "missing record" || tc.name == "changed count" {
						w.Header().Set("X-Total", "3")
					}
					w.Header().Set("Link", `<https://unsent.example.test/other?page=2>; rel="next"`)
					_, _ = io.WriteString(w, first)
					return
				}
				assert.Equal(t, "2", q.Get("page"))
				if tc.name == "missing headers" {
					_, _ = io.WriteString(w, "["+strings.Repeat(last[1:len(last)-1]+",", 99)+last[1:])
					return
				}
				switch tc.name {
				case "excess record":
					w.Header().Set("X-Total", "1")
				case "changed count":
					w.Header().Set("X-Total", "2")
				case "duplicate count":
					w.Header().Add("X-Total", "2")
					w.Header().Add("X-Total", "2")
				case "short total":
					w.Header().Set("X-Total-Pages", "3")
				case "empty next":
					w.Header().Set("X-Total-Pages", "3")
					w.Header().Set("X-Next-Page", "")
				case "bad link":
					w.Header().Set("Link", "<page>; broken")
				default:
					w.Header().Set("X-Next-Page", tc.next)
				}
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			t.Cleanup(server.Close)
			ctx := providercall.WithCheck(transportsecurity.WithPlaintext(t.Context()), func(context.Context) error {
				if tc.name == "revoked" && calls.Load() > 0 {
					return xerror.Forbidden(xerror.DataSource)
				}
				return nil
			})
			limit := 2
			if tc.name == "missing headers" {
				limit = 200
			}
			if tc.name == "overflow" {
				limit = 1
			}
			got, err := gitlabprovider.ReadMergeRequests(ctx, gitprovider.Config{BaseURL: server.URL, AllowPrivateHosts: true}, gitprovider.Credentials{Token: "synthetic"}, 42, start, end, limit)
			if tc.name == "both bounds" {
				require.NoError(t, err)
				require.Equal(t, []gitlabprovider.MergeRequestRow{{ProjectID: 42, IID: 7, State: "opened", UpdatedAt: start}, {ProjectID: 42, IID: 8, State: "merged", UpdatedAt: end}}, got)
				return
			}
			require.Error(t, err)
			if tc.name == "missing headers" {
				require.ErrorContains(t, err, "page could not be read")
			}
			require.Nil(t, got)
			require.NotContains(t, err.Error(), "private")
			if tc.status == 429 {
				require.Contains(t, xerror.PublicDetail(err), "rate limit")
			}
			if tc.name == "revoked" || tc.name == "overflow" {
				require.EqualValues(t, 1, calls.Load())
			} else {
				require.EqualValues(t, 2, calls.Load())
			}
		})
	}
}

func TestReadIssues(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	for _, tc := range []struct{ name, extra string }{
		{"visible", `,"confidential":false`},
		{"confidential", `,"confidential":true`},
		{"missing", ""},
		{"unknown", `,"confidential":null`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodGet, r.Method)
				assert.Equal(t, "/api/v4/projects/42/issues", r.URL.Path)
				assert.Equal(t, "Bearer synthetic", r.Header.Get("Authorization"))
				q := r.URL.Query()
				assert.Equal(t, "all", q.Get("scope"))
				assert.Equal(t, "false", q.Get("confidential"))
				w.Header().Set("X-Total", "2")
				if q.Get("page") == "1" {
					w.Header().Set("X-Next-Page", "2")
					_, _ = io.WriteString(w, `[{"project_id":42,"iid":7,"confidential":false,"state":"opened","updated_at":"2026-01-01T00:00:00Z"}]`)
					return
				}
				assert.Equal(t, "2", q.Get("page"))
				_, _ = io.WriteString(w, `[{"project_id":42,"iid":8,"title":"private","state":"closed","updated_at":"2026-01-01T01:00:00Z"`+tc.extra+`}]`)
			}))
			t.Cleanup(server.Close)
			ctx := providercall.WithCheck(transportsecurity.WithPlaintext(t.Context()), func(context.Context) error { return nil })
			got, err := gitlabprovider.ReadIssues(ctx, gitprovider.Config{BaseURL: server.URL, AllowPrivateHosts: true}, gitprovider.Credentials{Token: "synthetic"}, 42, start, end, 2)
			if tc.name == "visible" {
				require.NoError(t, err)
				require.Equal(t, []gitlabprovider.ProjectReportRow{{ProjectID: 42, IID: 7, State: "opened", UpdatedAt: start}, {ProjectID: 42, IID: 8, State: "closed", UpdatedAt: end}}, got)
				return
			}
			require.ErrorIs(t, err, xerror.Forbidden(xerror.DataSource))
			require.Nil(t, got)
			require.NotContains(t, err.Error(), "private")
		})
	}
}

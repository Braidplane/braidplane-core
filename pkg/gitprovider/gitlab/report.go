package gitlab

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	gogitlab "gitlab.com/gitlab-org/api/client-go/v2"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// ProjectReportRow identifies an issue or merge request in one project report.
// No branch contents, author details or description leave the client.
type ProjectReportRow struct {
	ProjectID int64     `json:"project_id"`
	IID       int64     `json:"iid"`
	State     string    `json:"state"`
	UpdatedAt time.Time `json:"updated_at"`
}

// MergeRequestRow is the row type for merge request reports.
type MergeRequestRow = ProjectReportRow

// ReadIssues reads non-confidential issue states for the same inclusive window
// as ReadMergeRequests. A missing confidentiality flag invalidates the report.
func ReadIssues(ctx context.Context, config gitprovider.Config, creds gitprovider.Credentials, projectID int64, start, end time.Time, limit int) ([]ProjectReportRow, error) {
	return readReport(ctx, config, creds, projectID, start, end, limit, "issues")
}

// ReadMergeRequests reads current states within inclusive, whole-second bounds.
// Offset pages can shift during edits. This report is not a change feed.
func ReadMergeRequests(ctx context.Context, config gitprovider.Config, creds gitprovider.Credentials, projectID int64, start, end time.Time, limit int) ([]ProjectReportRow, error) {
	return readReport(ctx, config, creds, projectID, start, end, limit, "merge_requests")
}

func readReport(ctx context.Context, config gitprovider.Config, creds gitprovider.Credentials, projectID int64, start, end time.Time, limit int, resource string) ([]ProjectReportRow, error) {
	if !providercall.HasCheck(ctx) {
		return nil, xerror.Forbidden(xerror.DataSource).Detail("GitLab reporting requires a project access check")
	}
	if projectID <= 0 || start.IsZero() || !start.Before(end) || start.Nanosecond() != 0 || end.Nanosecond() != 0 || limit < 1 || limit > 1000 {
		return nil, xerror.InvalidInput(xerror.DataSource).Detail("GitLab reporting requires a project, ordered whole-second bounds and a limit of 1 to 1000")
	}
	id := strconv.FormatInt(projectID, 10)
	client, err := NewOAuth(ctx, config, creds, gitprovider.RepositoryRef{Provider: repostore.ProviderGitLab, ProjectPath: id})
	if err != nil {
		return nil, err
	}
	if !config.AllowPrivateHosts {
		defer client.client.HTTPClient().CloseIdleConnections()
	}
	start, end = start.UTC(), end.UTC()
	order, sort, scope := "updated_at", "asc", "all"
	opts := &reportOptions{Scope: scope, UpdatedAfter: &start, UpdatedBefore: &end, OrderBy: order, Sort: sort}
	opts.PerPage = 100
	if resource == "issues" {
		opts.Confidential = "false"
	}
	rows := make([]ProjectReportRow, 0, limit)
	seen := make(map[int64]bool)
	total := -1 // GitLab can omit X-Total on any page.
	for opts.Page = 1; ; opts.Page++ {
		batch, headers, err := client.reportPage(ctx, resource, opts)
		if err != nil {
			return nil, err
		}
		next, ok := reportContinuation(headers, opts.Page, len(batch))
		if !ok {
			return nil, xerror.Unavailable(xerror.DataSource).Detail("GitLab report page could not be read")
		}
		if raw := headers.Get("X-Total"); raw != "" {
			count, err := strconv.Atoi(raw)
			if err != nil || count < 0 || (total >= 0 && count != total) {
				return nil, xerror.Unavailable(xerror.DataSource).Detail("GitLab returned inconsistent report totals")
			}
			total = count
		}
		for _, item := range batch {
			if item.ProjectID != projectID || (resource == "merge_requests" && item.TargetProjectID != projectID) || (resource == "issues" && (item.Confidential == nil || *item.Confidential)) {
				return nil, xerror.Forbidden(xerror.DataSource).Detail("GitLab item is outside the selected report")
			}
			if item.IID <= 0 || seen[item.IID] || item.State == "" || item.UpdatedAt.Before(start) || item.UpdatedAt.After(end) ||
				(len(rows) > 0 && item.UpdatedAt.Before(rows[len(rows)-1].UpdatedAt)) {
				return nil, xerror.Unavailable(xerror.DataSource).Detail("GitLab returned inconsistent report rows")
			}
			if len(rows) == limit {
				return nil, xerror.ExecutionRowLimitExceeded()
			}
			seen[item.IID] = true
			rows = append(rows, item.ProjectReportRow)
		}
		if total >= 0 && ((!next && len(rows) != total) || (next && len(rows) >= total)) {
			return nil, xerror.Unavailable(xerror.DataSource).WithPublicDetail("The GitLab report does not match the reported record count. Retry the same period.")
		}
		if !next {
			return rows, nil
		}
		if len(rows) == limit || opts.Page == 10 {
			return nil, xerror.ExecutionRowLimitExceeded()
		}
	}
}

type reportOptions struct {
	gogitlab.ListOptions
	Scope         string     `url:"scope"`
	UpdatedAfter  *time.Time `url:"updated_after"`
	UpdatedBefore *time.Time `url:"updated_before"`
	OrderBy       string     `url:"order_by"`
	Sort          string     `url:"sort"`
	Confidential  string     `url:"confidential,omitempty"`
}

type reportItem struct {
	Confidential *bool `json:"confidential"`
	ProjectReportRow
	TargetProjectID int64 `json:"target_project_id"`
}

func (c *Client) reportPage(ctx context.Context, resource string, opts *reportOptions) ([]reportItem, http.Header, error) {
	failure := xerror.Unavailable(xerror.DataSource).Detail("GitLab report page could not be read")
	req, err := c.client.NewRequest(http.MethodGet, "projects/"+c.repo.ProjectPath+"/"+resource, opts, []gogitlab.RequestOptionFunc{gogitlab.WithContext(ctx)})
	if err != nil {
		return nil, nil, failure
	}
	// Use the guarded HTTP client directly. The SDK buffers error bodies and
	// parses Link before the caller can validate its shape.
	req.Header.Set("Authorization", "Bearer "+c.token)
	response, err := c.client.HTTPClient().Do(req.Request)
	if err != nil {
		var denied providercall.DispatchDeniedError
		if xerror.As(err, &denied) {
			return nil, nil, denied.Unwrap()
		}
		return nil, nil, failure
	}
	defer func() { _ = response.Body.Close() }()
	switch response.StatusCode {
	case http.StatusOK:
	case http.StatusUnauthorized:
		return nil, nil, xerror.InvalidCredentials()
	case http.StatusForbidden, http.StatusNotFound:
		return nil, nil, xerror.Forbidden(xerror.DataSource)
	case http.StatusTooManyRequests:
		return nil, nil, xerror.Unavailable(xerror.DataSource).WithPublicDetail("GitLab rate limit reached. Try again later.")
	default:
		return nil, nil, failure
	}
	if err := providercall.Check(ctx); err != nil {
		return nil, nil, err
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, 1<<20+1))
	var batch []reportItem
	if err != nil || len(body) > 1<<20 || json.Unmarshal(body, &batch) != nil || batch == nil || len(batch) > 100 {
		return nil, nil, failure
	}
	return batch, response.Header, nil
}

// Only accept the next page number. Never follow a provider-supplied URL.
func reportContinuation(h http.Header, page int64, size int) (bool, bool) {
	for _, key := range []string{"X-Page", "X-Next-Page", "X-Total-Pages", "X-Total"} {
		if len(h.Values(key)) > 1 {
			return false, false
		}
	}
	if current := h.Get("X-Page"); current != "" && current != strconv.FormatInt(page, 10) {
		return false, false
	}
	expected := strconv.FormatInt(page+1, 10)
	header := h.Get("X-Next-Page")
	if header != "" && header != expected {
		return false, false
	}
	linked := false
	for _, line := range h.Values("Link") {
		for raw := range strings.SplitSeq(line, ",") {
			target, relation, ok := strings.Cut(strings.TrimSpace(raw), ";")
			if !ok || !strings.HasPrefix(target, "<") || !strings.HasSuffix(target, ">") {
				return false, false
			}
			switch strings.TrimSpace(relation) {
			case `rel="prev"`, `rel="first"`, `rel="last"`:
				continue
			case `rel="next"`:
				u, err := url.Parse(target[1 : len(target)-1])
				if err != nil || linked || len(u.Query()["page"]) != 1 || u.Query().Get("page") != expected {
					return false, false
				}
				linked = true
			default:
				return false, false
			}
		}
	}
	if linked && len(h.Values("X-Next-Page")) != 0 && header == "" {
		return false, false
	}
	next := linked || header != ""
	if raw := h.Get("X-Total-Pages"); raw != "" {
		total, err := strconv.ParseInt(raw, 10, 64)
		if total == 0 && page == 1 && size == 0 && err == nil {
			return false, !next
		}
		if err != nil || total < page || (total > page) != next {
			return false, false
		}
	} else if !next && size == 100 && len(h.Values("X-Next-Page")) == 0 {
		return false, false
	}
	return next, !next || size > 0
}

package git

import (
	"context"
	"encoding/json"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider/gitlab"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

type gitLabReportKey struct{}

// WithGitLabReport binds the managed project verified for this read. Never
// derive it from a query or a generic Git remote.
func WithGitLabReport(ctx context.Context, saved ProviderRepository) context.Context {
	return context.WithValue(ctx, gitLabReportKey{}, saved)
}

type reportQuery struct {
	object       string
	from, before time.Time
}

// IsGitLabReport accepts a fixed report with no project or endpoint overrides.
func IsGitLabReport(raw json.RawMessage) bool {
	_, ok := parseReport(raw)
	return ok
}

func parseReport(raw json.RawMessage) (reportQuery, bool) {
	var fields map[string]string
	if json.Unmarshal(raw, &fields) != nil || fields["operation"] != "project_report" ||
		len(fields) != 4 && (len(fields) != 5 || fields["type"] != "git") {
		return reportQuery{}, false
	}
	object := fields["object_type"]
	from, err := time.Parse(time.RFC3339, fields["updated_from"])
	before, endErr := time.Parse(time.RFC3339, fields["updated_before"])
	return reportQuery{object, from, before}, (object == "issues" || object == "merge_requests") && err == nil && endErr == nil && !from.IsZero() && from.Before(before) && from.Nanosecond() == 0 && before.Nanosecond() == 0
}

func (c *Connector) projectReport(ctx context.Context, saved ProviderRepository, raw json.RawMessage, params map[string]types.TypedParam, limits types.ExecutionLimits) (*result.ExecutionResult, error) {
	start := time.Now()
	q, ok := parseReport(raw)
	if !ok || len(params) != 0 || limits.MaxResultRows < 0 || limits.MaxResponseBytes < 0 {
		return nil, xerror.SourceQueryInvalid().Detail("Use project_report with issues or merge_requests and increasing whole-second update bounds")
	}
	projectID, err := strconv.ParseInt(saved.ID, 10, 64)
	remote, parseErr := url.Parse(saved.WebURL)
	if err != nil || projectID <= 0 || strconv.FormatInt(projectID, 10) != saved.ID || parseErr != nil ||
		remote.Hostname() == "" || remote.User != nil || remote.RawQuery != "" || remote.Fragment != "" || remote.ForceQuery || remote.RawPath != "" ||
		!strings.Contains(saved.FullName, "/") || !strings.HasSuffix(remote.Path, "/"+saved.FullName) ||
		c.config.RepoURL != saved.WebURL+".git" || c.config.BasePath != "" || !limits.ReadOnly || sinkbinding.IsSinkExecution(ctx) ||
		c.creds.AuthType != AuthTypeHTTPS || c.creds.Username != "oauth2" || !providercall.HasCheck(ctx) {
		return nil, xerror.Forbidden(xerror.DataSource).Detail("GitLab reporting requires a verified read-only project")
	}
	for _, part := range strings.Split(strings.TrimPrefix(remote.Path, "/"), "/") {
		if part == "" || part == "." || part == ".." || strings.ContainsAny(part, "\\?#%") {
			return nil, xerror.Forbidden(xerror.DataSource).Detail("Invalid GitLab project path")
		}
	}
	remote.Path = strings.TrimSuffix(remote.Path, "/"+saved.FullName) + "/api/v4"
	cfg := gitprovider.Config{BaseURL: remote.String(), AllowPrivateHosts: c.config.AllowPrivateHosts}
	read := gitlab.ReadMergeRequests
	if q.object == "issues" {
		read = gitlab.ReadIssues
	}
	if limits.ConnectorTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, limits.ConnectorTimeout)
		defer cancel()
	}
	limit := 1000
	if limits.MaxResultRows > 0 {
		limit = min(limit, limits.MaxResultRows)
	}
	items, err := read(ctx, cfg, gitprovider.Credentials{Token: c.creds.Token}, projectID, q.from, q.before, limit)
	if err != nil {
		return nil, err
	}
	rows := make([]map[string]any, 0, len(items))
	for _, item := range items {
		rows = append(rows, map[string]any{"project_id": saved.ID, "iid": strconv.FormatInt(item.IID, 10), "state": item.State, "updated_at": item.UpdatedAt.UTC().Format(time.RFC3339Nano)})
	}
	out := &result.ObjectRowsResult{ObjectType: q.object, Operation: "project_report", Rows: rows, RowCount: len(rows), ColumnNames: []string{"project_id", "iid", "state", "updated_at"}}
	if limits.MaxResponseBytes > 0 {
		encoded, err := json.Marshal(out)
		if err != nil || int64(len(encoded)) > limits.MaxResponseBytes {
			return nil, xerror.ExecutionResponseSizeExceeded()
		}
	}
	return result.NewObjectRowsResult("gitlab", out, time.Since(start).Milliseconds(), nil), nil
}

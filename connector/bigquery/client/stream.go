package client

import (
	"context"
	"encoding/json"
	"reflect"
	"regexp"
	"time"

	bq "github.com/Braidplane/braidplane-core/pkg/connector/bigquery"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"google.golang.org/api/bigquery/v2"
)

// QueryPages consumes bounded pages from one query job without retaining prior pages.
func (c *Client) QueryPages(ctx context.Context, req QueryRequest, consume func(*QueryResult) error) (retErr error) {
	if req.MaxResultRows < 0 || consume == nil {
		return xerror.InvalidInput(xerror.Query).WithPublicDetail("BigQuery file queries require a nonnegative stream_max_rows quota and page consumer.")
	}
	timeout := req.Timeout
	if timeout <= 0 {
		timeout = c.client.Timeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	budget := effectiveMaxResponseBytes(req.MaxResponseBytes)
	guarded := providercall.HasCheck(ctx)
	dry := buildQueryPayload(req)
	dry.DryRun = true
	dry.MaxResults = 1
	checked, _, err := callSDK(ctx, 0, budget, func(ctx context.Context) (*bigquery.QueryResponse, error) {
		return c.api.Jobs.Query(req.ProjectID, dry).Context(ctx).Do()
	})
	if err != nil {
		return err
	}
	if checked.StatementType != "SELECT" || len(checked.Errors) > 0 {
		return xerror.InvalidInput(xerror.Query).WithPublicDetail("BigQuery file output requires one SELECT query; scripts and writes are not supported.")
	}
	payload := buildQueryPayload(req)
	payload.MaxResults = streamPageRows(req.MaxResultRows, 0)
	// timeoutMs only bounds the wait for results. Ask BigQuery to stop the
	// job itself within the remaining budget, including time spent on the dry run.
	deadline, _ := ctx.Deadline()
	payload.JobTimeoutMs = time.Until(deadline).Milliseconds()
	if err := ctx.Err(); err != nil {
		return err
	}
	if payload.JobTimeoutMs < 1 {
		return context.DeadlineExceeded
	}
	response, body, err := callSDK(ctx, 0, budget, func(ctx context.Context) (*bigquery.QueryResponse, error) {
		return c.api.Jobs.Query(req.ProjectID, payload).Context(ctx).Do()
	})
	if err != nil {
		return err
	}
	jobID, location := "", req.Location
	if guarded && !validGuardedJob(response.JobReference, req.ProjectID, req.Location) {
		return xerror.Unavailable(xerror.Query).Detail("BigQuery did not confirm the requested query job")
	}
	if response.JobReference != nil {
		jobID = response.JobReference.JobId
		location = firstNonEmpty(response.JobReference.Location, location)
	}
	defer func() {
		// jobs.cancel requires broader permission than a read-only export.
		if retErr == nil || jobID == "" || req.ReadOnly || c.scope != bq.FullScope {
			return
		}
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := providercall.Check(cleanupCtx); err != nil {
			return
		}
		_, _, _ = callSDK(cleanupCtx, 0, budget, func(ctx context.Context) (*bigquery.JobCancelResponse, error) {
			call := c.api.Jobs.Cancel(req.ProjectID, jobID)
			if location != "" {
				call.Location(location)
			}
			return call.Context(ctx).Do()
		})
	}()
	schema, err := fieldsFromResponse(body)
	if err != nil {
		return err
	}
	rows, token, complete := response.Rows, response.PageToken, response.JobComplete
	count := 0
	var completion guardedQueryCompletion
	checkJobStatus := len(response.Errors) > 0
	jobStatusChecked := false
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !guarded && len(response.Errors) > 0 {
			return xerror.SourceQueryInvalid().WithPublicDetail("BigQuery could not complete the SQL file query.")
		}
		if complete {
			if len(schema) == 0 {
				return xerror.Unavailable(xerror.Query).WithPublicDetail("BigQuery query results are missing their schema.")
			}
			page := &QueryResult{Schema: schema, Rows: []map[string]any{}}
			remaining := budget
			if err := appendProviderRows(page, rows, 0, &remaining); err != nil {
				return err
			}
			if req.MaxResultRows > 0 && len(page.Rows) > req.MaxResultRows-count {
				return xerror.ExecutionRowLimitExceeded().WithPublicDetail("execution_limits.stream_max_rows (or saved row_limit) exceeded.")
			}
			if guarded {
				if checkJobStatus && !jobStatusChecked {
					if _, err := c.checkGuardedQueryStatus(ctx, req, response.JobReference, budget); err != nil {
						return err
					}
					jobStatusChecked = true
				}
				if err := completion.checkPage(body, count, len(page.Rows), req.MaxResultRows, token); err != nil {
					return err
				}
				if err := providercall.Check(ctx); err != nil {
					return err
				}
			}
			if err := consume(page); err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			count += len(page.Rows)
			if token == "" {
				return providercall.Check(ctx)
			}
		}
		if jobID == "" {
			return xerror.Unavailable(xerror.Query).WithPublicDetail("BigQuery query results are missing their job identity.")
		}
		if guarded && !complete {
			timer := time.NewTimer(100 * time.Millisecond)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			}
		}
		next, nextBody, err := callSDK(ctx, 0, budget, func(ctx context.Context) (*bigquery.GetQueryResultsResponse, error) {
			call := c.api.Jobs.GetQueryResults(req.ProjectID, jobID).MaxResults(streamPageRows(req.MaxResultRows, count))
			if complete {
				call.PageToken(token)
			}
			if location != "" {
				call.Location(location)
			}
			return call.Context(ctx).Do()
		})
		if err != nil {
			return err
		}
		if guarded && (!validGuardedJob(next.JobReference, req.ProjectID, location) || next.JobReference.JobId != jobID || complete && !next.JobComplete) {
			return xerror.Unavailable(xerror.Query).Detail("BigQuery changed the query job during result retrieval")
		}
		if !guarded && len(next.Errors) > 0 {
			return xerror.SourceQueryInvalid().WithPublicDetail("BigQuery could not complete the SQL file query.")
		}
		checkJobStatus = checkJobStatus || len(next.Errors) > 0
		fields, err := fieldsFromResponse(nextBody)
		if err != nil {
			return err
		}
		if len(fields) > 0 {
			if len(schema) > 0 && !reflect.DeepEqual(schema, fields) {
				return xerror.InvalidInput(xerror.Query).WithPublicDetail("BigQuery result schema changed during streaming.")
			}
			schema = fields
		}
		rows, token, complete, body = next.Rows, next.PageToken, next.JobComplete, nextBody
	}
}

var guardedJobID = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

func validGuardedJob(job *bigquery.JobReference, project, location string) bool {
	return job != nil && job.ProjectId == project && len(job.JobId) <= 1024 && guardedJobID.MatchString(job.JobId) && matchingJobLocation(location, job.Location)
}

type guardedQueryCompletion struct {
	total *uint64
	seen  map[string]bool
}

func (c *guardedQueryCompletion) checkPage(body []byte, received, pageRows, limit int, token string) error {
	var reply struct {
		Total *uint64 `json:"totalRows,string"`
	}
	if err := json.Unmarshal(body, &reply); err != nil || reply.Total == nil || c.total != nil && *c.total != *reply.Total {
		return xerror.Unavailable(xerror.Query).Detail("BigQuery did not confirm a stable result count")
	}
	c.total = reply.Total
	if limit > 0 && *c.total > uint64(limit) {
		return xerror.ExecutionRowLimitExceeded()
	}
	// #nosec G115 -- Both counts come from bounded slice lengths and are nonnegative.
	after := uint64(received) + uint64(pageRows)
	if token == "" && after != *c.total || token != "" && (after >= *c.total || pageRows == 0 || c.seen[token]) {
		return xerror.Unavailable(xerror.Query).Detail("BigQuery returned an incomplete or repeated result page")
	}
	if token != "" {
		if c.seen == nil {
			c.seen = make(map[string]bool)
		}
		c.seen[token] = true
	}
	return nil
}

// Keep provider pages bounded even when the transfer has no row quota.
func streamPageRows(limit, count int) int64 {
	if limit == 0 {
		return 1000
	}
	return int64(min(999, max(0, limit-count)) + 1)
}

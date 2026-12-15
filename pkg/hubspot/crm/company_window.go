package crm

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// CompanyModifiedField is HubSpot's modification time for company records.
const CompanyModifiedField = "hs_lastmodifieddate"

// CompanyWindow reads [From, Before) at HubSpot's millisecond precision.
// MaxRows and MaxResponseBytes apply across the entire search.
type CompanyWindow struct {
	From, Before      time.Time
	Properties        []string
	PageSize, MaxRows int
	MaxResponseBytes  int64
}

type companyWindowPage struct {
	Total   *int `json:"total"`
	Results []struct {
		ID         string         `json:"id"`
		Archived   *bool          `json:"archived"`
		Properties map[string]any `json:"properties"`
	} `json:"results"`
	Paging struct {
		Next *struct {
			After string `json:"after"`
		} `json:"next"`
	} `json:"paging"`
}

// SearchCompanyWindow returns no records unless all pages agree on the total
// and contain distinct active companies modified inside the requested window.
func (c *Client) SearchCompanyWindow(ctx context.Context, w CompanyWindow) ([]Record, error) {
	if !w.From.Before(w.Before) || w.From.UTC().Year() < 1970 || w.Before.UTC().Year() > 9999 ||
		w.From.Nanosecond()%1e6 != 0 || w.Before.Nanosecond()%1e6 != 0 ||
		w.PageSize < 1 || w.PageSize > 200 || w.MaxRows < 0 || w.MaxResponseBytes < 0 {
		return nil, xerror.InvalidInput(xerror.Query).Detail("Supply an increasing company modification window in milliseconds and a page size from 1 to 200")
	}
	maxRows := w.MaxRows
	if maxRows == 0 || maxRows > 10000 {
		maxRows = 10000
	}
	// The response reader probes one byte beyond the limit.
	remaining := min(effectiveMaxResponseBytes(w.MaxResponseBytes), int64(math.MaxInt64-1))
	properties := slices.Clone(w.Properties)
	if !slices.Contains(properties, CompanyModifiedField) {
		properties = append(properties, CompanyModifiedField)
	}
	payload := map[string]any{
		"limit": w.PageSize, "properties": properties, "sorts": []string{"hs_object_id"},
		"filterGroups": buildFilterGroups([]FilterGroup{{Filters: []Filter{
			{PropertyName: CompanyModifiedField, Operator: "GTE", Value: strconv.FormatInt(w.From.UnixMilli(), 10)},
			{PropertyName: CompanyModifiedField, Operator: "LT", Value: strconv.FormatInt(w.Before.UnixMilli(), 10)},
		}}}),
	}
	total := -1
	records := []Record{}
	ids := map[string]bool{}
	cursors := map[string]bool{}
	invalid := xerror.Unavailable(xerror.DataSource).Detail("HubSpot returned an incomplete or inconsistent company search. Retry the same window.")
	for page := 0; page < 100; page++ {
		if remaining <= 0 {
			return nil, xerror.ExecutionResponseSizeExceeded()
		}
		body, err := json.Marshal(payload)
		if err != nil {
			return nil, xerror.Unexpected().With(err)
		}
		req, err := c.newRequest(ctx, http.MethodPost, "/crm/objects/"+supportedAPIVersion+"/companies/search", body)
		if err != nil {
			return nil, err
		}
		var response companyWindowPage
		status, raw, err := c.doJSONStatus(req, &response, remaining)
		if err != nil {
			return nil, err
		}
		remaining -= int64(len(raw))
		if status != http.StatusOK || response.Results == nil || response.Total == nil || *response.Total < 0 || len(response.Results) > w.PageSize {
			return nil, invalid
		}
		if total < 0 {
			total = *response.Total
		}
		if total != *response.Total || len(records)+len(response.Results) > total {
			return nil, invalid
		}
		if total > maxRows {
			return nil, xerror.ExecutionRowLimitExceeded().Detail("Narrow the HubSpot company search window")
		}
		for _, item := range response.Results {
			stamp, _ := item.Properties[CompanyModifiedField].(string)
			modified, err := time.Parse(time.RFC3339Nano, stamp)
			if err != nil || modified.Before(w.From) || !modified.Before(w.Before) ||
				item.Archived == nil || *item.Archived || !ValidRecordID(item.ID) || ids[item.ID] {
				return nil, invalid
			}
			ids[item.ID] = true
			records = append(records, Record{ID: item.ID, Properties: item.Properties})
		}
		next := response.Paging.Next
		if next == nil {
			if len(records) != total {
				return nil, invalid
			}
			return records, nil
		}
		if len(response.Results) == 0 || len(records) >= total || strings.TrimSpace(next.After) == "" || cursors[next.After] {
			return nil, invalid
		}
		cursors[next.After] = true
		payload["after"] = next.After
	}
	return nil, xerror.ExecutionRowLimitExceeded().Detail("HubSpot company search exceeded 100 pages. Narrow the window.")
}

package hubspot

import (
	"context"
	"encoding/json"
	"regexp"
	"time"

	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/hubspot/crm"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// CompanyChanges reads all active companies in a bounded modification window.
const CompanyChanges = "company_changes"

type companyWindowReader interface {
	SearchCompanyWindow(context.Context, crm.CompanyWindow) ([]crm.Record, error)
}

func (c *Connector) companyChanges(ctx context.Context, data json.RawMessage, properties []string, limits types.ExecutionLimits) (*crm.Page, error) {
	var fields map[string]json.RawMessage
	invalid := xerror.InvalidInput(xerror.Query).Detail("Use company_changes with companies, modified_from and modified_before at millisecond precision, optional properties and a limit from 1 to 200")
	if json.Unmarshal(data, &fields) != nil {
		return nil, invalid
	}
	for key := range fields {
		switch key {
		case "type", "operation", "object_type", "modified_from", "modified_before", "properties", "limit":
		default:
			return nil, invalid
		}
	}
	var input struct {
		From   string `json:"modified_from"`
		Before string `json:"modified_before"`
		Limit  int    `json:"limit"`
	}
	input.Limit = defaultPageLimit
	if json.Unmarshal(data, &input) != nil || input.Limit < 1 || input.Limit > 200 {
		return nil, invalid
	}
	from, ok := CompanyTime(input.From)
	before, valid := CompanyTime(input.Before)
	if !ok || !valid || !from.Before(before) {
		return nil, invalid
	}
	reader, ok := c.client.(companyWindowReader)
	if !ok {
		return nil, xerror.Unexpected().Detail("Missing HubSpot company search client")
	}
	rows, err := reader.SearchCompanyWindow(ctx, crm.CompanyWindow{From: from, Before: before, Properties: properties, PageSize: input.Limit, MaxRows: limits.MaxResultRows, MaxResponseBytes: effectiveHubSpotMaxResponseBytes(limits)})
	if err != nil {
		return nil, err
	}
	return &crm.Page{Records: rows}, nil
}

var companyTimestamp = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]{1,3})?(Z|[+-]([01][0-9]|2[0-3]):[0-5][0-9])$`)

// CompanyTime accepts nonnegative HubSpot timestamps at millisecond precision.
func CompanyTime(value string) (time.Time, bool) {
	t, err := time.Parse(time.RFC3339Nano, value)
	return t.UTC(), err == nil && t.Unix() >= 0 && t.UTC().Year() <= 9999 && companyTimestamp.MatchString(value)
}

package googleworkspace

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"

	"google.golang.org/api/googleapi"
	"google.golang.org/api/sheets/v4"

	workspace "github.com/Braidplane/braidplane-core/pkg/connector/googleworkspace"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/googleclient"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// ReadWorksheet uses the saved sheet ID without resolving a mutable title.
func (c *Client) ReadWorksheet(ctx context.Context, id string, worksheetID int, rect workspace.Rectangle, limits Limits) ([][]any, error) {
	if err := c.CheckAccess(false); err != nil {
		return nil, err
	}
	filter := worksheetFilter(worksheetID, rect)
	request := &sheets.BatchGetValuesByDataFilterRequest{
		DataFilters: []*sheets.DataFilter{filter}, MajorDimension: "ROWS", ValueRenderOption: "UNFORMATTED_VALUE", DateTimeRenderOption: "SERIAL_NUMBER",
	}
	response, err := read(ctx, limits, func(ctx context.Context) (*sheets.BatchGetValuesByDataFilterResponse, error) {
		return c.sheets.Spreadsheets.Values.BatchGetByDataFilter(id, request).Context(ctx).Do()
	})
	if err != nil {
		return nil, err
	}
	if response == nil || response.SpreadsheetId != id || len(response.ValueRanges) != 1 {
		return nil, xerror.ExecutionFailed().Detail("Google returned unexpected worksheet values")
	}
	matched := response.ValueRanges[0]
	if matched == nil || len(matched.DataFilters) != 1 || !matchesWorksheetFilter(matched.DataFilters[0], filter.GridRange) || matched.ValueRange == nil {
		return nil, xerror.ExecutionFailed().Detail("Google returned values outside the saved worksheet range")
	}
	values := matched.ValueRange
	if values.MajorDimension != "" && values.MajorDimension != "ROWS" {
		return nil, xerror.ExecutionFailed().Detail("Google returned worksheet values in an unexpected dimension")
	}
	if values.Range != "" {
		// Google can report the worksheet's new title. The grid filter binds its ID.
		coordinates := values.Range[strings.LastIndexByte(values.Range, '!')+1:]
		if !strings.Contains(coordinates, ":") {
			coordinates += ":" + coordinates
		}
		if returned, err := workspace.ParseRange(coordinates); err != nil || returned != rect {
			return nil, xerror.ExecutionFailed().Detail("Google returned values outside the saved worksheet range")
		}
	}
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	return values.Values, nil
}

// UpdateWorksheet binds a RAW update to the saved numeric worksheet ID.
func (c *Client) UpdateWorksheet(ctx context.Context, id string, worksheetID int, rect workspace.Rectangle, values [][]any, limits Limits) error {
	if err := c.CheckAccess(true); err != nil {
		return err
	}
	ctx, cancel := operationContext(ctx, limits)
	defer cancel()
	filter := worksheetFilter(worksheetID, rect)
	grid := filter.GridRange
	request := &sheets.BatchUpdateValuesByDataFilterRequest{ValueInputOption: "RAW", Data: []*sheets.DataFilterValueRange{{
		DataFilter: filter, MajorDimension: "ROWS", Values: values,
	}}}
	response, err := c.sheets.Spreadsheets.Values.BatchUpdateByDataFilter(id, request).Context(ctx).Do()
	if err != nil {
		googleclient.LogError(ctx, err)
		return guardedWorkspaceWriteError(err)
	}
	rows, cols := grid.EndRowIndex-grid.StartRowIndex, grid.EndColumnIndex-grid.StartColumnIndex
	if response == nil || response.SpreadsheetId != id || len(response.Responses) != 1 || response.TotalUpdatedSheets != 1 ||
		response.TotalUpdatedRows != rows || response.TotalUpdatedColumns != cols || response.TotalUpdatedCells != rows*cols {
		return writegate.ErrAcknowledgementUncertain
	}
	updated := response.Responses[0]
	if updated == nil || !matchesWorksheetFilter(updated.DataFilter, grid) || updated.UpdatedRows != rows ||
		updated.UpdatedColumns != cols || updated.UpdatedCells != rows*cols {
		return writegate.ErrAcknowledgementUncertain
	}
	if err := providercall.Check(ctx); err != nil {
		return writegate.ErrAcknowledgementUncertain.With(err)
	}
	return nil
}

func worksheetFilter(worksheetID int, rect workspace.Rectangle) *sheets.DataFilter {
	return &sheets.DataFilter{GridRange: &sheets.GridRange{
		SheetId: int64(worksheetID), StartRowIndex: int64(rect.StartRow - 1), EndRowIndex: int64(rect.EndRow),
		StartColumnIndex: int64(rect.StartColumn - 1), EndColumnIndex: int64(rect.EndColumn),
		ForceSendFields: []string{"SheetId", "StartRowIndex", "StartColumnIndex"},
	}}
}

func matchesWorksheetFilter(filter *sheets.DataFilter, expected *sheets.GridRange) bool {
	if filter == nil || filter.GridRange == nil || filter.A1Range != "" || filter.DeveloperMetadataLookup != nil {
		return false
	}
	grid := filter.GridRange
	return grid.SheetId == expected.SheetId && grid.StartRowIndex == expected.StartRowIndex && grid.EndRowIndex == expected.EndRowIndex &&
		grid.StartColumnIndex == expected.StartColumnIndex && grid.EndColumnIndex == expected.EndColumnIndex
}

func guardedWorkspaceWriteError(err error) error {
	var denied providercall.DispatchDeniedError
	if xerror.As(err, &denied) {
		return denied
	}
	var provider *googleapi.Error
	if xerror.As(err, &provider) && provider.Code >= 400 && provider.Code < 500 &&
		provider.Code != http.StatusRequestTimeout && provider.Code != http.StatusTooManyRequests {
		return googleclient.StatusError(provider.Code)
	}
	for _, rejection := range []error{xerror.InvalidCredentials(), xerror.Forbidden(xerror.DataSource), xerror.NotFound(xerror.DataSource), xerror.InvalidInput(xerror.DataSource), xerror.ExecutionRequestSizeExceeded()} {
		if xerror.Is(err, rejection) {
			return rejection
		}
	}
	var unsupported *json.UnsupportedTypeError
	var invalid *json.UnsupportedValueError
	if xerror.As(err, &unsupported) || xerror.As(err, &invalid) {
		return xerror.ValidationFailed().Detail("Google update values must be valid JSON")
	}
	return writegate.ErrAcknowledgementUncertain
}

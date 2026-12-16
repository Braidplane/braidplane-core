package stripe

import (
	"bytes"
	"context"
	"encoding/json"
	"time"

	sdk "github.com/stripe/stripe-go/v87"

	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// InvoiceChanges reads current invoice rows and explicit draft deletions.
const InvoiceChanges = "invoice_changes"

func (c *Connector) invoiceChanges(ctx context.Context, s statement, r resource, params map[string]types.TypedParam, maxRows int, budget int64) (*result.ObjectRowsResult, error) {
	bounds, err := s.Events.stripeRange(params)
	if err != nil {
		return nil, xerror.InvalidInput(xerror.Query).WithPublicDetail("Supply ordered whole-second timestamps for the Stripe event window.")
	}
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	if maxRows <= 0 {
		maxRows = s.pageCap * 100
	}
	changes, used, err := c.InvoiceEvents(ctx, time.Unix(bounds.GreaterThanOrEqual, 0), time.Unix(bounds.LesserThan, 0), s.pageCap, maxRows, budget)
	if err != nil {
		return nil, err
	}
	budget -= used
	out := &result.ObjectRowsResult{ObjectType: r.name, Operation: InvoiceChanges, Rows: make([]map[string]any, 0, len(changes))}
	fields := r.properties()
	for _, field := range fields {
		out.ColumnNames = append(out.ColumnNames, field.Name)
	}
	out.ColumnNames = append(out.ColumnNames, "deleted", "event_created")
	for _, change := range changes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		row := make(map[string]any, len(out.ColumnNames))
		if change.Deleted {
			for _, field := range fields {
				row[field.Name] = nil
			}
			row["id"], row["livemode"] = change.ID, c.live
		} else {
			if budget <= 0 {
				return nil, xerror.ExecutionResponseSizeExceeded()
			}
			var reply sdk.APIResource
			if err := c.get(ctx, r.path+"/"+change.ID, &sdk.Params{Context: ctx}, &reply, budget); err != nil {
				return nil, err
			}
			if reply.LastResponse == nil {
				return nil, xerror.ConnectionFailed(xerror.DataSource)
			}
			budget -= int64(len(reply.LastResponse.RawJSON))
			if err := c.currentInvoice(reply.LastResponse.RawJSON, change.ID, fields, row); err != nil {
				return nil, err
			}
		}
		row["deleted"] = change.Deleted
		row["event_created"] = time.Unix(change.EventCreated, 0).UTC().Format(time.RFC3339)
		out.Rows = append(out.Rows, row)
	}
	out.RowCount = len(out.Rows)
	return out, nil
}

// Missing invoices and malformed responses cannot establish a deletion.
func (c *Connector) currentInvoice(raw []byte, id string, fields []PropertySchema, row map[string]any) error {
	invalid := xerror.ConnectionFailed(xerror.DataSource).Detail("Stripe returned an incomplete or mismatched invoice")
	var object map[string]json.RawMessage
	if json.Unmarshal(raw, &object) != nil || string(object["object"]) != `"invoice"` || (object["deleted"] != nil && string(object["deleted"]) != "false") {
		return invalid
	}
	for _, field := range fields {
		value := object[field.Name]
		if len(value) == 0 {
			return invalid
		}
		if bytes.Equal(value, []byte("null")) {
			if field.Name != "customer" && field.Name != "status" {
				return invalid
			}
			row[field.Name] = nil
			continue
		}
		v, err := fieldValue(value, field.Type)
		if err != nil {
			return invalid
		}
		row[field.Name] = v
	}
	if row["id"] != id || row["livemode"] != c.live || row["currency"] == "" || row["status"] == "" {
		return invalid
	}
	return nil
}

// ValidateInvoiceEventStatement requires a complete read of the pinned event window.
func ValidateInvoiceEventStatement(raw json.RawMessage, params map[string]types.TypedParam, from, before time.Time) error {
	s, _, err := parseStatement(raw)
	invalid := xerror.SourceQueryInvalid().WithPublicDetail("Bind events.from and events.before to the runtime event window for invoice_changes.")
	if err != nil || s.Operation != InvoiceChanges || s.Events.From != "{{runtime.incremental.lower_bound.value}}" || s.Events.Before != "{{runtime.incremental.upper_bound.value}}" {
		return invalid
	}
	bounds, err := s.Events.stripeRange(params)
	if err != nil || bounds.GreaterThanOrEqual != from.Unix() || bounds.LesserThan != before.Unix() {
		return invalid
	}
	return nil
}

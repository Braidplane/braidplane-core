package stripe

import (
	"context"
	"slices"
	"time"

	sdk "github.com/stripe/stripe-go/v87"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// Upcoming invoices can lack an ID. Only request notifications about persisted invoices.
var invoiceEventTypes = []string{
	"invoice.created", "invoice.updated", "invoice.deleted", "invoice.finalized",
	"invoice.finalization_failed", "invoice.paid", "invoice.payment_succeeded",
	"invoice.payment_failed", "invoice.payment_action_required", "invoice.marked_uncollectible",
	"invoice.voided", "invoice.overpaid", "invoice.sent",
}

type invoiceEventPage struct {
	sdk.APIResource
	Object  string         `json:"object"`
	HasMore *bool          `json:"has_more"`
	Data    []invoiceEvent `json:"data"`
}

type invoiceEvent struct {
	ID      string `json:"id"`
	Object  string `json:"object"`
	Type    string `json:"type"`
	Created int64  `json:"created"`
	Live    *bool  `json:"livemode"`
	Account string `json:"account"`
	Data    struct {
		Object struct {
			ID     string `json:"id"`
			Object string `json:"object"`
			Live   *bool  `json:"livemode"`
		} `json:"object"`
	} `json:"data"`
}

// InvoiceChange identifies one invoice to refresh or a confirmed draft deletion.
// Never project a historical event payload as the current invoice.
type InvoiceChange struct {
	ID           string
	EventCreated int64
	Deleted      bool
}

// InvoiceEvents collects unique invoice IDs in [from,before) in first-seen order.
// The caller must charge the returned response bytes before retrieving invoices.
func (c *Connector) InvoiceEvents(ctx context.Context, from, before time.Time, maxPages, maxRows int, budget int64) ([]InvoiceChange, int64, error) {
	if from.Nanosecond() != 0 || before.Nanosecond() != 0 || !from.Before(before) || before.After(time.Now()) || maxPages < 1 || maxPages > maxInvoicePages || maxRows < 1 || budget <= 0 {
		return nil, 0, xerror.InvalidInput(xerror.Query).Detail("Use a bounded Stripe event window in whole seconds and positive execution limits")
	}
	budget = min(budget, int64(maxResponseBytes))
	var used int64
	changes := []InvoiceChange{}
	positions := map[string]int{}
	seen := map[string]bool{}
	args := &sdk.EventListParams{
		ListParams:   sdk.ListParams{Context: ctx, Limit: sdk.Int64(100)},
		CreatedRange: &sdk.RangeQueryParams{GreaterThanOrEqual: from.Unix(), LesserThan: before.Unix()},
		Types:        sdk.StringSlice(invoiceEventTypes),
	}
	invalid := xerror.ConnectionFailed(xerror.DataSource).Detail("Stripe returned an inconsistent invoice event page")
	for range maxPages {
		if from.Before(time.Now().Add(-30 * 24 * time.Hour)) {
			return nil, 0, xerror.SourceQueryInvalid().WithPublicDetail("This window starts outside Stripe's 30-day event history. Reconcile invoices and draft deletions before reseeding the checkpoint.")
		}
		if used >= budget {
			return nil, 0, xerror.ExecutionResponseSizeExceeded()
		}
		var page invoiceEventPage
		if err := c.get(ctx, "/v1/events", args, &page, budget-used); err != nil {
			return nil, 0, err
		}
		if page.LastResponse == nil || page.Object != "list" || page.HasMore == nil || page.Data == nil || len(page.Data) > 100 || (*page.HasMore && len(page.Data) == 0) {
			return nil, 0, invalid
		}
		used += int64(len(page.LastResponse.RawJSON))
		for _, event := range page.Data {
			if err := ctx.Err(); err != nil {
				return nil, 0, err
			}
			invoice := event.Data.Object
			if event.Object != "event" || event.Account != "" || event.Live == nil || *event.Live != c.live ||
				event.Created < from.Unix() || event.Created >= before.Unix() || !slices.Contains(invoiceEventTypes, event.Type) ||
				event.ID == "" || !validCursor(event.ID, resource{prefix: "evt_"}) || seen[event.ID] ||
				invoice.Object != "invoice" || invoice.ID == "" || !validCursor(invoice.ID, resource{prefix: "in_"}) || (invoice.Live != nil && *invoice.Live != c.live) {
				return nil, 0, invalid
			}
			seen[event.ID] = true
			i, exists := positions[invoice.ID]
			if !exists {
				if len(changes) >= maxRows {
					return nil, 0, xerror.ExecutionRowLimitExceeded()
				}
				i = len(changes)
				positions[invoice.ID] = i
				changes = append(changes, InvoiceChange{ID: invoice.ID})
			}
			changes[i].EventCreated = max(changes[i].EventCreated, event.Created)
			// A deleted draft cannot be restored. An older update on a later
			// page must not turn a deletion into a retrieval.
			if event.Type == "invoice.deleted" {
				changes[i].Deleted = true
			}
		}
		if !*page.HasMore {
			return changes, used, nil
		}
		args.StartingAfter = sdk.String(page.Data[len(page.Data)-1].ID)
	}
	return nil, 0, xerror.ExecutionRowLimitExceeded().Detail("Narrow the Stripe invoice event window or raise the page limit")
}

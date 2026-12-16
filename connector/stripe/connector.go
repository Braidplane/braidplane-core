package stripe

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"

	sdk "github.com/stripe/stripe-go/v87"

	"github.com/Braidplane/braidplane-core/connector/param"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

const (
	maxResponseBytes = 10 << 20
	maxInvoicePages  = 100
	requestTimeout   = 30 * time.Second
)

type Config struct {
	Mode string `json:"mode" validate:"required,oneof=test live"`
}
type Credentials struct {
	APIKey      string `json:"api_key,omitempty"`
	AccessToken string `json:"access_token,omitempty"`
	OAuthMode   string `json:"oauth_mode,omitempty"`
}

var (
	keyBody    = regexp.MustCompile(`^[a-zA-Z0-9_]+$`)
	cursorBody = regexp.MustCompile(`^[a-zA-Z0-9_]{1,255}$`)
)

func Validate(cfg *Config, creds Credentials) error {
	if cfg == nil || (cfg.Mode != "test" && cfg.Mode != "live") {
		return xerror.InvalidInput(xerror.DataSource).Detail("Stripe mode must be test or live")
	}
	if creds.AccessToken != "" || creds.OAuthMode != "" {
		if creds.APIKey != "" || creds.OAuthMode != cfg.Mode || strings.TrimSpace(creds.AccessToken) == "" ||
			strings.ContainsAny(creds.AccessToken, " \t\r\n") {
			return xerror.InvalidCredentials().Detail("Stripe OAuth grant must match the connection mode")
		}
		return nil
	}
	return ValidateRestrictedKey(cfg, creds)
}

// ValidateRestrictedKey checks customer-supplied credentials before storage or a draft test.
func ValidateRestrictedKey(cfg *Config, creds Credentials) error {
	if cfg == nil || (cfg.Mode != "test" && cfg.Mode != "live") || creds.AccessToken != "" || creds.OAuthMode != "" {
		return xerror.InvalidCredentials().Detail("Stripe requires a restricted API key matching the configured mode")
	}
	suffix, ok := strings.CutPrefix(creds.APIKey, "rk_"+cfg.Mode+"_")
	if !ok || !keyBody.MatchString(suffix) {
		return xerror.InvalidCredentials().Detail("Stripe requires a restricted API key matching the configured mode")
	}
	return nil
}

type Connector struct {
	apiURL    *string
	key       string
	live      bool
	transport http.RoundTripper
}

func New(_ context.Context, cfg Config, creds Credentials) (*Connector, error) {
	if err := Validate(&cfg, creds); err != nil {
		return nil, err
	}
	key := creds.APIKey
	if creds.AccessToken != "" {
		key = creds.AccessToken
	}
	apiURL, transport, err := apiEndpoint(key)
	if err != nil {
		return nil, err
	}
	return &Connector{apiURL: apiURL, key: key, live: cfg.Mode == "live", transport: transport}, nil
}

func (c *Connector) Close() error {
	(&http.Client{Transport: c.transport}).CloseIdleConnections()
	return nil
}

type statement struct {
	Type          string                `json:"type"`
	ObjectType    string                `json:"object_type"`
	Operation     string                `json:"operation"`
	StartingAfter string                `json:"starting_after"`
	Limit         *int                  `json:"limit"`
	MaxPages      json.RawMessage       `json:"max_pages"`
	Created       *invoiceCreatedWindow `json:"created"`
	Events        *invoiceCreatedWindow `json:"events"`
	pageCap       int
}

type invoiceCreatedWindow struct {
	From   string `json:"from"`
	Before string `json:"before"`
}

func parseStatement(raw json.RawMessage) (statement, resource, error) {
	var s statement
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	invalid := xerror.InvalidInput(xerror.Query).Detail("invalid Stripe list statement, object, cursor or limit")
	if dec.Decode(&s) != nil || dec.Decode(&struct{}{}) != io.EOF ||
		(s.Type != "" && s.Type != "stripe") || (s.Operation != "" && s.Operation != "list" && s.Operation != InvoiceChanges) ||
		(s.Limit != nil && (*s.Limit < 1 || *s.Limit > 100)) {
		return statement{}, resource{}, invalid
	}
	if s.Operation == InvoiceChanges {
		if s.ObjectType != "invoices" || s.Created != nil || s.StartingAfter != "" || s.Limit != nil || s.Events == nil || !s.Events.valid() || json.Unmarshal(s.MaxPages, &s.pageCap) != nil || s.pageCap < 1 || s.pageCap > maxInvoicePages {
			return statement{}, resource{}, xerror.InvalidInput(xerror.Query).WithPublicDetail("Use invoice_changes on invoices with events.from, events.before and max_pages from 1 to 100. Omit limit, starting_after and created.")
		}
	} else if s.Events != nil {
		return statement{}, resource{}, invalid
	}
	if s.Created != nil && (s.ObjectType != "invoices" || !s.Created.valid()) {
		return statement{}, resource{}, invalidInvoiceCreatedWindow()
	}
	if s.MaxPages != nil && s.Operation != InvoiceChanges {
		if json.Unmarshal(s.MaxPages, &s.pageCap) != nil || s.Created == nil || s.StartingAfter != "" || s.pageCap < 1 || s.pageCap > maxInvoicePages {
			return statement{}, resource{}, xerror.InvalidInput(xerror.Query).
				WithPublicDetail("Set max_pages to 1 through 100 for a fixed Stripe invoice window. Leave starting_after empty.")
		}
	}
	_, binding := param.ExactParamName(s.StartingAfter)
	for _, r := range resources {
		if r.name == s.ObjectType && (validCursor(s.StartingAfter, r) || binding) {
			return s, r, nil
		}
	}
	return statement{}, resource{}, invalid
}

func invalidInvoiceCreatedWindow() error {
	return xerror.InvalidInput(xerror.Query).WithPublicDetail(
		"Use two ordered, whole-second RFC 3339 timestamps or text parameters for an invoice creation window.",
	)
}

// InvoiceCreationTime parses an invoice creation bound without rounding fractional seconds.
func InvoiceCreationTime(value string) (time.Time, bool) {
	bound, err := time.Parse(time.RFC3339, value)
	if err != nil || bound.Unix() < 0 {
		return bound, false
	}
	if fraction := strings.IndexAny(value, ".,"); fraction >= 0 {
		remaining := strings.TrimLeft(value[fraction+1:], "0")
		return bound, strings.IndexAny(remaining, "Z+-") == 0
	}
	return bound, true
}

func (w invoiceCreatedWindow) valid() bool {
	from, fromOK := InvoiceCreationTime(w.From)
	before, beforeOK := InvoiceCreationTime(w.Before)
	_, fromParam := param.ExactParamName(w.From)
	_, beforeParam := param.ExactParamName(w.Before)
	return (fromOK || fromParam) && (beforeOK || beforeParam) &&
		(fromParam || beforeParam || from.Before(before))
}

func (w invoiceCreatedWindow) stripeRange(params map[string]types.TypedParam) (*sdk.RangeQueryParams, error) {
	bounds := [2]string{w.From, w.Before}
	for i, value := range bounds {
		if name, ok := param.ExactParamName(value); ok {
			bounds[i], _ = params[name].Value.(string)
		}
	}
	from, fromOK := InvoiceCreationTime(bounds[0])
	before, beforeOK := InvoiceCreationTime(bounds[1])
	if !fromOK || !beforeOK || !from.Before(before) {
		return nil, invalidInvoiceCreatedWindow()
	}
	return &sdk.RangeQueryParams{GreaterThanOrEqual: from.Unix(), LesserThan: before.Unix()}, nil
}

func validCursor(s string, r resource) bool {
	return s == "" || (strings.HasPrefix(s, r.prefix) && len(s) > len(r.prefix) && cursorBody.MatchString(s))
}

func IsReadStatement(raw json.RawMessage) bool {
	_, _, err := parseStatement(raw)
	return err == nil
}

// ValidateInvoiceBackfillStatement checks that a Stripe read drains exactly the pinned invoice range.
func ValidateInvoiceBackfillStatement(raw json.RawMessage, params map[string]types.TypedParam, lowerBound, upperBound string) error {
	s, _, err := parseStatement(raw)
	invalid := xerror.SourceQueryInvalid().WithPublicDetail("Set max_pages and use the backfill window bounds for created.from and created.before.")
	if err != nil || s.Created == nil || s.pageCap == 0 {
		return invalid
	}
	from, fromOK := InvoiceCreationTime(lowerBound)
	before, beforeOK := InvoiceCreationTime(upperBound)
	rangeParams, err := s.Created.stripeRange(params)
	if err != nil || !fromOK || !beforeOK || rangeParams.GreaterThanOrEqual != from.Unix() || rangeParams.LesserThan != before.Unix() {
		return invalid
	}
	return nil
}

func (c *Connector) TestConnection(ctx context.Context) error {
	_, err := c.list(ctx, resources[0], "", 1, maxResponseBytes, nil)
	return err
}

func (c *Connector) Execute(ctx context.Context, raw json.RawMessage, params map[string]types.TypedParam, limits ...types.ExecutionLimits) (*result.ExecutionResult, error) {
	start := time.Now()
	exec := types.ResolveExecutionLimits(limits...)
	for _, timeout := range []time.Duration{exec.ConnectorTimeout, exec.HTTPTimeout} {
		if timeout > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, timeout)
			defer cancel()
		}
	}
	s, r, err := parseStatement(raw)
	if err == nil {
		var rows *result.ObjectRowsResult
		rows, err = c.executeList(ctx, s, r, params, exec)
		if err == nil {
			out := result.NewObjectRowsResult("stripe", rows, time.Since(start).Milliseconds(), nil)
			if err = out.CheckResponseSize(exec.MaxResponseBytes); err == nil {
				return out, nil
			}
		}
	}
	empty := &result.ObjectRowsResult{Rows: []map[string]any{}, ObjectType: r.name, Operation: "list"}
	if s.Operation == InvoiceChanges {
		empty.Operation = InvoiceChanges
	}
	return result.NewObjectRowsResult("stripe", empty, time.Since(start).Milliseconds(), err), nil
}

func (c *Connector) executeList(ctx context.Context, s statement, r resource, params map[string]types.TypedParam, exec types.ExecutionLimits) (*result.ObjectRowsResult, error) {
	limit := 100
	if s.Limit != nil {
		limit = *s.Limit
	}
	if exec.MaxResultRows > 0 {
		limit = min(limit, exec.MaxResultRows)
	}
	budget := int64(maxResponseBytes)
	for _, b := range []int64{exec.HTTPMaxResponseBytes, exec.MaxResponseBytes} {
		if b > 0 {
			budget = min(budget, b)
		}
	}
	if s.Operation == InvoiceChanges {
		return c.invoiceChanges(ctx, s, r, params, exec.MaxResultRows, budget)
	}
	cursor := s.StartingAfter
	if name, binding := param.ExactParamName(cursor); binding {
		var ok bool
		cursor, ok = params[name].Value.(string)
		if !ok || !validCursor(cursor, r) {
			return nil, xerror.InvalidInput(xerror.Query).Detail("Stripe cursor binding requires an object ID or empty string")
		}
	}
	var created *sdk.RangeQueryParams
	if s.Created != nil {
		var err error
		created, err = s.Created.stripeRange(params)
		if err != nil {
			return nil, err
		}
	}
	if s.pageCap != 0 {
		return c.listInvoiceWindow(ctx, r, created, limit, s.pageCap, exec.MaxResultRows, budget)
	}
	page, err := c.list(ctx, r, cursor, limit, budget, created)
	if err != nil {
		return nil, err
	}
	return page.rows, nil
}

func (c *Connector) listInvoiceWindow(ctx context.Context, r resource, created *sdk.RangeQueryParams, pageSize, maxPages, maxRows int, budget int64) (*result.ObjectRowsResult, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	if maxRows <= 0 {
		maxRows = pageSize * maxPages
	}
	var rows *result.ObjectRowsResult
	seen := make(map[string]bool)
	cursor := ""
	for i := 0; i < maxPages; i++ {
		page, err := c.list(ctx, r, cursor, min(pageSize, maxRows-len(seen)), budget, created)
		if err != nil {
			return nil, err
		}
		for _, row := range page.rows.Rows {
			if row["currency"] == nil || row["currency"] == "" || row["amount_due"] == nil || row["amount_paid"] == nil || row["amount_remaining"] == nil {
				return nil, xerror.ConnectionFailed(xerror.DataSource).WithPublicDetail("Stripe returned an invoice without its currency or amounts. No rows were returned for this window.")
			}
			id := row["id"].(string) // list validates every object ID before returning a page.
			if seen[id] {
				return nil, xerror.ConnectionFailed(xerror.DataSource).WithPublicDetail("Stripe returned a duplicate invoice in the same window.")
			}
			seen[id] = true
		}
		if rows == nil {
			rows = page.rows
		} else {
			rows.Rows = append(rows.Rows, page.rows.Rows...)
			rows.RowCount = len(rows.Rows)
		}
		if !page.rows.HasMore {
			rows.HasMore, rows.NextCursor = false, nil
			return rows, nil
		}
		if i+1 == maxPages {
			break
		}
		cursor = *page.rows.NextCursor
		budget -= page.bytes
		if len(seen) == maxRows {
			return nil, xerror.ExecutionRowLimitExceeded().WithPublicDetail("The Stripe invoice window exceeds the row limit. Use a smaller window.")
		}
		if budget <= 0 {
			return nil, xerror.ExecutionResponseSizeExceeded().WithPublicDetail("The Stripe invoice window exceeds the response limit. Use a smaller window.")
		}
	}
	return nil, xerror.ExecutionFailed().WithPublicDetail("The Stripe invoice window has more pages than max_pages. Use a smaller window or raise max_pages.")
}

type boundedTransport struct {
	base     http.RoundTripper
	maxBytes int64
}

func (t boundedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		return nil, statusError(resp.StatusCode)
	}
	resp.Body = http.MaxBytesReader(nil, resp.Body, t.maxBytes)
	return resp, nil
}

func statusError(status int) error {
	switch status {
	case http.StatusUnauthorized:
		return xerror.InvalidCredentials()
	case http.StatusForbidden:
		return xerror.Forbidden(xerror.DataSource).Detail("Stripe credential lacks read permission")
	case http.StatusTooManyRequests:
		return xerror.Unavailable(xerror.DataSource).Detail("Stripe rate limit reached (429); retry later")
	default:
		return xerror.ConnectionFailed(xerror.DataSource).Detailf("Stripe returned HTTP %d", status)
	}
}

type listPage struct {
	sdk.APIResource
	Object  string                       `json:"object"`
	Data    []map[string]json.RawMessage `json:"data"`
	HasMore *bool                        `json:"has_more"`
}

type fetchedPage struct {
	rows  *result.ObjectRowsResult
	bytes int64
}

func (c *Connector) get(ctx context.Context, path string, args sdk.ParamsContainer, out sdk.LastResponseSetter, budget int64) error {
	if providercall.HasCheck(ctx) && c.apiURL != nil {
		return xerror.Forbidden(xerror.DataSource).Detail("guarded Stripe reads require the official Stripe API origin")
	}
	client := &http.Client{
		Transport:     providercall.HTTPTransport{Base: boundedTransport{c.transport, budget}},
		Timeout:       requestTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	backend := sdk.GetBackendWithConfig(sdk.APIBackend, &sdk.BackendConfig{
		URL:               c.apiURL,
		HTTPClient:        client,
		MaxNetworkRetries: sdk.Int64(0),
		EnableTelemetry:   sdk.Bool(false), // Workers serve multiple organizations.
		LeveledLogger:     &sdk.LeveledLogger{Level: sdk.LevelNull},
	})
	if err := backend.Call(http.MethodGet, path, c.key, args, out); err != nil {
		var denied providercall.DispatchDeniedError
		if xerror.As(err, &denied) {
			return denied
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var oversized *http.MaxBytesError
		if xerror.As(err, &oversized) {
			return xerror.ExecutionResponseSizeExceeded()
		}
		var safe *xerror.Error
		if xerror.As(err, &safe) {
			return safe
		}
		return xerror.ConnectionFailed(xerror.DataSource).Detail("Stripe list request failed")
	}
	return nil
}

func (c *Connector) list(ctx context.Context, r resource, cursor string, limit int, budget int64, created *sdk.RangeQueryParams) (*fetchedPage, error) {
	p := &sdk.ListParams{Context: ctx, Limit: sdk.Int64(int64(limit))}
	if cursor != "" {
		p.StartingAfter = sdk.String(cursor)
	}
	var args sdk.ParamsContainer = p
	if r.name == "subscriptions" {
		args = &sdk.SubscriptionListParams{ListParams: *p, Status: sdk.String("all")}
	}
	if created != nil {
		if created.GreaterThanOrEqual == 0 {
			// The SDK omits zero-valued range fields.
			p.Filters.AddFilter("created", "gte", "0")
		}
		args = &sdk.InvoiceListParams{ListParams: *p, CreatedRange: created}
	}
	var page listPage
	if err := c.get(ctx, r.path, args, &page, budget); err != nil {
		return nil, err
	}
	invalidPage := xerror.ConnectionFailed(xerror.DataSource).Detail("Stripe returned an invalid list page")
	if page.LastResponse == nil || page.Object != "list" || page.Data == nil || page.HasMore == nil || (*page.HasMore && len(page.Data) == 0) {
		return nil, invalidPage
	}
	if len(page.Data) > limit {
		return nil, xerror.ExecutionRowLimitExceeded()
	}
	rows := &result.ObjectRowsResult{ObjectType: r.name, Operation: "list", Rows: make([]map[string]any, 0, len(page.Data)), HasMore: *page.HasMore}
	fields := r.properties()
	for _, f := range fields {
		rows.ColumnNames = append(rows.ColumnNames, f.Name)
	}
	for _, rec := range page.Data {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		row := make(map[string]any, len(fields))
		for _, f := range fields {
			raw := rec[f.Name]
			if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
				row[f.Name] = nil
				continue
			}
			value, err := fieldValue(raw, f.Type)
			if err != nil {
				return nil, invalidPage
			}
			row[f.Name] = value
		}
		id, ok := row["id"].(string)
		if !ok || id == "" || !validCursor(id, r) || row["livemode"] != c.live {
			return nil, invalidPage
		}
		if created != nil {
			stamp, ok := row["created"].(int64)
			if !ok || stamp < created.GreaterThanOrEqual || stamp >= created.LesserThan {
				return nil, invalidPage
			}
		}
		rows.Rows = append(rows.Rows, row)
		if rows.HasMore && len(rows.Rows) == len(page.Data) {
			rows.NextCursor = &id
		}
	}
	rows.RowCount = len(rows.Rows)
	return &fetchedPage{rows: rows, bytes: int64(len(page.LastResponse.RawJSON))}, nil
}

func fieldValue(raw json.RawMessage, kind string) (any, error) {
	switch kind {
	case "integer":
		var v int64
		err := json.Unmarshal(raw, &v)
		return v, err
	case "boolean":
		var v bool
		err := json.Unmarshal(raw, &v)
		return v, err
	default:
		var v string
		err := json.Unmarshal(raw, &v)
		return v, err
	}
}

package http

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"strings"

	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

var searchField = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}$`)

func searchPageError(status int) error {
	err := invalidPagination(fmt.Sprintf("POST search returned status %d. Each page must return 200 OK.", status))
	switch {
	case status == http.StatusUnauthorized:
		return err.With(xerror.InvalidCredentials())
	case status == http.StatusForbidden:
		return err.With(xerror.Forbidden(xerror.DataSource))
	case status == http.StatusTooManyRequests || status >= 500:
		return err.With(xerror.HTTPPageUnavailable())
	default:
		return err.With(xerror.HTTPPageIncomplete())
	}
}

// A provider's search contract does not confer POST permission. In particular,
// a caller cannot opt into this mode on a read-only or delegated connection.
func validateSearch(ctx context.Context, q httpQueryData, operation map[string]json.RawMessage, limits types.ExecutionLimits) error {
	if q.Method != http.MethodPost || limits.ReadOnly || providercall.HasCheck(ctx) || sinkbinding.IsSinkExecution(ctx) {
		return invalidPagination("A POST search requires an ordinary source with POST permission.")
	}
	if len(q.Path) < 2 || q.Path[0] != '/' || q.Path[1] == '/' || strings.ContainsAny(q.Path, "?#{}") {
		return invalidPagination("Use a fixed POST search path starting with a single slash.")
	}
	if operation["acknowledgement"] != nil || operation["write_retry"] != nil {
		return invalidPagination("A POST search cannot use write acknowledgement or retry settings.")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(operation["pagination"], &fields); err != nil || len(fields) != 5 || !searchField.MatchString(q.Pagination.SearchCursorField) || q.Pagination.NextCursorPath == "" {
		return invalidPagination("Use search_cursor_field, next_cursor_path, records_path, max_pages and timeout_seconds for a POST search.")
	}
	body, ok := q.Body.(map[string]any)
	if _, present := body[q.Pagination.SearchCursorField]; !ok || present {
		return invalidPagination("Use a JSON object and omit the search cursor field from the initial body.")
	}
	return nil
}

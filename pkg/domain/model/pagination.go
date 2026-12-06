package model

import (
	"encoding/base64"
	"strings"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

const (
	defaultListLimit = 20
	maxListLimit     = 100

	ListOrderAsc  = "asc"
	ListOrderDesc = "desc"

	ListDirectionNext = "next"
	ListDirectionPrev = "prev"

	ListSortCreatedAt   = "created_at"
	ListSortUpdatedAt   = "updated_at"
	ListSortName        = "name"
	ListSortEmail       = "email"
	ListSortOrder       = "sort_order"
	ListSortExecutedAt  = "executed_at"
	ListSortOccurredAt  = "occurred_at"
	ListSortExpiresAt   = "expires_at"
	ListSortScheduledAt = "scheduled_at"
	ListSortLastSeenAt  = "last_seen_at"
)

// ListRequest is a shared pagination request type used by all list operations.
type ListRequest struct {
	Limit     int    // Maximum number of items to return
	Cursor    string // Opaque boundary from the corresponding response cursor
	SortBy    string // Sort field (endpoint-specific enum values)
	Order     string // Sort order: "asc" or "desc"
	Direction string // Page direction: "next" or "prev"
	Status    string // Optional endpoint-specific status filter
}

// ListResponse is a shared paginated response type used by all list operations.
type ListResponse[T any] struct {
	Items      []T     // Array of items in this page
	HasMore    bool    // Whether there is a next page in the requested sort order
	NextCursor *string // Cursor for fetching the next page (nil if no more results)
	PrevCursor *string // Cursor for fetching the previous page (nil if not available)
}

func NormalizeListRequest(req ListRequest, defaultSort string) ListRequest {
	normalized := req

	if normalized.Limit <= 0 {
		normalized.Limit = defaultListLimit
	}
	if normalized.Limit > maxListLimit {
		normalized.Limit = maxListLimit
	}
	if normalized.SortBy == "" {
		normalized.SortBy = defaultSort
	}
	if normalized.Order == "" {
		normalized.Order = ListOrderDesc
	}
	if normalized.Order != ListOrderAsc && normalized.Order != ListOrderDesc {
		normalized.Order = ListOrderDesc
	}
	if normalized.Direction == "" {
		normalized.Direction = ListDirectionNext
	}
	if normalized.Direction != ListDirectionNext && normalized.Direction != ListDirectionPrev {
		normalized.Direction = ListDirectionNext
	}

	return normalized
}

func ReverseOrder(order string) string {
	if order == ListOrderAsc {
		return ListOrderDesc
	}
	return ListOrderAsc
}

func ReverseInPlace[T any](items []T) {
	for left, right := 0, len(items)-1; left < right; left, right = left+1, right-1 {
		items[left], items[right] = items[right], items[left]
	}
}

func PrepareListQuery(req ListRequest, defaultSort string) (ListRequest, ListRequest) {
	normalized := NormalizeListRequest(req, defaultSort)
	queryReq := normalized
	if normalized.Direction == ListDirectionPrev {
		queryReq.Order = ReverseOrder(normalized.Order)
	}
	queryReq.Limit = normalized.Limit + 1

	return normalized, queryReq
}

// FinalizePage trims the overfetch and restores display order. The flag reports overflow in the query direction.
func FinalizePage[T any](items []T, normalized ListRequest) ([]T, bool) {
	overflow := len(items) > normalized.Limit
	if overflow {
		items = items[:normalized.Limit]
	}
	if normalized.Direction == ListDirectionPrev {
		ReverseInPlace(items)
	}

	return items, overflow
}

func BuildBoundaryCursors[T any](
	items []T,
	normalized ListRequest,
	overflow bool,
	cursorParts func(item T, sortBy string) (value, slug string),
) (*string, *string) {
	return PageCursors(items, normalized, overflow, func(item T) *string {
		return EncodeCursor(cursorParts(item, normalized.SortBy))
	})
}

// PageCursors returns the boundary cursors in display order.
func PageCursors[T any](items []T, req ListRequest, overflow bool, encode func(T) *string) (*string, *string) {
	if len(items) == 0 {
		return nil, nil
	}
	hasNext, hasPrev := overflow, req.Cursor != ""
	if req.Direction == ListDirectionPrev {
		hasNext, hasPrev = hasPrev, hasNext
	}
	var next, prev *string
	if hasNext {
		next = encode(items[len(items)-1])
	}
	if hasPrev {
		prev = encode(items[0])
	}
	return next, prev
}

func EncodeCursor(value, slug string) *string {
	encoded := value + "_" + slug
	return &encoded
}

// DecodeScopedCursor validates a collection's cursor and returns its keyset boundary.
func DecodeScopedCursor(cursor, scope string) (string, error) {
	if cursor == "" {
		return "", nil
	}
	decoded, err := base64.RawURLEncoding.DecodeString(cursor)
	encodedScope, boundary, ok := strings.Cut(string(decoded), "\n")
	if err != nil || !ok || encodedScope != scope || boundary == "" {
		return "", xerror.InvalidInput(xerror.Cursor).Detail("cursor does not match this collection")
	}
	return boundary, nil
}

func EncodeScopedCursor(boundary *string, scope string) *string {
	if boundary == nil {
		return nil
	}
	cursor := base64.RawURLEncoding.EncodeToString([]byte(scope + "\n" + *boundary))
	return &cursor
}

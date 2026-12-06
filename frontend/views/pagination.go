package views

import (
	"context"
	"net/url"
)

func pageLink(cursor, href string) string {
	if cursor == "" {
		return ""
	}
	return href
}

func listPageHref(href, cursorKey, directionKey, cursor, direction string) string {
	if cursor == "" {
		return ""
	}
	parsed, err := url.Parse(href)
	if err != nil {
		return ""
	}
	values := parsed.Query()
	values.Set(cursorKey, cursor)
	values.Set(directionKey, direction)
	parsed.RawQuery = values.Encode()
	return parsed.String()
}

func memberListPageBase(ctx context.Context, organization string, invitations bool) string {
	current := entityPageURL(ctx).Query()
	params := url.Values{}
	keys := []string{"invitation_cursor", "invitation_direction"}
	if invitations {
		keys = []string{"cursor", "direction"}
		if current.Get("cursor") == "" && current.Get("invitation_cursor") != "" && current.Get("invitation_direction") == "" {
			keys = []string{"cursor"}
		}
	} else if current.Get("cursor") == "" && current.Get("invitation_cursor") != "" && current.Get("invitation_direction") == "" {
		params.Set("invitation_direction", current.Get("direction"))
	}
	for _, key := range keys {
		if value := current.Get(key); value != "" {
			params.Set(key, value)
		}
	}
	return (&url.URL{Path: "/organizations/" + organization + "/members", RawQuery: params.Encode()}).String()
}

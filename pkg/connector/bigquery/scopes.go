// Package bigquery defines the grant contract shared by consent and execution.
package bigquery

const (
	ReadOnlyScope = "https://www.googleapis.com/auth/bigquery.readonly"
	FullScope     = "https://www.googleapis.com/auth/bigquery"
)

// GrantScope returns the single BigQuery permission in a verified-account
// grant. A missing, mixed or unrelated permission is never a usable grant.
func GrantScope(scopes []string) string {
	var data string
	var openID, email bool
	for _, scope := range scopes {
		switch scope {
		case "openid":
			openID = true
		case "email", "https://www.googleapis.com/auth/userinfo.email":
			email = true
		case ReadOnlyScope, FullScope:
			if data != "" && data != scope {
				return ""
			}
			data = scope
		default:
			return ""
		}
	}
	if !openID || !email {
		return ""
	}
	return data
}

// AllowsMode keeps existing full grants usable for reads until the user reconnects.
func AllowsMode(scopes []string, readOnly bool) bool {
	scope := GrantScope(scopes)
	return scope == FullScope || readOnly && scope == ReadOnlyScope
}

// Package gitlabreport defines the fixed project report accepted by GitLab.
package gitlabreport

import (
	"encoding/json"
	"time"
)

type Query struct {
	Object       string
	From, Before time.Time
}

func Parse(raw json.RawMessage) (Query, bool) {
	var fields map[string]string
	if json.Unmarshal(raw, &fields) != nil || fields["operation"] != "project_report" ||
		len(fields) != 4 && (len(fields) != 5 || fields["type"] != "git") {
		return Query{}, false
	}
	object := fields["object_type"]
	from, err := time.Parse(time.RFC3339, fields["updated_from"])
	before, endErr := time.Parse(time.RFC3339, fields["updated_before"])
	return Query{object, from, before}, (object == "issues" || object == "merge_requests") && err == nil && endErr == nil && !from.IsZero() && from.Before(before) && from.UTC().Format(time.RFC3339) == fields["updated_from"] &&
		before.UTC().Format(time.RFC3339) == fields["updated_before"]
}

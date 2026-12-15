package snowflake

import (
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// Only this unconditional shape guarantees one reported action per input row.
// The key is quoted because the materialized input preserves column case.
const identifier = `[A-Za-z_][A-Za-z0-9_]{0,254}`

var (
	mergeColumn = regexp.MustCompile("^" + identifier + "$")
	mergeShape  = regexp.MustCompile(`(?i)^MERGE\s+INTO\s+` + identifier + `(?:\.` + identifier + `){0,2}\s+AS\s+dst\s+USING\s*\(\s*SELECT\s+\*\s+FROM\s+input\s*\)\s+AS\s+src\s+ON\s+dst\."(` + identifier + `)"\s*=\s*src\."(` + identifier + `)"\s+WHEN\s+MATCHED\s+THEN\s+UPDATE\s+ALL\s+BY\s+NAME\s+WHEN\s+NOT\s+MATCHED\s+THEN\s+INSERT\s+ALL\s+BY\s+NAME\s*;?$`)
)

// IsPipelineMerge identifies a statement that requires upstream input.
func IsPipelineMerge(stmt string) bool { return mergeKey(stmt) != "" }

func mergeKey(stmt string) string {
	match := mergeShape.FindStringSubmatch(strings.TrimSpace(stmt))
	if match == nil || match[1] != match[2] {
		return ""
	}
	return match[1]
}

func validateMergeRows(key string, columns []string, rows []map[string]any) error {
	invalid := xerror.InvalidInput(xerror.Query).WithPublicDetail("Snowflake MERGE needs complete text rows with distinct column names and a unique, nonblank text key.")
	names := make(map[string]bool, len(columns))
	for _, name := range columns {
		if !mergeColumn.MatchString(name) || names[name] {
			return invalid
		}
		names[name] = true
	}
	if !names[key] || len(rows) == 0 {
		return invalid
	}
	seen := make(map[string]bool, len(rows))
	for _, row := range rows {
		if len(row) != len(names) {
			return invalid
		}
		for name, v := range row {
			text, ok := v.(string)
			if !names[name] || !ok || !utf8.ValidString(text) {
				return invalid
			}
		}
		value, _ := row[key].(string)
		if strings.TrimSpace(value) == "" || seen[value] {
			return invalid
		}
		seen[value] = true
	}
	return nil
}

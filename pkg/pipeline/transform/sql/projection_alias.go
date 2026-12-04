package sql

import (
	"regexp"
	"strings"

	"github.com/pingcap/tidb/pkg/parser/tidb"
)

const jsonIndexShorthand = `->\s*\[\s*(\d+)\s*\]`

var (
	jsonIndexShorthandPattern = regexp.MustCompile(jsonIndexShorthand)
	transformSQLTextPattern   = regexp.MustCompile("`(?:``|[^`])*`" +
		`|'(?:''|\\(?s:.)|[^'\\])*'|"(?:""|\\(?s:.)|[^"\\])*"` +
		`|/\*!(?:[0-9]{5})?|/\*T!(?:\[[a-zA-Z0-9_$\x{80}-\x{10ffff}]+(?:,[a-zA-Z0-9_$\x{80}-\x{10ffff}]+)*\])?|/\*|\*/` +
		`|#[^\n]*|--(?:[ \t\v\f\r][^\n]*|\n|$)|` + jsonIndexShorthand)
)

func normalizeTransformSQLShorthand(sql string) string {
	if !jsonIndexShorthandPattern.MatchString(sql) {
		return sql
	}
	// Translate source ->[0] without rewriting quoted names or literals.
	var normalized strings.Builder
	end := 0
	walkTransformSQLText(sql, func(start, stop int) {
		token := sql[start:stop]
		if strings.HasPrefix(token, "->") {
			normalized.WriteString(sql[end:start])
			normalized.WriteString(jsonIndexShorthandPattern.ReplaceAllString(token, `-> '$[$1]'`))
			end = stop
		}
	})
	if end == 0 {
		return sql
	}
	normalized.WriteString(sql[end:])
	return normalized.String()
}

// TiDB retains the field text but stores the same alias AST for quoted and
// bare names. The last non-comment token of an aliased field is its alias.
func projectionAliasIsQuoted(text string) bool {
	quoted := false
	end := 0
	walkTransformSQLText(text, func(start, stop int) {
		if strings.TrimSpace(text[end:start]) != "" {
			quoted = false
		}
		end = stop
		switch text[start] {
		case '`', '\'', '"':
			quoted = true
		}
	})
	return quoted && strings.TrimSpace(text[end:]) == ""
}

// Match quotes and comments as whole spans. MySQL and TiDB executable comments
// can contain SQL expressions with their own quoted tokens or ordinary comments.
func walkTransformSQLText(text string, visit func(start, end int)) {
	inExecutableComment := false
	for offset := 0; offset < len(text); {
		span := transformSQLTextPattern.FindStringIndex(text[offset:])
		if span == nil {
			return
		}
		start, end := offset+span[0], offset+span[1]
		token := text[start:end]
		switch {
		case executableSQLCommentStart(token):
			inExecutableComment = true
		case strings.HasPrefix(token, "/*"):
			closeOffset := strings.Index(text[start+2:], "*/")
			if closeOffset < 0 {
				end = len(text)
			} else {
				end = start + closeOffset + len("/**/")
			}
		case token == "*/":
			if !inExecutableComment {
				offset = end
				continue
			}
			inExecutableComment = false
		}
		visit(start, end)
		offset = end
	}
}

func executableSQLCommentStart(token string) bool {
	if strings.HasPrefix(token, "/*!") {
		return true
	}
	features, ok := strings.CutPrefix(token, "/*T!")
	return ok && (features == "" || tidb.CanParseFeature(strings.Split(features[1:len(features)-1], ",")...))
}

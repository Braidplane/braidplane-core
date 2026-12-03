package sql

import (
	"strings"

	"github.com/pingcap/tidb/pkg/parser/ast"
)

func transformColumnReferenceName(columnName *ast.ColumnName) string {
	if columnName == nil {
		return ""
	}
	if columnName.Table.L != "" {
		return columnName.Table.L + "." + columnName.Name.O
	}
	return columnName.Name.O
}

// Keep qualified keys distinct from literal column names containing dots.
func runtimeColumnKey(qualifier, name string) string {
	if qualifier == "" {
		if strings.ContainsRune(name, '\x00') {
			return "\x00" + name
		}
		return name
	}
	return qualifier + "\x00" + name
}

// columnMatch lets an exact spelling win over any case-insensitive matches.
// More than one match at the winning priority is ambiguous.
type columnMatch struct {
	key       string
	found     bool
	exact     bool
	ambiguous bool
}

func (m *columnMatch) add(reference, name, key string) {
	exact := reference == name
	if !exact && (m.exact || !strings.EqualFold(reference, name)) {
		return
	}
	if m.found && m.exact == exact {
		m.ambiguous = true
		return
	}
	*m = columnMatch{key: key, found: true, exact: exact}
}

func (m columnMatch) result() (key string, found, ambiguous bool) {
	if m.ambiguous {
		return "", false, true
	}
	return m.key, m.found, false
}

func resolveColumnKey[V any](fields map[string]V, reference string) (key string, found, ambiguous bool) {
	if _, ok := fields[reference]; ok {
		return reference, true, false
	}
	var match columnMatch
	for name := range fields {
		match.add(reference, name, name)
	}
	return match.result()
}

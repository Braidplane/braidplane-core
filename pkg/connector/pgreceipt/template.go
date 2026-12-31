// Package pgreceipt owns the fixed PostgreSQL templates shared by the compiler and adapter.
package pgreceipt

import (
	"regexp"
	"strings"

	"github.com/Braidplane/braidplane-core/pkg/model"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

var (
	ErrInvalid = xerror.New(xerror.KindInvalidInput, "POSTGRES_RECEIPT_INVALID", "invalid PostgreSQL receipt contract or retained input")
	identifier = regexp.MustCompile("^[a-z_][a-z0-9_]{0,62}$")
)

type Column struct {
	Name string
	Type model.ContractFieldType
}

type Template struct {
	Schema, Table, Revision string
	Fields                  []Column
}

// Statement accepts no authored SQL fragments.
func (t Template) Statement() (string, error) {
	schema, table, fields := t.Schema, t.Table, t.Fields
	if !identifier.MatchString(schema) || !identifier.MatchString(table) || len(fields) == 0 {
		return "", ErrInvalid
	}
	var columns, types []string
	seen := map[string]bool{}

	for _, f := range fields {
		if !identifier.MatchString(f.Name) || seen[f.Name] {
			return "", ErrInvalid
		}
		seen[f.Name] = true
		var typ string
		switch f.Type {
		case model.ContractFieldTypeValueString:
			typ = "text"
		case model.ContractFieldTypeValueBoolean:
			typ = "boolean"
		case model.ContractFieldTypeValueInteger:
			typ = "bigint"
		case model.ContractFieldTypeValueDecimal:
			typ = "numeric"
		default:
			return "", ErrInvalid
		}
		name := `"` + f.Name + `"`
		columns = append(columns, name)
		types = append(types, name+" "+typ)
	}
	names := strings.Join(columns, ", ")
	projection, group := names, ""
	switch t.Revision {
	case "insert_v1":
	case "grouped_sum_v1":
		n := len(columns) - 1
		if n < 1 || fields[n].Type != model.ContractFieldTypeValueDecimal {
			return "", ErrInvalid
		}
		keys := strings.Join(columns[:n], ", ")
		projection = keys + ", pg_catalog.sum(" + columns[n] + ")"
		group = " GROUP BY " + keys
	default:
		return "", ErrInvalid
	}
	return `INSERT INTO "` + schema + `"."` + table + `" (` + names + ") SELECT " + projection + " FROM pg_catalog.jsonb_to_recordset($1::jsonb) AS src(" + strings.Join(types, ", ") + ")" + group, nil
}

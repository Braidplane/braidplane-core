// Package resultcapture defines the bounded write shared by the runner and PostgreSQL.
package resultcapture

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

const MaxDays = 90

var (
	identifier = regexp.MustCompile("^[a-z][a-z0-9_]{0,62}$")
	ErrInvalid = xerror.ValidationFailed().Detail("invalid reporting projection or incomplete write evidence")
)

type Policy struct {
	Set      string            `json:"set"`
	Days     int               `json:"days"`
	MaxRows  int               `json:"max_rows"`
	MaxBytes int               `json:"max_bytes"`
	Outputs  map[string]Output `json:"outputs"`
}
type Output struct {
	Table, Key, Grain string
	Columns           []Column
}
type Column struct {
	Name, Type, Unit string
	Nullable         bool
}

func (p Policy) Validate() error {
	if !identifier.MatchString(p.Set) || p.Days < 1 || p.Days > MaxDays || p.MaxRows < 1 || p.MaxRows > 500 || p.MaxBytes < 1 || p.MaxBytes > 512*1024 || len(p.Outputs) == 0 || len(p.Outputs) > p.MaxRows {
		return ErrInvalid
	}
	for step, o := range p.Outputs {
		if step == "" || !identifier.MatchString(o.Table) || o.Table == "braidplane_result_receipts" || o.Grain == "" || len(o.Columns) > 100 {
			return ErrInvalid
		}
		seen := map[string]bool{}
		keyed := false
		for _, c := range o.Columns {
			if !identifier.MatchString(c.Name) || seen[c.Name] || c.Unit == "" || (c.Type != "text" && c.Type != "bigint" && c.Type != "boolean") {
				return ErrInvalid
			}
			seen[c.Name] = true
			if c.Name == o.Key && !c.Nullable && c.Type != "boolean" {
				keyed = true
			}
		}
		if !keyed || len(seen) < 2 {
			return ErrInvalid
		}
	}
	return nil
}

// Statement is the only supported authored mapping. Grouping belongs upstream.
func (o Output) Statement() string {
	var names, updates []string
	for _, c := range o.Columns {
		names = append(names, c.Name)
		if c.Name != o.Key {
			updates = append(updates, c.Name+" = EXCLUDED."+c.Name)
		}
	}
	cols := strings.Join(names, ", ")
	return "INSERT INTO public." + o.Table + " (" + cols + ") SELECT " + cols + " FROM input WHERE true ON CONFLICT (" + o.Key + ") DO UPDATE SET " + strings.Join(updates, ", ") + " RETURNING " + cols
}

func Digest(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

func normalize(c Column, v any) (any, bool) {
	if v == nil {
		return nil, c.Nullable
	}
	switch c.Type {
	case "text":
		s, ok := v.(string)
		return s, ok && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
	case "boolean":
		b, ok := v.(bool)
		return b, ok
	case "bigint":
		switch n := v.(type) {
		case int:
			return int64(n), true
		case int32:
			return int64(n), true
		case int64:
			return n, true
		case json.Number:
			i, err := n.Int64()
			return i, err == nil
		case float64:
			return int64(n), math.Abs(n) < 1<<53 && math.Trunc(n) == n
		}
	}
	return nil, false
}

// Canonical compares keyed sets independently of RETURNING order.
func (o Output) Canonical(rows []map[string]any) ([]byte, error) {
	if len(rows) == 0 || len(rows) > 500 {
		return nil, ErrInvalid
	}
	keys := make([]string, 0, len(rows))
	byKey := map[string]map[string]any{}
	for _, row := range rows {
		if len(row) != len(o.Columns) {
			return nil, ErrInvalid
		}
		clean := map[string]any{}
		for _, c := range o.Columns {
			v, exists := row[c.Name]
			n, ok := normalize(c, v)
			if !exists || !ok {
				return nil, ErrInvalid
			}
			clean[c.Name] = n
		}
		key := fmt.Sprint(clean[o.Key])
		if byKey[key] != nil {
			return nil, ErrInvalid
		}
		keys = append(keys, key)
		byKey[key] = clean
	}
	sort.Strings(keys)
	ordered := make([]map[string]any, 0, len(keys))
	for _, k := range keys {
		ordered = append(ordered, byKey[k])
	}
	b, err := json.Marshal(ordered)
	if err != nil || len(b) > 512*1024 {
		return nil, ErrInvalid
	}
	return b, nil
}

type Write struct {
	Project, Environment, Pipeline, Attempt, Step, Source string
	Output                                                Output
	Key, Digest                                           string
	Payload                                               []byte
	Count                                                 int
	ReconcileOnly                                         bool
	Confirmed                                             bool                        `json:"-"`
	Reused                                                bool                        `json:"-"`
	Check                                                 func(context.Context) error `json:"-"`
}
type key struct{}

func WithWrite(ctx context.Context, w *Write) context.Context {
	return context.WithValue(ctx, key{}, w)
}
func From(ctx context.Context) *Write { w, _ := ctx.Value(key{}).(*Write); return w }

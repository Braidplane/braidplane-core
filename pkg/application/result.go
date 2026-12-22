package application

import (
	"encoding/json"
	"reflect"
	"time"
	"unicode/utf8"
)

// ParseResultSet is the explicit opt-in declaration for a producer.
// Every listed output is required. Absence of the declaration disables capture.
func ParseResultSet(name string, data []byte) (ResultSet, error) {
	if len(data) > MaxBytes {
		return ResultSet{}, problem("result_set", "limit")
	}
	obj, ok := parse(name, data)
	b, err := json.Marshal(obj)
	var set ResultSet
	if !ok || err != nil || !strict(b, &set) || !set.Valid() {
		return ResultSet{}, problem("result_set", "invalid")
	}
	return set, nil
}

func (s ResultSet) Valid() bool {
	if !id(s.Slug) || !id(s.Revision) || s.MaxRows < 1 || s.MaxRows > 500 || s.MaxBytes < 1 || s.MaxBytes > 512<<10 || len(s.Outputs) == 0 {
		return false
	}
	seen := map[string]bool{}
	for _, o := range s.Outputs {
		if !id(o.Slug) || seen[o.Slug] || !validShape(o.Grain, o.Keys, o.Fields) {
			return false
		}
		seen[o.Slug] = true
	}
	return true
}

// Compatible requires exact ordered projections, including units and nullability.
func (s ResultSet) Compatible(d Dataset) bool {
	c := d.Capture
	if !s.Valid() || c == nil || s.Slug != c.SetRef || s.Revision != c.Revision {
		return false
	}
	for _, o := range s.Outputs {
		if o.Slug == c.OutputRef {
			return reflect.DeepEqual(o, Output{Slug: c.OutputRef, Grain: d.Grain, Keys: d.Keys, Fields: d.Fields})
		}
	}
	return false
}

type Rows []map[string]any

func (s ResultSet) CheckResults(results map[string]Rows) error {
	if !s.Valid() || len(results) != len(s.Outputs) {
		return problem("outputs", "mismatch")
	}
	remaining, size := s.MaxRows, s.MaxBytes
	for i, o := range s.Outputs {
		rows := results[o.Slug]
		remaining -= len(rows)
		if len(rows) == 0 || remaining < 0 {
			return problem(index("outputs", i), "missing_or_over_limit")
		}
		n, err := checkRows(o.Fields, o.Keys, rows, size)
		if err != nil {
			return err
		}
		size -= n
	}
	return nil
}

// CheckRows checks the complete live projection before release.
func (d Dataset) CheckRows(rows Rows) error {
	if !validShape(d.Grain, d.Keys, d.Fields) || len(rows) > 1000 {
		return problem("rows", "invalid_or_over_limit")
	}
	_, err := checkRows(d.Fields, d.Keys, rows, 1<<20)
	return err
}

func checkRows(fields []Field, keys []string, rows Rows, limit int) (int, error) {
	seen := map[string]bool{}
	for _, row := range rows {
		if len(row) != len(fields) {
			return 0, problem("fields", "mismatch")
		}
		for j, f := range fields {
			value, ok := row[f.Slug]
			if !ok || !matches(f, value) {
				return 0, problem(index("fields", j), "mismatch")
			}
		}
		key := make([]any, len(keys))
		for j, k := range keys {
			key[j] = row[k]
		}
		b, err := json.Marshal(key)
		if err != nil || seen[string(b)] {
			return 0, problem("keys", "ambiguous")
		}
		seen[string(b)] = true
	}
	b, err := json.Marshal(rows)
	if err != nil || len(b) > limit {
		return 0, problem("rows", "over_limit")
	}
	return len(b), nil
}

func matches(f Field, v any) bool {
	if v == nil {
		return *f.Nullable
	}
	switch x := v.(type) {
	case int64:
		return f.Type == "integer"
	case bool:
		return f.Type == "boolean"
	case string:
		if f.Type == "date" {
			_, err := time.Parse(time.DateOnly, x)
			return err == nil
		}
		return f.Type == "string" && utf8.ValidString(x)
	}
	return false
}

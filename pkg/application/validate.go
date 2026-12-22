package application

import (
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/slug"
)

var (
	credential = regexp.MustCompile(`(?i)^(sk[-_]|ghp_|github_pat_|AKIA|xox[baprs]-)`)
	identifier = regexp.MustCompile("^[a-z][a-z0-9_-]{0,99}$")
	currency   = regexp.MustCompile("^[A-Z]{3}$")
	unsafeText = regexp.MustCompile(`(?i)[<>{};$\x00-\x1f=()\x60]|://|--|/\*|\b(select|insert|delete|update|drop|alter|with .+ as|script|javascript|password|secret|token|bearer|api[_ -]?key|private key)\b|\b(sk[-_]|ghp_|github_pat_|AKIA|xox[baprs]-)|[a-z0-9_]{32}`)
)

func id(s string) bool        { return identifier.MatchString(s) && !credential.MatchString(s) }
func validSlug(s string) bool { _, err := slug.New(s); return err == nil && !credential.MatchString(s) }
func label(s string) bool {
	return len(s) <= 512 && strings.TrimSpace(s) != "" && !unsafeText.MatchString(s)
}

func unique(keys []string) bool {
	seen := map[string]bool{}
	for _, k := range keys {
		if !id(k) || seen[k] {
			return false
		}
		seen[k] = true
	}
	return true
}

func fieldsOf(fields []Field) map[string]Field {
	out := map[string]Field{}
	for _, f := range fields {
		out[f.Slug] = f
	}
	return out
}

func validField(f Field) bool {
	if !id(f.Slug) || f.Nullable == nil {
		return false
	}
	switch f.Type {
	case "integer":
		return (currency.MatchString(f.Unit) && f.Scale >= 0 && f.Scale <= 6) || (id(f.Unit) && f.Scale == 0)
	case "string", "date", "boolean":
		return f.Unit == "" && f.Scale == 0
	}
	return false
}

func validShape(grain string, keys []string, fields []Field) bool {
	if !id(grain) || len(keys) == 0 || !unique(keys) {
		return false
	}
	lookup := fieldsOf(fields)
	if len(lookup) != len(fields) {
		return false
	}
	for _, f := range fields {
		if !validField(f) {
			return false
		}
	}
	for _, k := range keys {
		if f := lookup[k]; f.Nullable == nil || *f.Nullable {
			return false
		}
	}
	return true
}

func validInput(in Input) bool {
	if !id(in.Slug) {
		return false
	}
	if in.Type == "category" {
		return in.Timezone == "" && len(in.Choices) > 0 && unique(in.Choices)
	}
	if len(in.Choices) > 0 {
		return false
	}
	if in.Type == "date" {
		_, err := time.LoadLocation(in.Timezone)
		return in.Timezone != "" && in.Timezone != "Local" && err == nil
	}
	return in.Timezone == "" && slices.Contains([]string{"integer", "string", "attempt", "boolean"}, in.Type)
}

// ValidPolicyRef checks a nonempty policy reference in a capture definition.
func ValidPolicyRef(ref string) bool { return id(ref) }

func origin(d Dataset) bool {
	if q := d.Query; q != nil {
		return d.Kind == "query" && d.Capture == nil && validSlug(q.DataSourceRef) && q.OperationType == "sql" && validSlug(q.OperationRef) && id(q.Revision)
	}
	c := d.Capture
	return d.Kind == "capture" && c != nil && validSlug(c.PipelineRef) && id(c.SetRef) && id(c.OutputRef) && id(c.Revision) && (c.PolicyRef == "" || ValidPolicyRef(c.PolicyRef))
}

func predicate(p *Predicate, f Field) bool {
	if p == nil || p.Field != f.Slug || !id(p.Field) {
		return false
	}
	if p.Operator != "eq" && p.Operator != "ne" && (f.Type != "integer" || p.Operator != "gt" && p.Operator != "lt") {
		return false
	}
	switch f.Type {
	case "integer":
		_, err := strconv.ParseInt(p.Value, 10, 64)
		return err == nil
	case "boolean":
		return p.Value == "true" || p.Value == "false"
	case "string":
		return id(p.Value)
	case "date":
		_, err := time.Parse(time.DateOnly, p.Value)
		return err == nil
	}
	return false
}

func metricOK(m Metric, d Dataset) bool {
	fields := fieldsOf(d.Fields)
	f, ok := fields[m.Field]
	if !ok || !slices.Equal(m.ContributionKeys, d.Keys) || !unique(m.GroupBy) {
		return false
	}
	for _, k := range m.GroupBy {
		if fields[k].Slug == "" {
			return false
		}
	}
	if m.Kind != "conditional_count" && m.Condition != nil {
		return false
	}
	switch m.Kind {
	case "field", "sum":
		return f.Type == "integer" && m.Unit == f.Unit && m.Scale == f.Scale && m.Missing == "null" && (m.Kind != "field" || slices.Equal(m.GroupBy, d.Keys))
	case "count", "distinct_count", "conditional_count":
		return m.Unit == "count" && m.Scale == 0 && m.Missing == "zero" && (m.Kind != "conditional_count" || m.Condition != nil && predicate(m.Condition, fields[m.Condition.Field]))
	}
	return false
}

type validation struct {
	errors   []DiagnosticError
	edges    []Dependency
	datasets map[string]Dataset
	metrics  map[string]Metric
	used     map[string]bool
	filters  map[string]bool
}

func (v *validation) bad(component, field, code string) {
	if !id(component) {
		component = ""
	}
	v.errors = append(v.errors, DiagnosticError{Component: component, Field: field, Code: code})
}

func (v *validation) edge(a, b, kind string) {
	v.edges = append(v.edges, Dependency{Consumer: a, Uses: b, Relation: kind})
}

// Validate returns ordered dependencies and publication blockers. It performs no business reads.
func Validate(d Definition) ([]Dependency, []DiagnosticError) {
	v := validation{datasets: map[string]Dataset{}, metrics: map[string]Metric{}, used: map[string]bool{}, filters: map[string]bool{}}
	if d.APIVersion != "v1" {
		v.bad("", "api_version", "unsupported")
	}
	if !validSlug(d.Metadata.Slug) || !label(d.Metadata.Name) {
		v.bad("", "metadata", "invalid")
	}
	for i, ds := range d.Datasets {
		prefix := index("datasets", i)
		if !id(ds.Slug) || v.datasets[ds.Slug].Slug != "" {
			v.bad("", prefix+".slug", "invalid_or_duplicate")
		}
		v.datasets[ds.Slug] = ds
		if !origin(ds) {
			v.bad("", prefix+".kind", "invalid_origin")
		}
		if !validShape(ds.Grain, ds.Keys, ds.Fields) {
			v.bad("", prefix+".fields", "invalid_shape")
		}
		if i > 0 && !sameSet(d.Datasets[0].Capture, ds.Capture) {
			v.bad("", prefix+".capture", "incompatible")
		}
		attempts := []string{}
		seen := map[string]bool{}
		for j, in := range ds.Inputs {
			if seen[in.Slug] || !validInput(in) {
				v.bad("", prefix+"."+index("inputs", j), "invalid_or_duplicate")
			}
			seen[in.Slug] = true
			if in.Type == "attempt" {
				attempts = append(attempts, in.Slug)
			}
		}
		if c := ds.Capture; c != nil {
			if c.From == "" && c.To == "" && len(attempts) == 1 {
				continue
			}
			if c.From == c.To || !slices.Equal(attempts, []string{c.From, c.To}) {
				v.bad("", prefix+".capture.from", "invalid_pair")
			}
		} else if len(attempts) > 0 {
			v.bad("", prefix+".inputs", "unexpected_attempt")
		}
	}
	for i, m := range d.Metrics {
		prefix := index("metrics", i)
		if !id(m.Slug) || v.metrics[m.Slug].Slug != "" {
			v.bad("", prefix+".slug", "invalid_or_duplicate")
		}
		v.metrics[m.Slug] = m
		if !metricOK(m, v.datasets[m.DatasetRef]) {
			v.bad("", prefix+".field", "incompatible_metric")
		}
		node := "metrics." + m.Slug
		base := "datasets." + m.DatasetRef + "."
		v.edge(node, base+m.Field, "uses")
		for _, key := range m.GroupBy {
			v.edge(node, base+key, "groups")
		}
		for _, key := range m.ContributionKeys {
			v.edge(node, base+key, "contributes")
		}
		if m.Condition != nil {
			v.edge(node, base+m.Condition.Field, "condition")
		}
	}
	if len(d.Pages) != 1 {
		v.bad("", "pages", "expected_one")
	} else {
		v.page(d.Pages[0])
	}
	for i, ds := range d.Datasets {
		if !v.used[ds.Slug] {
			v.bad("", index("datasets", i), "unused")
		}
		for j, in := range ds.Inputs {
			if !v.filters[ds.Slug+"."+in.Slug] {
				v.bad("", index("datasets", i)+"."+index("inputs", j), "missing_filter")
			}
		}
	}
	return v.edges, v.errors
}

func sameSet(a, b *Capture) bool {
	return a != nil && b != nil && a.PipelineRef == b.PipelineRef && a.SetRef == b.SetRef && a.Revision == b.Revision && a.From == b.From && a.To == b.To
}

func (d Document) Diagnostics() []DiagnosticError {
	_, issues := Validate(d.Definition)
	for i, e := range issues {
		owner := d.Manifest
		if file := d.Owners[strings.SplitN(e.Field, ".", 2)[0]]; file != "" {
			owner = file
		}
		issues[i].File = owner
	}
	return issues
}

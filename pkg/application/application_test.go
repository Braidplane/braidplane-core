package application

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"strings"
	"testing"
)

//go:embed testdata/vending.yaml
var vending []byte

//go:embed testdata/settlement.yaml
var settlement []byte

const manifestName = "application.yaml"

func fixture(t *testing.T, b []byte) Document {
	t.Helper()
	d, err := Open(Snapshot{manifestName: {Data: b}}, manifestName)
	if err != nil {
		t.Fatal(err)
	}
	if issues := d.Diagnostics(); len(issues) > 0 {
		t.Fatal(issues)
	}
	return d
}

func encoded(t *testing.T, v any) File {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return File{Data: b}
}

func TestTemplates(t *testing.T) {
	for _, b := range [][]byte{vending, settlement} {
		base := fixture(t, b)
		def := base.Definition
		split := Snapshot{
			manifestName:      {Data: []byte("api_version: v1\nmetadata: {slug: " + def.Metadata.Slug + ", name: " + def.Metadata.Name + "}\ndatasets: [{file: datasets.json}]\nmetrics: [{file: metrics.yml}]\npages: [{file: pages/main.json}]\n")},
			"datasets.json":   encoded(t, map[string]any{"datasets": def.Datasets}),
			"metrics.yml":     encoded(t, map[string]any{"metrics": def.Metrics}),
			"pages/main.json": encoded(t, def.Pages[0]),
		}
		for _, tree := range []Snapshot{split, {manifestName: {Data: b}}, {"application.json": encoded(t, def)}} {
			name := manifestName
			if len(tree["application.json"].Data) > 0 {
				name = "application.json"
			}
			doc, err := Open(tree, name)
			if err != nil || doc.Digest != base.Digest || len(doc.Dependencies) == 0 {
				t.Fatal(err, doc.Digest)
			}
			out, err := doc.Files(doc.Definition)
			if err != nil {
				t.Fatal(err)
			}
			for k, f := range tree {
				if !bytes.Equal(f.Data, out[k].Data) {
					t.Fatal(k)
				}
			}
			edit := doc.Definition
			edit.Pages[0].Components[0].Label = "Changed"
			out, err = doc.Files(edit)
			if err != nil {
				t.Fatal(err)
			}
			for k, f := range tree {
				if (k == doc.Owners["pages[0]"]) == bytes.Equal(f.Data, out[k].Data) {
					t.Fatal("unexpected edit", k)
				}
			}
			changed, err := Open(out, name)
			if err != nil || changed.Digest == base.Digest || len(changed.Diagnostics()) != 0 {
				t.Fatal(err)
			}
		}
	}
}

func TestDiscovery(t *testing.T) {
	p := "applications/finance/sales/application.yml"
	tree := Snapshot{p: {Data: vending}, "applications/unrelated": {Data: []byte("ignored")}}
	docs, err := Discover(tree, "", "pipelines", "contracts")
	if err != nil || len(docs) != 1 {
		t.Fatal(err)
	}
	if _, err = Discover(tree, "", "applications/other"); err == nil {
		t.Fatal("overlap")
	}
	for _, other := range []string{"applications/application.json", "applications/finance/sales/application.yaml", "applications/second/application.yml", "applications/finance/sales/pages/application.yaml"} {
		tree[other] = File{Data: vending}
		if _, err = Discover(tree, ""); err == nil {
			t.Fatal(other)
		}
		delete(tree, other)
	}
	for _, ref := range []string{"../outside", "/root", "./here", "https://example.com", "missing.yaml", "linked.yaml", "nested.yaml", "dir/file.yaml", "file.yaml}, {file: file.yaml", "file.yaml}, {slug: bad"} {
		files := Snapshot{manifestName: {Data: []byte("api_version: v1\ndatasets: [{file: " + ref + "}]")}, "linked.yaml": {Link: true}, "dir": {Link: true}, "dir/file.yaml": {Data: []byte("datasets: [{}]")}, "nested.yaml": {Data: []byte("datasets: [{file: more.yaml}]")}, "file.yaml": {Data: []byte("datasets: [{}]")}}
		if _, err = Open(files, manifestName); err == nil {
			t.Fatal(ref)
		}
	}
	for _, bad := range []string{"api_version: v2", "api_version: v1\nsql: hidden", "api_version: v1\napi_version: v1", "api_version: v1\n---\n{}", "api_version: &v v1", "api_version: v1" + strings.Repeat(" ", MaxBytes)} {
		if _, err = Open(Snapshot{manifestName: {Data: []byte(bad)}}, manifestName); err == nil || strings.Contains(err.Error(), "hidden") {
			t.Fatal(err)
		}
	}
}

func TestPublication(t *testing.T) {
	for _, tc := range []struct {
		source           []byte
		old, replacement string
	}{
		{vending, "Daily revenue", "SELECT * FROM hidden"},
		{vending, "Daily revenue", "<script>"},
		{vending, "Daily revenue", "password=hidden"},
		{vending, "Daily revenue", "price * quantity()"},
		{vending, "input_ref: station", "input_ref: absent"},
		{vending, "row: 4", "row: 1"},
		{vending, "width: 12", "width: 13"},
		{vending, "slug: bars", "slug: intro"},
		{vending, "source: bars", "source: detail"},
		{vending, "category: product", "category: revenue"},
		{vending, "field: revenue, format: currency", "field: product, format: currency"},
		{settlement, "to: current", "to: baseline"},
		{settlement, "nullable: false", "nullable: true"},
		{settlement, "keys: [line]", "keys: [unknown]"},
		{settlement, "unit: EUR", "unit: USD"},
		{settlement, "metric_ref: matched", "metric_ref: unknown"},
	} {
		b := bytes.Replace(tc.source, []byte(tc.old), []byte(tc.replacement), 1)
		d, err := Open(Snapshot{manifestName: {Data: b}}, manifestName)
		if err != nil {
			t.Fatal(err)
		}
		issues := d.Diagnostics()
		if len(issues) == 0 || issues[0].File != manifestName || strings.Contains(issues[0].Error(), "hidden") {
			t.Fatal(tc.old, issues)
		}
	}
	d := fixture(t, vending).Definition
	for _, kind := range []string{"count", "distinct_count", "conditional_count"} {
		m := &d.Metrics[0]
		m.Kind = kind
		m.Unit = "count"
		m.Scale = 0
		m.Missing = "zero"
		if kind == "conditional_count" {
			m.Condition = &Predicate{Field: "product", Operator: "eq", Value: "tea"}
		}
		d.Pages[0].Components[2].Metric.Format = "number"
		if _, issues := Validate(d); len(issues) > 0 {
			t.Fatal(issues)
		}
	}
	d.Metrics[0].Condition.Value = "bad expression"
	if _, issues := Validate(d); len(issues) == 0 {
		t.Fatal("invalid predicate")
	}
}

func TestResults(t *testing.T) {
	d := fixture(t, settlement).Definition.Datasets[0]
	set := ResultSet{Slug: "review", Revision: "r1", MaxRows: 2, MaxBytes: 512, Outputs: []Output{{Slug: "lines", Fields: d.Fields, Grain: d.Grain, Keys: d.Keys}}}
	s, err := ParseResultSet("set.json", encoded(t, set).Data)
	if err != nil || !s.Compatible(d) {
		t.Fatal(err)
	}
	rows := Rows{{"line": "a", "difference": nil}, {"line": "b", "difference": int64(-100)}}
	results := map[string]Rows{"lines": rows}
	if err = s.CheckResults(results); err != nil {
		t.Fatal(err)
	}
	s.Revision = "r2"
	if s.Compatible(d) {
		t.Fatal("revision")
	}
	s.MaxBytes = 1
	if s.CheckResults(results) == nil {
		t.Fatal("size")
	}
	if set.CheckResults(nil) == nil {
		t.Fatal("missing")
	}
	for _, row := range []map[string]any{{"line": "a", "difference": nil}, {"line": nil, "difference": nil}, {"line": "b", "difference": 1.2}, {"line": "c"}, {"line": "c", "difference": nil, "extra": true}} {
		rows[1] = row
		if d.CheckRows(rows) == nil {
			t.Fatal("invalid shape")
		}
	}
}

func TestDraftAndStaticPage(t *testing.T) {
	doc := fixture(t, vending)
	d := doc.Definition
	p := &d.Pages[0]
	p.Components = p.Components[:1]
	p.Layout = p.Layout[:1]
	p.Interactions = nil
	d.Metrics = nil
	if _, err := doc.Files(d); err == nil {
		t.Fatal("unused read")
	}
	d.Datasets = nil
	if _, err := doc.Files(d); err != nil {
		t.Fatal(err)
	}
	p.Components[0].Text.Body = "Bearer hidden"
	if _, err := doc.Files(d); err == nil {
		t.Fatal("credential")
	}
}

func TestSplitDiagnostic(t *testing.T) {
	tree := Snapshot{manifestName: {Data: []byte("api_version: v1\nmetadata: {slug: demo, name: Demo}\npages: [{file: page.yaml}]")}, "page.yaml": {Data: []byte("metadata: {slug: main, name: Main}\ncomponents: [{slug: hero, label: Title, kind: text, text: {body: '<em>hidden</em>'}}]\nlayout: [{component_ref: hero, column: 0, row: 0, width: 1, height: 1}]")}}
	doc, err := Open(tree, manifestName)
	if err != nil {
		t.Fatal(err)
	}
	issues := doc.Diagnostics()
	if len(issues) != 1 || issues[0].Component != "hero" || issues[0].File != "page.yaml" || issues[0].Field != "pages[0].components[0].text.body" {
		t.Fatal(issues)
	}
}

func TestIncompleteConditionalCount(t *testing.T) {
	d := fixture(t, vending).Definition
	m := &d.Metrics[0]
	m.Kind = "conditional_count"
	m.Unit = "count"
	m.Missing = "zero"
	m.Scale = 0
	d.Pages[0].Components[2].Metric.Format = "number"
	doc, err := Open(Snapshot{"application.json": encoded(t, d)}, "application.json")
	if err != nil {
		t.Fatal(err)
	}
	if issues := doc.Diagnostics(); len(issues) != 1 || issues[0].Code != "incompatible_metric" {
		t.Fatal(issues)
	}
}

func TestSingleObservation(t *testing.T) {
	d := fixture(t, vending).Definition
	second := d.Datasets[0]
	second.Slug = "other"
	second.Inputs = nil
	d.Datasets = append(d.Datasets, second)
	d.Pages[0].Components[4].Table.DatasetRef = "other"
	d.Pages[0].Interactions = nil
	if _, issues := Validate(d); len(issues) != 1 || issues[0].Code != "incompatible" {
		t.Fatal(issues)
	}
	set := ResultSet{Slug: "daily", Revision: "r1", MaxRows: 2, MaxBytes: 512, Outputs: []Output{{Slug: "lines", Fields: second.Fields, Grain: second.Grain, Keys: second.Keys}}}
	if !set.Valid() || set.CheckResults(map[string]Rows{"lines": {}}) == nil {
		t.Fatal("empty write cannot establish capture")
	}
	if err := second.CheckRows(Rows{}); err != nil {
		t.Fatal(err)
	}
}

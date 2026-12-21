package application

import "slices"

func formatOK(format string, f Field) bool {
	switch format {
	case "currency":
		return f.Type == "integer" && currency.MatchString(f.Unit)
	case "number":
		return f.Type == "integer"
	case "text":
		return f.Type == "string"
	case "date", "boolean":
		return f.Type == format
	}
	return false
}

func (v *validation) page(p Page) {
	if !validSlug(p.Metadata.Slug) || !label(p.Metadata.Name) {
		v.bad("", "pages[0].metadata", "invalid")
	}
	if len(p.Components) < 1 || len(p.Components) > 48 || len(p.Layout) != len(p.Components) {
		v.bad("", "pages[0].layout", "invalid_size")
	}
	components := map[string]Component{}
	for i, c := range p.Components {
		field := "pages[0]." + index("components", i)
		if !id(c.Slug) || components[c.Slug].Slug != "" {
			v.bad(c.Slug, field+".slug", "invalid_or_duplicate")
		}
		components[c.Slug] = c
		if !label(c.Label) {
			v.bad(c.Slug, field+".label", "unsafe_or_empty")
		}
		v.component(c, field)
	}
	var grid [48][12]bool
	placed := map[string]bool{}
	for i, r := range p.Layout {
		k := r.ComponentRef
		field := "pages[0]." + index("layout", i)
		if components[k].Slug == "" || placed[k] || r.Width < 1 || r.Height < 1 || r.Column < 0 || r.Row < 0 || r.Column > 12-r.Width || r.Row > 48-r.Height {
			v.bad(k, field, "invalid_rectangle")
			continue
		}
		placed[k] = true
		collision := false
		for y := r.Row; y < r.Row+r.Height; y++ {
			for x := r.Column; x < r.Column+r.Width; x++ {
				if grid[y][x] {
					collision = true
				}
				grid[y][x] = true
			}
		}
		if collision {
			v.bad(k, field, "collision")
		}
	}
	// Selection is a directed metric/chart -> table edge. Tables cannot emit selections.
	seen := map[[2]string]bool{}
	for i, s := range p.Interactions {
		a, b := components[s.Source], components[s.Target]
		var ref string
		if a.Metric != nil {
			ref = a.Metric.MetricRef
		} else if a.Chart != nil {
			ref = a.Chart.MetricRef
		}
		m := v.metrics[ref]
		pair := [2]string{s.Source, s.Target}
		if seen[pair] || b.Table == nil || m.Slug == "" || m.DatasetRef != b.Table.DatasetRef || !slices.Equal(s.Keys, m.ContributionKeys) {
			v.bad(s.Source, "pages[0]."+index("interactions", i), "invalid_selection")
			continue
		}
		seen[pair] = true
		v.edge("components."+s.Source, "components."+s.Target, "on_selection")
	}
}

func (v *validation) component(c Component, field string) {
	blocks := 0
	for _, present := range []bool{c.Metric != nil, c.Table != nil, c.Filter != nil, c.Chart != nil, c.Text != nil} {
		if present {
			blocks++
		}
	}
	bad := func(key string) { v.bad(c.Slug, field+"."+key, "invalid_binding") }
	if blocks != 1 {
		bad("kind")
		return
	}
	node := "components." + c.Slug
	switch {
	case c.Kind == "text" && c.Text != nil:
		if !label(c.Text.Body) {
			bad("text.body")
		}
	case c.Kind == "filter" && c.Filter != nil:
		f := c.Filter
		key := f.DatasetRef + "." + f.InputRef
		for _, in := range v.datasets[f.DatasetRef].Inputs {
			if in.Slug == f.InputRef && in.Type == f.Type && !v.filters[key] {
				v.filters[key] = true
				v.edge(node, "datasets."+f.DatasetRef+".inputs."+in.Slug, "targets")
				return
			}
		}
		bad("filter.input_ref")
	case c.Kind == "table" && c.Table != nil:
		t := c.Table
		fields := fieldsOf(v.datasets[t.DatasetRef].Fields)
		if len(t.Columns) == 0 || len(fields) == 0 {
			bad("table.dataset_ref")
		}
		seen := map[string]bool{}
		for i, col := range t.Columns {
			if seen[col.Field] || !formatOK(col.Format, fields[col.Field]) || col.Export && !t.Export {
				bad("table." + index("columns", i) + ".field")
			}
			seen[col.Field] = true
			v.edge(node, "datasets."+t.DatasetRef+"."+col.Field, "uses")
		}
		v.used[t.DatasetRef] = true
	case c.Kind == "metric" && c.Metric != nil, c.Kind == "chart" && c.Chart != nil:
		var ref string
		if c.Metric != nil {
			ref = c.Metric.MetricRef
		} else {
			ref = c.Chart.MetricRef
		}
		m, ok := v.metrics[ref]
		if !ok {
			bad(c.Kind + ".metric_ref")
			return
		}
		v.used[m.DatasetRef] = true
		v.edge(node, "metrics."+ref, "uses")
		if tile := c.Metric; tile != nil {
			f := Field{Slug: m.Slug, Type: "integer", Unit: m.Unit}
			if !formatOK(tile.Format, f) || len(m.GroupBy) > 0 && m.Kind != "field" {
				bad("metric.format")
			}
			if tile.Highlight != nil && !predicate(tile.Highlight, f) {
				bad("metric.highlight")
			}
		} else {
			cat := c.Chart.Category
			if !slices.Equal(m.GroupBy, []string{cat}) || fieldsOf(v.datasets[m.DatasetRef].Fields)[cat].Type != "string" {
				bad("chart.category")
			}
		}
	default:
		bad("kind")
	}
}

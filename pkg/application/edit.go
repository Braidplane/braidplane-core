package application

import (
	"encoding/json"
	"path"
	"reflect"

	"gopkg.in/yaml.v3"
)

// Files returns the complete proposal. Unchanged files retain even comments and whitespace.
func (d Document) Files(next Definition) (Snapshot, error) {
	if d.original == nil {
		return nil, problem("definition", "read_only")
	}
	if _, issues := Validate(next); len(issues) > 0 {
		return nil, issues[0]
	}
	old, err := Open(d.original, d.Manifest)
	if err != nil {
		return nil, err
	}
	before, err := old.objects(old.Definition)
	if err != nil {
		return nil, err
	}
	after, err := old.objects(next)
	if err != nil {
		return nil, err
	}
	out := old.original
	for name, obj := range after {
		if reflect.DeepEqual(before[name], obj) {
			continue
		}
		var data []byte
		if path.Ext(name) == ".json" {
			data, err = json.MarshalIndent(obj, "", "  ")
		} else {
			data, err = yaml.Marshal(obj)
		}
		if err != nil {
			return nil, problem("file", "encoding")
		}
		out[name] = File{Data: data}
	}
	check, err := Open(out, d.Manifest)
	if err != nil {
		return nil, err
	}
	a, err := Canonical(next)
	if err != nil || digest(a) != check.Digest {
		return nil, problem("definition", "lossy")
	}
	return out, nil
}

func (d Document) objects(def Definition) (map[string]any, error) {
	b, err := Canonical(def)
	if err != nil {
		return nil, err
	}
	var obj map[string]any
	// Keep integers numeric when writing YAML.
	var node yaml.Node
	if err = yaml.Unmarshal(b, &node); err != nil {
		return nil, problem("definition", "encoding")
	}
	if err = node.Decode(&obj); err != nil {
		return nil, problem("definition", "encoding")
	}
	result := map[string]any{d.Manifest: obj}
	for _, section := range []string{"datasets", "metrics", "pages"} {
		parts := d.sections[section]
		if len(parts) == 0 {
			continue
		}
		values, _ := obj[section].([]any)
		refs := []any{}
		for _, part := range parts {
			count := part.count
			if len(parts) == 1 {
				count = len(values)
			}
			if count == 0 || count > len(values) || section == "pages" && count != 1 {
				return nil, problem(section, "ownership")
			}
			refs = append(refs, map[string]string{"file": relative(d.Manifest, part.path)})
			if section == "pages" {
				result[part.path] = values[0]
			} else {
				if len(parts) > 1 {
					for _, v := range values[:count] {
						item, ok := v.(map[string]any)
						if !ok {
							return nil, problem(section, "ownership")
						}
						id, _ := item["slug"].(string)
						if d.owner(section, id) != part.path {
							return nil, problem(section, "ownership")
						}
					}
				}
				result[part.path] = map[string]any{section: values[:count]}
			}
			values = values[count:]
		}
		if len(values) != 0 {
			return nil, problem(section, "ownership")
		}
		obj[section] = refs
	}
	return result, nil
}

func relative(manifest, file string) string {
	if path.Dir(manifest) == "." {
		return file
	}
	return file[len(path.Dir(manifest))+1:]
}

func (d Document) owner(section, id string) string {
	if section == "datasets" {
		for i, v := range d.Definition.Datasets {
			if v.Slug == id {
				return d.Owners[index(section, i)]
			}
		}
	} else {
		for i, v := range d.Definition.Metrics {
			if v.Slug == id {
				return d.Owners[index(section, i)]
			}
		}
	}
	return ""
}

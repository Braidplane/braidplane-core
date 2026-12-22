package application

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"path"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"gopkg.in/yaml.v3"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

const (
	MaxBytes = 1 << 20
	MaxFiles = 32
)

var (
	filename = regexp.MustCompile("^[a-zA-Z0-9_-][a-zA-Z0-9_.-]*$")
	property = regexp.MustCompile("^[a-z_]+$")
)

func safe(p string) bool {
	if !fs.ValidPath(p) || len(p) > 512 || strings.Count(p, "/") > 12 {
		return false
	}
	for seg := range strings.SplitSeq(p, "/") {
		if !filename.MatchString(seg) || strings.HasSuffix(seg, ".") {
			return false
		}
	}
	return true
}

func manifest(p string) bool {
	switch path.Base(p) {
	case "application.yaml", "application.yml", "application.json":
		return true
	}
	return false
}
func within(p, root string) bool { return p == root || root == "." || strings.HasPrefix(p, root+"/") }

func problem(field, code string) DiagnosticError { return DiagnosticError{Field: field, Code: code} }

// Discover takes one repository tree. Pass all configured pipeline and contract roots.
func Discover(tree Snapshot, root string, excluded ...string) ([]Document, error) {
	if root == "" {
		root = "applications"
	}
	if !safe(root) {
		return nil, problem("root", "invalid")
	}
	for _, p := range excluded {
		if (!safe(p) && p != ".") || within(p, root) || within(root, p) {
			return nil, problem("root", "overlap")
		}
	}
	var docs []Document
	seen := map[string]bool{}
	for _, p := range slices.Sorted(maps.Keys(tree)) {
		if !within(p, root) || !manifest(p) {
			continue
		}
		d, err := Open(tree, p)
		if err != nil {
			return nil, err
		}
		id := d.Definition.Metadata.Slug
		if seen[id] {
			return nil, problem("metadata.slug", "duplicate")
		}
		seen[id] = true
		docs = append(docs, d)
	}
	return docs, nil
}

// Open retains incomplete drafts. Unsupported syntax has no writable representation.
func Open(tree Snapshot, p string) (Document, error) {
	if !safe(p) || !manifest(p) {
		return Document{}, problem("manifest", "invalid")
	}
	root := path.Dir(p)
	for name := range tree {
		if name != p && manifest(name) && (within(name, root) || within(p, path.Dir(name))) {
			return Document{}, problem("manifest", "overlap")
		}
	}
	d := Document{Manifest: p, Owners: map[string]string{}, Digests: map[string]string{}, original: Snapshot{}, sections: map[string][]part{}}
	remaining := MaxBytes
	read := func(name string) (map[string]any, error) {
		f, ok := tree[name]
		for dir := path.Dir(name); dir != "."; dir = path.Dir(dir) {
			if tree[dir].Link {
				ok = false
			}
		}
		_, used := d.original[name]
		remaining -= len(f.Data)
		if !ok || f.Link || used || !safe(name) || remaining < 0 || len(d.original) >= MaxFiles {
			return nil, problem("file", "invalid_or_over_limit")
		}
		obj, ok := parse(name, f.Data)
		if !ok {
			return nil, DiagnosticError{File: name, Field: "file", Code: "unsupported"}
		}
		d.original[name] = File{Data: bytes.Clone(f.Data)}
		d.Digests[name] = digest(f.Data)
		return obj, nil
	}
	m, err := read(p)
	if err != nil {
		return Document{}, err
	}
	if m["api_version"] != "v1" {
		return Document{}, problem("api_version", "unsupported")
	}
	d.Owners["metadata"] = p
	d.Owners["api_version"] = p
	for _, section := range []string{"datasets", "metrics", "pages"} {
		list, exists := m[section]
		if !exists {
			continue
		}
		entries, ok := list.([]any)
		if !ok {
			return Document{}, problem(section, "expected_list")
		}
		expanded := make([]any, 0, len(entries))
		for i, item := range entries {
			obj, ok := item.(map[string]any)
			if !ok {
				return Document{}, problem(section, "expected_object")
			}
			ref, split := obj["file"]
			if i > 0 && split != (len(d.sections[section]) > 0) {
				return Document{}, problem(section, "mixed")
			}
			name := p
			values := []any{item}
			if split {
				rel, _ := ref.(string)
				if len(obj) != 1 || !safe(rel) {
					return Document{}, problem(section, "invalid_path")
				}
				name = path.Join(root, rel)
				sub, e := read(name)
				if e != nil {
					return Document{}, e
				}
				if section == "pages" {
					values = []any{sub}
				} else {
					values, ok = sub[section].([]any)
					if !ok || len(sub) != 1 || len(values) == 0 {
						return Document{}, problem(section, "invalid_section")
					}
				}
				d.sections[section] = append(d.sections[section], part{name, len(values)})
			}
			for _, v := range values {
				key := index(section, len(expanded))
				d.Owners[key] = name
				if section == "pages" {
					page, _ := v.(map[string]any)
					rectangles, _ := page["layout"].([]any)
					for j, rect := range rectangles {
						r, _ := rect.(map[string]any)
						if r["column"] == nil || r["row"] == nil {
							return Document{}, DiagnosticError{File: name, Field: key + "." + index("layout", j), Code: "missing_position"}
						}
					}
					components, _ := page["components"].([]any)
					for j, c := range components {
						raw, _ := c.(map[string]any)
						component, _ := raw["slug"].(string)
						if !id(component) {
							component = ""
						}
						data, e := json.Marshal(c)
						if e != nil || !strict(data, &Component{}) {
							return Document{}, DiagnosticError{File: name, Component: component, Field: key + "." + index("components", j), Code: "unsupported_field_or_type"}
						}
					}
				}
				expanded = append(expanded, v)
			}
		}
		m[section] = expanded
	}
	b, err := json.Marshal(m)
	if err != nil || !strict(b, &d.Definition) {
		return Document{}, problem("definition", "unsupported_field_or_type")
	}
	b, err = Canonical(d.Definition)
	if err != nil {
		return Document{}, err
	}
	d.Digest = digest(b)
	d.Dependencies, _ = Validate(d.Definition)
	return d, nil
}

func strict(b []byte, dst any) bool {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	return dec.Decode(dst) == nil
}
func digest(b []byte) string                 { return fmt.Sprintf("%x", sha256.Sum256(b)) }
func index(section string, i int) string     { return fmt.Sprintf("%s[%d]", section, i) }
func Canonical(d Definition) ([]byte, error) { return json.Marshal(d) }

func parse(name string, b []byte) (map[string]any, bool) {
	if !utf8.Valid(b) {
		return nil, false
	}
	switch path.Ext(name) {
	case ".json":
		if !json.Valid(b) {
			return nil, false
		}
	case ".yaml", ".yml":
	default:
		return nil, false
	}
	var n, extra yaml.Node
	dec := yaml.NewDecoder(bytes.NewReader(b))
	if dec.Decode(&n) != nil || !xerror.Is(dec.Decode(&extra), io.EOF) || len(n.Content) != 1 || !plain(n.Content[0], 0) {
		return nil, false
	}
	var obj map[string]any
	ok := n.Decode(&obj) == nil && obj != nil
	return obj, ok
}

// Check the tree before decoding so aliases and merge keys never expand.
func plain(n *yaml.Node, depth int) bool {
	if depth > 20 || n.Anchor != "" || n.Style&yaml.TaggedStyle != 0 {
		return false
	}
	switch n.Kind {
	case yaml.DocumentNode, yaml.AliasNode:
		return false
	case yaml.MappingNode:
		seen := map[string]bool{}
		for i := 0; i < len(n.Content); i += 2 {
			k := n.Content[i]
			if k.Tag != "!!str" || !property.MatchString(k.Value) || seen[k.Value] || !plain(k, depth+1) || !plain(n.Content[i+1], depth+1) {
				return false
			}
			seen[k.Value] = true
		}
		return true
	case yaml.SequenceNode:
		for _, v := range n.Content {
			if !plain(v, depth+1) {
				return false
			}
		}
		return true
	case yaml.ScalarNode:
		return n.Tag == "!!str" || n.Tag == "!!int" || n.Tag == "!!bool"
	}
	return false
}

// SameShape compares the complete dataset as stored in a canonical definition.
// Optional empty lists and omitted lists round-trip to the same representation.
func (d Dataset) SameShape(other Dataset) bool {
	left, err := json.Marshal(d)
	if err != nil {
		return false
	}
	right, err := json.Marshal(other)
	return err == nil && bytes.Equal(left, right)
}

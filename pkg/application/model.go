// Package application compiles read-only v1 reports from a single supplied snapshot.
package application

type Definition struct {
	APIVersion string    `json:"api_version,omitempty" yaml:"api_version,omitempty"`
	Metadata   Metadata  `json:"metadata,omitempty" yaml:"metadata,omitempty"`
	Datasets   []Dataset `json:"datasets,omitempty" yaml:"datasets,omitempty"`
	Metrics    []Metric  `json:"metrics,omitempty" yaml:"metrics,omitempty"`
	Pages      []Page    `json:"pages,omitempty" yaml:"pages,omitempty"`
}

type Metadata struct {
	Slug string `json:"slug,omitempty" yaml:"slug,omitempty"`
	Name string `json:"name,omitempty" yaml:"name,omitempty"`
}

type Dataset struct {
	Slug    string   `json:"slug,omitempty" yaml:"slug,omitempty"`
	Kind    string   `json:"kind,omitempty" yaml:"kind,omitempty"`
	Grain   string   `json:"grain,omitempty" yaml:"grain,omitempty"`
	Keys    []string `json:"keys,omitempty" yaml:"keys,omitempty"`
	Inputs  []Input  `json:"inputs,omitempty" yaml:"inputs,omitempty"`
	Fields  []Field  `json:"fields,omitempty" yaml:"fields,omitempty"`
	Query   *Query   `json:"query,omitempty" yaml:"query,omitempty"`
	Capture *Capture `json:"capture,omitempty" yaml:"capture,omitempty"`
}

type Query struct {
	DataSourceRef string `json:"data_source_ref,omitempty" yaml:"data_source_ref,omitempty"`
	OperationType string `json:"operation_type,omitempty" yaml:"operation_type,omitempty"`
	OperationRef  string `json:"operation_ref,omitempty" yaml:"operation_ref,omitempty"`
	Revision      string `json:"revision,omitempty" yaml:"revision,omitempty"`
}

type Capture struct {
	PipelineRef string `json:"pipeline_ref,omitempty" yaml:"pipeline_ref,omitempty"`
	SetRef      string `json:"set_ref,omitempty" yaml:"set_ref,omitempty"`
	OutputRef   string `json:"output_ref,omitempty" yaml:"output_ref,omitempty"`
	Revision    string `json:"revision,omitempty" yaml:"revision,omitempty"`
	PolicyRef   string `json:"policy_ref,omitempty" yaml:"policy_ref,omitempty"`
	From        string `json:"from,omitempty" yaml:"from,omitempty"`
	To          string `json:"to,omitempty" yaml:"to,omitempty"`
}

type Input struct {
	Slug     string   `json:"slug,omitempty" yaml:"slug,omitempty"`
	Type     string   `json:"type,omitempty" yaml:"type,omitempty"`
	Choices  []string `json:"choices,omitempty" yaml:"choices,omitempty"`
	Timezone string   `json:"timezone,omitempty" yaml:"timezone,omitempty"`
}

type Field struct {
	Slug     string `json:"slug,omitempty" yaml:"slug,omitempty"`
	Type     string `json:"type,omitempty" yaml:"type,omitempty"`
	Nullable *bool  `json:"nullable" yaml:"nullable"`
	Unit     string `json:"unit,omitempty" yaml:"unit,omitempty"`
	Scale    int    `json:"scale,omitempty" yaml:"scale,omitempty"`
}

type ResultSet struct {
	Slug     string   `json:"slug,omitempty" yaml:"slug,omitempty"`
	Revision string   `json:"revision,omitempty" yaml:"revision,omitempty"`
	MaxRows  int      `json:"max_rows,omitempty" yaml:"max_rows,omitempty"`
	MaxBytes int      `json:"max_bytes,omitempty" yaml:"max_bytes,omitempty"`
	Outputs  []Output `json:"outputs,omitempty" yaml:"outputs,omitempty"`
}

type Output struct {
	Slug   string   `json:"slug,omitempty" yaml:"slug,omitempty"`
	Grain  string   `json:"grain,omitempty" yaml:"grain,omitempty"`
	Keys   []string `json:"keys,omitempty" yaml:"keys,omitempty"`
	Fields []Field  `json:"fields,omitempty" yaml:"fields,omitempty"`
}

type Metric struct {
	Slug             string     `json:"slug,omitempty" yaml:"slug,omitempty"`
	DatasetRef       string     `json:"dataset_ref,omitempty" yaml:"dataset_ref,omitempty"`
	Kind             string     `json:"kind,omitempty" yaml:"kind,omitempty"`
	Field            string     `json:"field,omitempty" yaml:"field,omitempty"`
	GroupBy          []string   `json:"group_by,omitempty" yaml:"group_by,omitempty"`
	ContributionKeys []string   `json:"contribution_keys,omitempty" yaml:"contribution_keys,omitempty"`
	Unit             string     `json:"unit,omitempty" yaml:"unit,omitempty"`
	Scale            int        `json:"scale,omitempty" yaml:"scale,omitempty"`
	Missing          string     `json:"missing,omitempty" yaml:"missing,omitempty"`
	Condition        *Predicate `json:"condition,omitempty" yaml:"condition,omitempty"`
}

type Predicate struct {
	Field    string `json:"field,omitempty" yaml:"field,omitempty"`
	Operator string `json:"operator,omitempty" yaml:"operator,omitempty"`
	Value    string `json:"value,omitempty" yaml:"value,omitempty"`
}

type Page struct {
	Metadata     Metadata    `json:"metadata,omitempty" yaml:"metadata,omitempty"`
	Components   []Component `json:"components,omitempty" yaml:"components,omitempty"`
	Layout       []Rectangle `json:"layout,omitempty" yaml:"layout,omitempty"`
	Interactions []Selection `json:"interactions,omitempty" yaml:"interactions,omitempty"`
}

type Component struct {
	Slug   string  `json:"slug,omitempty" yaml:"slug,omitempty"`
	Kind   string  `json:"kind,omitempty" yaml:"kind,omitempty"`
	Label  string  `json:"label,omitempty" yaml:"label,omitempty"`
	Text   *Text   `json:"text,omitempty" yaml:"text,omitempty"`
	Metric *Tile   `json:"metric,omitempty" yaml:"metric,omitempty"`
	Table  *Table  `json:"table,omitempty" yaml:"table,omitempty"`
	Chart  *Chart  `json:"chart,omitempty" yaml:"chart,omitempty"`
	Filter *Filter `json:"filter,omitempty" yaml:"filter,omitempty"`
}

type Text struct {
	Body string `json:"body,omitempty" yaml:"body,omitempty"`
}

type Tile struct {
	MetricRef string     `json:"metric_ref,omitempty" yaml:"metric_ref,omitempty"`
	Format    string     `json:"format,omitempty" yaml:"format,omitempty"`
	Highlight *Predicate `json:"highlight,omitempty" yaml:"highlight,omitempty"`
}

type Table struct {
	DatasetRef string   `json:"dataset_ref,omitempty" yaml:"dataset_ref,omitempty"`
	Columns    []Column `json:"columns,omitempty" yaml:"columns,omitempty"`
	Export     bool     `json:"export,omitempty" yaml:"export,omitempty"`
}

type Column struct {
	Field  string `json:"field,omitempty" yaml:"field,omitempty"`
	Format string `json:"format,omitempty" yaml:"format,omitempty"`
	Export bool   `json:"export,omitempty" yaml:"export,omitempty"`
}

type Chart struct {
	MetricRef string `json:"metric_ref,omitempty" yaml:"metric_ref,omitempty"`
	Category  string `json:"category,omitempty" yaml:"category,omitempty"`
}

type Filter struct {
	DatasetRef string `json:"dataset_ref,omitempty" yaml:"dataset_ref,omitempty"`
	InputRef   string `json:"input_ref,omitempty" yaml:"input_ref,omitempty"`
	Type       string `json:"type,omitempty" yaml:"type,omitempty"`
}

type Rectangle struct {
	ComponentRef string `json:"component_ref,omitempty" yaml:"component_ref,omitempty"`
	Column       int    `json:"column" yaml:"column"`
	Row          int    `json:"row" yaml:"row"`
	Width        int    `json:"width,omitempty" yaml:"width,omitempty"`
	Height       int    `json:"height,omitempty" yaml:"height,omitempty"`
}

type Selection struct {
	Source string   `json:"source,omitempty" yaml:"source,omitempty"`
	Target string   `json:"target,omitempty" yaml:"target,omitempty"`
	Keys   []string `json:"keys,omitempty" yaml:"keys,omitempty"`
}

type DiagnosticError struct {
	File      string `json:"file,omitempty" yaml:"file,omitempty"`
	Component string `json:"component,omitempty" yaml:"component,omitempty"`
	Field     string `json:"field,omitempty" yaml:"field,omitempty"`
	Code      string `json:"code,omitempty" yaml:"code,omitempty"`
}

type Dependency struct {
	Consumer string `json:"consumer,omitempty" yaml:"consumer,omitempty"`
	Uses     string `json:"uses,omitempty" yaml:"uses,omitempty"`
	Relation string `json:"relation,omitempty" yaml:"relation,omitempty"`
}

func (d DiagnosticError) Error() string { return d.Field + ": " + d.Code }

type File struct {
	Data []byte
	Link bool // Also true for non-regular entries.
}

type Snapshot map[string]File

type Document struct {
	Definition   Definition
	Manifest     string
	Owners       map[string]string // indexed field path to source file
	Digests      map[string]string
	Digest       string
	Dependencies []Dependency
	original     Snapshot
	sections     map[string][]part
}

type part struct {
	path  string
	count int
}

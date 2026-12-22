package authorization

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/application"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/postgres"
	repository "github.com/Braidplane/braidplane-core/postgres/authorization"
)

// GitSelection is an exact provider target, never a branch-relative file read.
type GitSelection struct{ Repository, Branch, Commit, Manifest string }

// ReviewedTree must come from the trusted provider adapter. Resolve the
// configured branch and its protection, fetch a single complete commit tree,
// and verify ancestry against the current head. Never decode from a client.
type ReviewedTree struct {
	GitSelection
	ApprovedCommit, Head, ReviewID string
	Protected                      bool
	ancestorVerified               bool                // Provider comparison verified the merge base.
	Parents                        map[string][]string // Provider commit graph, keyed by child SHA.
	Root                           string
	Excluded                       []string
	Files                          application.Snapshot
}

func (tree ReviewedTree) containsCommit() bool {
	if tree.ancestorVerified {
		return hexID(tree.Head, len(tree.Commit))
	}
	seen := map[string]bool{}
	pending := []string{tree.Head}
	for len(pending) > 0 {
		n := len(pending) - 1
		id := pending[n]
		pending = pending[:n]
		if seen[id] || !hexID(id, len(tree.Commit)) {
			continue
		}
		if id == tree.Commit {
			return true
		}
		seen[id] = true
		pending = append(pending, tree.Parents[id]...)
	}
	return false
}

// ResolvedDataset is server metadata only. QueryDigest uses
// queriessvc.ApplicationQueryDigest. Shape comes from the approved read,
// independently of the manifest. Content pins the producer for captures.
type ResolvedDataset struct {
	Live                                                 ApplicationBinding
	Shape                                                application.Dataset
	Revision, QueryDigest, ConfigDigest, SelectionDigest string
	Meaning                                              string
	Producer, Output                                     ApplicationTarget
	Content                                              string
	Contract                                             application.ResultSet
}

type PublishedRevision struct {
	GitSelection
	ReviewID   string
	Definition application.Definition
	Digest     string
	Files      map[string]string
	Bindings   []ResolvedDataset
	Metrics    map[string]string
	Policies   map[string]string
}

// PublicationAuthority is shared by the builder and delegated clients.
// Paths must authorize both sides of any move and verify continuity of
// identity. Resolve must read current approved metadata without running SQL
// against the business source. Consume verifies environment protection and
// consumes the exact, unexpired confirmation in tx. For delegated calls it
// must return the independently authenticated browser session for the
// stored review through Browser. Neither callback accepts client assertions.
type PublicationAuthority struct {
	ReportingAuthority
	Review  func(context.Context, ApplicationAccess, GitSelection) (ReviewedTree, error)
	Paths   func(context.Context, ApplicationAccess, *PublishedRevision, PublishedRevision) error
	Resolve func(context.Context, postgres.DBTX, ApplicationAccess, application.Dataset) (ResolvedDataset, error)
	Browser func(context.Context, postgres.DBTX, string) (context.Context, ApplicationAccess, time.Time, error)
	Consume func(context.Context, postgres.DBTX, ApplicationAccess, string) error
}

func fingerprint(v any) string {
	data, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	return fmt.Sprintf("%x", sha256.Sum256(data))
}

func hexID(s string, size int) bool {
	if len(s) != size || strings.ToLower(s) != s {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil && strings.Trim(s, "0") != ""
}

func (r PublicationAuthority) compile(ctx context.Context, a ApplicationAccess, g GitSelection, prior *PublishedRevision) (*PublishedRevision, error) {
	if r.Review == nil || len(g.Branch) > 255 || len(g.Manifest) > 512 || r.Paths == nil || targetNumber(a.Repository, "datasources") == 0 || g.Repository != a.Repository.ID || g.Branch == "" || (!hexID(g.Commit, 40) && !hexID(g.Commit, 64)) {
		return nil, ErrApplicationUnavailable
	}
	tree, err := r.Review(ctx, a, g)
	if err != nil || tree.GitSelection != g || !tree.Protected || !tree.containsCommit() || tree.ApprovedCommit != g.Commit || tree.ReviewID == "" {
		return nil, ErrApplicationUnavailable
	}
	docs, err := application.Discover(tree.Files, tree.Root, tree.Excluded...)
	if err != nil {
		return nil, ErrApplicationUnavailable
	}
	for _, d := range docs {
		if d.Manifest != g.Manifest || d.Definition.Metadata.Slug != a.Application.Target.Slug.String() || len(d.Diagnostics()) != 0 {
			continue
		}
		rev := PublishedRevision{GitSelection: g, ReviewID: tree.ReviewID, Definition: d.Definition, Digest: d.Digest, Files: d.Digests, Metrics: map[string]string{}, Policies: map[string]string{}}
		if prior != nil && prior.Repository != g.Repository || r.Paths(ctx, a, prior, rev) != nil {
			return nil, ErrApplicationUnavailable
		}
		for _, m := range d.Definition.Metrics {
			rev.Metrics[m.Slug] = fingerprint(m)
		}
		return &rev, nil
	}
	return nil, ErrApplicationUnavailable
}

// ReportingDefinition binds approval to the producer, declared fields,
// metric semantics and export allowlist. A replacement policy can have a new
// name without changing the meaning it approves.
func ReportingDefinition(d application.Dataset, def application.Definition, content string) string {
	if d.Capture != nil {
		c := *d.Capture
		c.PolicyRef = ""
		d.Capture = &c
	}
	var metrics []application.Metric
	for _, m := range def.Metrics {
		if m.DatasetRef == d.Slug {
			metrics = append(metrics, m)
		}
	}
	return fingerprint([]any{d, metrics, content, exports(def, d.Slug)})
}

func exports(d application.Definition, dataset string) []string {
	var fields []string
	for _, p := range d.Pages {
		for _, c := range p.Components {
			if t := c.Table; t != nil && t.Export && (dataset == "" || t.DatasetRef == dataset) {
				for _, col := range t.Columns {
					if col.Export {
						fields = append(fields, c.Slug+"."+col.Field)
					}
				}
			}
		}
	}
	return fields
}

func (rev *PublishedRevision) capture(ctx context.Context, tx postgres.DBTX, a ApplicationAccess, s repository.ReportingScope, d application.Dataset, b ResolvedDataset) bool {
	c := d.Capture
	if c == nil || !b.Contract.Compatible(d) || !hexID(b.Content, 64) || targetNumber(b.Producer, "pipelines") == 0 || b.Producer.Target.Slug.String() != c.PipelineRef || b.Producer.Target.ProjectSlug != a.Project.Target.Slug || !currentIdentity(ctx, tx, a, b.Producer, "") {
		return false
	}
	if c.PolicyRef == "" {
		return b.Output == (ApplicationTarget{})
	}
	id := targetNumber(b.Output, "reporting_outputs")
	if id == 0 || b.Output.Target.Slug.String() != c.PolicyRef || b.Output.Target.ProjectSlug != a.Project.Target.Slug || b.Output.Target.EnvironmentSlug != a.Environment.Target.EnvironmentSlug {
		return false
	}
	raw, err := s.Active(ctx, tx, int(id))
	var policy ReportingPolicy
	if err != nil || json.Unmarshal(raw, &policy) != nil || !policy.valid(a) || policy.Name != b.Output.Target.Slug || policy.Producer != b.Producer || !reflect.DeepEqual(policy.Set, b.Contract) || !policy.active(ctx, tx, s) || policy.Definition != ReportingDefinition(d, rev.Definition, b.Content) {
		return false
	}
	rev.Policies[d.Slug] = fingerprint(policy)
	return true
}

func (r PublicationAuthority) bind(ctx context.Context, tx postgres.DBTX, a ApplicationAccess, rev *PublishedRevision) bool {
	return r.resolveBindings(ctx, tx, a, rev, true)
}

func (r PublicationAuthority) resolveBindings(ctx context.Context, tx postgres.DBTX, a ApplicationAccess, rev *PublishedRevision, authorize bool) bool {
	s, ok := reportingScope(a)
	if !ok || r.Resolve == nil {
		return false
	}
	a.Live = nil
	a.Attempts = nil
	var producers []ApplicationTarget
	for _, d := range rev.Definition.Datasets {
		b, err := r.Resolve(ctx, tx, a, d)
		if err != nil {
			return false
		}
		if q := d.Query; q != nil {
			l := b.Live
			if b.Meaning != ReportingDefinition(d, rev.Definition, b.QueryDigest) {
				return false
			}
			if !d.SameShape(b.Shape) || q.Revision != b.Revision || !hexID(b.SelectionDigest, 64) || !hexID(b.QueryDigest, 64) || !hexID(b.ConfigDigest, 64) || l.Source.Target.Slug.String() != q.DataSourceRef || l.Query.Target.Slug.String() != q.OperationRef || targetNumber(l.Source, "datasources") == 0 || targetNumber(l.Query, "queries") == 0 {
				return false
			}
			active, err := s.BindingActive(ctx, tx, targetNumber(l.Source, "datasources"), targetNumber(l.Query, "queries"))
			if err != nil || !active {
				return false
			}
			a.Live = append(a.Live, l)
			b = ResolvedDataset{Meaning: b.Meaning, SelectionDigest: b.SelectionDigest, Live: l, Revision: b.Revision, QueryDigest: b.QueryDigest, ConfigDigest: b.ConfigDigest}
		} else {
			if !rev.capture(ctx, tx, a, s, d, b) {
				return false
			}
			producers = append(producers, b.Producer)
			a.Attempts = append(a.Attempts, ApplicationAttempt{Mode: "approved"})
			b = ResolvedDataset{Producer: b.Producer, Output: b.Output, Content: b.Content, Contract: b.Contract}
		}
		rev.Bindings = append(rev.Bindings, b)
	}
	if !authorize {
		return true
	}
	return a.walkSelection(func(in Input) bool { allowed, err := r.Permissions.Can(ctx, in); return err == nil && allowed }, func(i int, check applicationCheck) bool {
		return check(producers[i], "pipelines", model.ResourcePipelines, model.Read)
	}) == nil
}

func (r PublicationAuthority) bindingsCurrent(ctx context.Context, tx postgres.DBTX, a ApplicationAccess, stored *PublishedRevision) bool {
	check := *stored
	check.Bindings = nil
	check.Policies = map[string]string{}
	return r.bind(ctx, tx, a, &check) && check.Identity() == stored.Identity()
}

type PublicationChange struct{ Area, Before, After string }

func comparePublication(old, next *PublishedRevision) []PublicationChange {
	var changes []PublicationChange
	add := func(area string, describe func(*PublishedRevision) string) {
		var before, after string
		if old != nil {
			before = describe(old)
		}
		if next != nil {
			after = describe(next)
		}
		if before != after {
			changes = append(changes, PublicationChange{area, before, after})
		}
	}
	add("Git", func(v *PublishedRevision) string { return v.Branch + " " + v.Commit + " " + v.Manifest })
	add("Layout", func(v *PublishedRevision) string {
		var rows []string
		for _, x := range v.Definition.Pages[0].Layout {
			rows = append(rows, fmt.Sprintf("%s at %d,%d (%d x %d)", x.ComponentRef, x.Column, x.Row, x.Width, x.Height))
		}
		return strings.Join(rows, ", ")
	})
	add("Interactions", func(v *PublishedRevision) string {
		var rows []string
		for _, link := range v.Definition.Pages[0].Interactions {
			rows = append(rows, fmt.Sprintf("%s selects %s by %v", link.Source, link.Target, link.Keys))
		}
		return strings.Join(rows, ", ")
	})
	add("Sources and access", func(v *PublishedRevision) string {
		var rows []string
		for i, d := range v.Definition.Datasets {
			b := v.Bindings[i]
			rows = append(rows, d.Slug)
			if q := d.Query; q != nil {
				rows = append(rows, q.DataSourceRef+"/"+q.OperationRef+" "+q.Revision+" "+b.QueryDigest+" "+b.ConfigDigest+" projection "+b.SelectionDigest)
			} else {
				c := d.Capture
				rows = append(rows, c.PipelineRef+"/"+c.SetRef+"/"+c.OutputRef+" "+c.Revision+" from "+c.From+" to "+c.To+" policy "+c.PolicyRef+" "+b.Content)
			}
		}
		return strings.Join(rows, ", ")
	})
	if old != nil && next != nil {
		// Describe replacement without exposing persistent database identifiers.
		previous := map[string]ResolvedDataset{}
		for i, d := range old.Definition.Datasets {
			previous[d.Slug] = old.Bindings[i]
		}
		for i, d := range next.Definition.Datasets {
			if a, ok := previous[d.Slug]; ok {
				b := next.Bindings[i]
				for _, ref := range []struct{ name, from, to string }{
					{"source", a.Live.Source.ID, b.Live.Source.ID},
					{"query", a.Live.Query.ID, b.Live.Query.ID},
					{"producer", a.Producer.ID, b.Producer.ID},
					{"policy", a.Output.ID, b.Output.ID},
				} {
					if ref.from != ref.to {
						changes = append(changes, PublicationChange{d.Slug + " " + ref.name, "Previous binding", "Binding replaced"})
					}
				}
			}
		}
	}
	add("Business meaning", func(v *PublishedRevision) string {
		var rows []string
		for _, m := range v.Definition.Metrics {
			rows = append(rows, fmt.Sprintf("%s = %s(%s.%s) %s scale %d grouped by %v missing %s condition %v", m.Slug, m.Kind, m.DatasetRef, m.Field, m.Unit, m.Scale, m.GroupBy, m.Missing, m.Condition))
			rows = append(rows, fmt.Sprintf("Contributions by %v", m.ContributionKeys))
		}
		for _, d := range v.Definition.Datasets {
			rows = append(rows, d.Slug+" per "+d.Grain+" keys "+strings.Join(d.Keys, ", "))
			for _, in := range d.Inputs {
				rows = append(rows, fmt.Sprintf("%s.%s %s timezone %s choices %v", d.Slug, in.Slug, in.Type, in.Timezone, in.Choices))
			}
			for _, field := range d.Fields {
				rows = append(rows, fmt.Sprintf("%s.%s %s %s scale %d nullable %t", d.Slug, field.Slug, field.Type, field.Unit, field.Scale, *field.Nullable))
			}
		}
		return strings.Join(rows, "; ")
	})
	add("Visible fields", func(v *PublishedRevision) string {
		var rows []string
		for _, c := range v.Definition.Pages[0].Components {
			rows = append(rows, c.Slug+" "+c.Label)
			if c.Metric != nil {
				rows = append(rows, c.Metric.MetricRef+" "+c.Metric.Format)
				if h := c.Metric.Highlight; h != nil {
					rows = append(rows, "Highlight "+h.Field+" "+h.Operator+" "+h.Value)
				}
			}
			if c.Chart != nil {
				rows = append(rows, c.Chart.MetricRef+" by "+c.Chart.Category)
			}
			if c.Filter != nil {
				rows = append(rows, c.Filter.DatasetRef+"."+c.Filter.InputRef)
			}
			if c.Text != nil {
				rows = append(rows, c.Text.Body)
			}
			if c.Table != nil {
				for _, col := range c.Table.Columns {
					rows = append(rows, c.Table.DatasetRef+"."+col.Field+" "+col.Format)
				}
			}
		}
		return strings.Join(rows, ", ")
	})
	add("Export", func(v *PublishedRevision) string { return strings.Join(exports(v.Definition, ""), ", ") })
	if old != nil && next != nil {
		result := "Compatible"
		if !reflect.DeepEqual(old.Metrics, next.Metrics) || !reflect.DeepEqual(old.Bindings, next.Bindings) || !slices.EqualFunc(old.Definition.Datasets, next.Definition.Datasets, application.Dataset.SameShape) {
			result = "Changed contracts or metrics require revalidation"
		}
		changes = append(changes, PublicationChange{"Historical compatibility", "", result})
	}
	return changes
}

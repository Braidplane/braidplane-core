package authorization

import (
	"math"
	"slices"

	"github.com/Braidplane/braidplane-core/pkg/application"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

// ReportingProjection supports one mandatory row domain and a single
// optional detail filter. A summary is always over the entire allowed
// domain. No viewer-selected grouping, expressions or summary predicates.
type ReportingProjection struct {
	RowField    string
	Allowed     []string
	Detail      []string
	FilterField string
	Choices     []string
	Sum         string
	Count       bool
}

func (p ReportingPolicy) valid(a ApplicationAccess) bool {
	_, err := slug.New(p.Name.String())
	if err != nil || !application.ValidPolicyRef(p.Name.String()) || p.Definition == "" || len(p.Bindings)+len(p.Sources) == 0 || p.Producer.Target.ProjectSlug != a.Project.Target.Slug ||
		!p.Set.Valid() || len(p.Set.Outputs) != 1 {
		return false
	}
	fields := map[string]application.Field{}
	for _, f := range p.Set.Outputs[0].Fields {
		fields[f.Slug] = f
	}
	v := p.Projection
	if fields[v.RowField].Type != "string" || len(v.Allowed) == 0 || slices.Contains(v.Allowed, "") {
		return false
	}
	for _, c := range v.Detail {
		if _, ok := fields[c]; !ok {
			return false
		}
	}
	if v.FilterField != "" {
		if !slices.Contains(v.Detail, v.FilterField) || fields[v.FilterField].Type != "string" || len(v.Choices) == 0 || slices.Contains(v.Choices, "") {
			return false
		}
	} else if len(v.Choices) > 0 {
		return false
	}
	if v.Sum != "" && (fields[v.Sum].Type != "integer" || *fields[v.Sum].Nullable) {
		return false
	}
	return v.Count || v.Sum != "" || len(v.Detail) > 0
}

type ReportingResult struct {
	Attempt slug.Slug        `json:"attempt"`
	Status  string           `json:"status,omitempty"`
	Rows    application.Rows `json:"rows,omitempty"`
	Sum     *int64           `json:"sum,omitempty"`
	Count   *int             `json:"count,omitempty"`
}

func (p ReportingPolicy) project(side ReportingSide, action model.Action, filter string) (ReportingResult, bool) {
	var result ReportingResult
	v := p.Projection
	result.Attempt = side.Run.Target.Slug
	if action == model.ActionStatus {
		result.Status = side.Status
		return result, filter == "" && (side.Status == "failed" || side.Status == "succeeded")
	}
	if side.Status != "succeeded" || p.Set.CheckResults(map[string]application.Rows{p.Set.Outputs[0].Slug: side.Rows}) != nil {
		return ReportingResult{}, false
	}
	switch action {
	case model.ActionSummary:
		if filter != "" || (!v.Count && v.Sum == "") {
			return ReportingResult{}, false
		}
		if v.Count {
			result.Count = new(int)
		}
		if v.Sum != "" {
			result.Sum = new(int64)
		}
	case model.ActionDetail:
		if len(v.Detail) == 0 || filter != "" && !slices.Contains(v.Choices, filter) {
			return ReportingResult{}, false
		}
	default:
		return ReportingResult{}, false
	}
	for _, row := range side.Rows {
		domain, ok := row[v.RowField].(string)
		if !ok || !slices.Contains(v.Allowed, domain) {
			continue
		}
		if action == model.ActionDetail {
			if filter != "" && row[v.FilterField] != filter {
				continue
			}
			out := make(map[string]any, len(v.Detail))
			for _, c := range v.Detail {
				out[c] = row[c]
			}
			result.Rows = append(result.Rows, out)
			continue
		}
		if result.Count != nil {
			(*result.Count)++
		}
		if result.Sum != nil {
			n, ok := row[v.Sum].(int64)
			if !ok || n > 0 && *result.Sum > math.MaxInt64-n || n < 0 && *result.Sum < math.MinInt64-n {
				return ReportingResult{}, false
			}
			*result.Sum += n
		}
	}
	return result, true
}

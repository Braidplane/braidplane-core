package authorization

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/application"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/postgres"
)

func TestPublicationReviewedFiles(t *testing.T) {
	raw, err := os.ReadFile("../../pkg/application/testdata/vending.yaml")
	require.NoError(t, err)
	prefix, rest, ok := strings.Cut(string(raw), "datasets:")
	require.True(t, ok)
	root := "applications/sales/"
	g := GitSelection{Repository: "datasources:4", Branch: "main", Commit: strings.Repeat("a", 40), Manifest: root + "application.yaml"}
	datasets, suffix, ok := strings.Cut(rest, "metrics:")
	require.True(t, ok)
	tree := ReviewedTree{
		GitSelection: g, ApprovedCommit: g.Commit, ReviewID: "review", Protected: true, Head: g.Commit,
		Files: application.Snapshot{g.Manifest: {Data: []byte(prefix + "datasets: [{file: sources.yaml}]\nmetrics:" + suffix)}, root + "sources.yaml": {Data: []byte("datasets:" + datasets)}},
	}
	a := appPlan()
	a.Repository.ID = g.Repository
	a.Application.Target.Slug = "vending"
	r := PublicationAuthority{
		Review: func(context.Context, ApplicationAccess, GitSelection) (ReviewedTree, error) { return tree, nil },
		Paths:  func(context.Context, ApplicationAccess, *PublishedRevision, PublishedRevision) error { return nil },
	}
	compile := func() (*PublishedRevision, error) { return r.compile(t.Context(), a, g, nil) }
	original, err := compile()
	require.NoError(t, err)
	require.Len(t, original.Files, 2)
	tree.Files[root+"sources.yaml"] = application.File{Data: []byte("datasets:" + datasets + "\n")}
	next, err := compile()
	require.NoError(t, err)
	require.Equal(t, original.Digest, next.Digest)
	require.NotEqual(t, original.Identity(), next.Identity())
	original.Bindings = []ResolvedDataset{{}}
	next.Bindings = []ResolvedDataset{{}}
	next.Definition.Pages[0].Layout[0].Width--
	table := next.Definition.Pages[0].Components[4].Table
	table.Export = true
	table.Columns[0].Export = true
	changes := comparePublication(original, next)
	require.Len(t, changes, 3)
	require.Equal(t, "Layout", changes[0].Area)
	require.Equal(t, "detail.revenue", changes[1].After)
	require.Equal(t, "Compatible", changes[2].After)
	next.Definition.Pages[0].Interactions = nil
	next.Bindings[0].Live.Query.ID = "queries:7"
	next.Definition.Datasets[0].Inputs[0].Choices = []string{"east"}
	changes = comparePublication(original, next)
	areas := map[string]string{}
	for _, change := range changes {
		areas[change.Area] = change.After
	}
	require.Contains(t, areas, "Interactions")
	require.Equal(t, "Binding replaced", areas["sales query"])
	require.Contains(t, areas["Business meaning"], "east")
	tree.ApprovedCommit = strings.Repeat("b", 40)
	_, err = compile()
	require.Error(t, err)
	tree.ApprovedCommit = g.Commit
	tree.Files["applications/other/application.yaml"] = application.File{Data: raw}
	_, err = compile()
	require.Error(t, err)
	delete(tree.Files, "applications/other/application.yaml")
	delete(tree.Files, root+"sources.yaml")
	_, err = compile()
	require.Error(t, err)
}

func TestPublicationIndependentConfirmation(t *testing.T) {
	a := appPlan()
	a.Operation = unpublish
	a.Source = SourceDelegatedUser
	browser := a
	browser.Source = SourceSession
	expires := time.Now().Add(time.Minute)
	consumed := 0
	r := PublicationAuthority{
		ReportingAuthority: ReportingAuthority{Transactions: testutil.FakeTransactionManager{}, Permissions: appPolicy(t, map[string][]string{"primary": {"*:*"}})},
		Consume:            func(context.Context, postgres.DBTX, ApplicationAccess, string) error { consumed++; return nil },
	}
	confirm := func() bool {
		return r.confirm(t.Context(), nil, a, PublicationCandidate{Confirmation: "digest"}, publicationState{})
	}
	require.False(t, confirm())
	r.Browser = func(context.Context, postgres.DBTX, string) (context.Context, ApplicationAccess, time.Time, error) {
		return t.Context(), browser, expires, nil
	}
	require.True(t, confirm())
	browser.PrincipalID = "member:2"
	require.False(t, confirm())
	browser.PrincipalID = a.PrincipalID
	browser.EnvironmentID = "other"
	require.False(t, confirm())
	browser.EnvironmentID = a.EnvironmentID
	a.Operation = publish
	browser.Operation = publish
	checked := false
	r.Paths = func(_ context.Context, direct ApplicationAccess, _ *PublishedRevision, _ PublishedRevision) error {
		checked = direct.Source == SourceSession
		return ErrApplicationUnavailable
	}
	require.False(t, r.confirm(t.Context(), nil, a, PublicationCandidate{Confirmation: "digest", Selected: &PublishedRevision{}}, publicationState{}))
	require.True(t, checked)
	expires = time.Now().Add(-time.Minute)
	require.False(t, confirm())
	require.Equal(t, 1, consumed)
}

func TestPublicationNoInputsRoundTrip(t *testing.T) {
	approved := application.Dataset{Slug: "sales", Kind: "query", Inputs: []application.Input{}, Query: &application.Query{Revision: "r1"}}
	original := PublishedRevision{Definition: application.Definition{Datasets: []application.Dataset{approved}, Pages: []application.Page{{}}}, Bindings: []ResolvedDataset{{}}}
	raw, err := json.Marshal(original)
	require.NoError(t, err)
	var stored PublishedRevision
	require.NoError(t, json.Unmarshal(raw, &stored))
	dataset := stored.Definition.Datasets[0]
	require.Nil(t, dataset.Inputs)
	require.True(t, dataset.SameShape(approved))
	require.Equal(t, []PublicationChange{{Area: "Historical compatibility", After: "Compatible"}}, comparePublication(&stored, &original))
	dataset.Query.Revision = "r2"
	require.False(t, dataset.SameShape(approved))
}

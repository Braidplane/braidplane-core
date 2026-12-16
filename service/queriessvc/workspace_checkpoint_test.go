package queriessvc_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/connector/googleworkspace"
	workspace "github.com/Braidplane/braidplane-core/pkg/connector/googleworkspace"
	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	provider "github.com/Braidplane/braidplane-core/pkg/googleworkspace"
	"github.com/Braidplane/braidplane-core/pkg/must"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/workflowuse"
)

type driveFixture struct{ version, downloads int }

func (f *driveFixture) RoundTrip(req *http.Request) (*http.Response, error) {
	body := fmt.Sprintf(`{"id":"orders","name":"orders.csv","mimeType":"text/csv","version":"%d","capabilities":{"canDownload":true}}`, f.version)
	if req.URL.Query().Get("alt") == "media" {
		f.downloads++
		body = "id,name\n1,example\n"
	}
	return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
}

func TestWorkspaceCheckpointBindsInlineAndSnapshotReads(t *testing.T) {
	original := http.DefaultTransport
	fixture := &driveFixture{version: 1}
	http.DefaultTransport = fixture
	t.Cleanup(func() { http.DefaultTransport = original })
	org, ds := must.Slug("acme"), must.Slug("orders")
	factory := func(ctx context.Context, _ model.DataSourceType, _, _ []byte) (connector.Connector, error) {
		return googleworkspace.New(ctx, workspace.Config{}, provider.Credentials{AccessToken: "synthetic", GrantedScopes: []string{workspace.FileScope}})
	}
	svc, err := newTestService(&testutil.FakeQueryRepository{}, incrementalDataSourceService(t, ds, model.DataSourceTypeGoogleWorkspace), nil, factory)
	require.NoError(t, err)
	cp := &pipelinerun.IncrementalCheckpointInput{Lookup: pipelinerun.IncrementalCheckpointLookup{CheckpointKind: "cursor", OperationType: "google_workspace", IncrementalCursor: "file_version"}}
	stmt := map[string]any{"type": "google_workspace", "resource": "file", "operation": "read", "file_id": "orders", "format": "csv"}
	ctx := t.Context()
	_, _, err = svc.ExecuteInlineIncremental(ctx, org, ds, stmt, nil, cp)
	require.ErrorIs(t, err, workflowuse.ErrDenied)
	require.Zero(t, fixture.downloads)
	ctx = workflowuse.WithGuard(ctx, workflowuse.Guard{Organization: org, Source: ds, Digest: "synthetic", Recheck: func(context.Context) error { return nil }})
	_, first, err := svc.ExecuteInlineIncremental(ctx, org, ds, stmt, nil, cp)
	require.NoError(t, err)
	require.JSONEq(t, `{"record_count":1}`, string(first.DisplayMetadata))
	require.NotContains(t, string(first.ObservedUpperBound), "orders")
	raw, err := json.Marshal(stmt)
	require.NoError(t, err)
	data, err := json.Marshal(map[string]string{"statement": string(raw)})
	require.NoError(t, err)
	cp.LowerBound = first.ObservedUpperBound
	_, again, err := svc.ExecuteSnapshot(ctx, org, ds, contractplan.OperationContent{Data: data}, nil, cp)
	require.NoError(t, err)
	require.Equal(t, first.ObservedUpperBound, again.ObservedUpperBound)
	require.JSONEq(t, `{"record_count":0}`, string(again.DisplayMetadata))
	require.Equal(t, 1, fixture.downloads)
	fixture.version++
	cp.UpperBound = first.ObservedUpperBound
	cp.Window = &pipelinerun.IncrementalSourceWindow{LowerBound: cp.LowerBound, UpperBound: cp.UpperBound}
	_, stale, err := svc.ExecuteInlineIncremental(ctx, org, ds, stmt, nil, cp)
	require.ErrorIs(t, err, queriessvc.ErrFileWindowChanged)
	require.Nil(t, stale)
	cp.Window = nil
	cp.UpperBound = nil
	_, changed, err := svc.ExecuteInlineIncremental(ctx, org, ds, stmt, nil, cp)
	require.NoError(t, err)
	require.NotEqual(t, first.ObservedUpperBound, changed.ObservedUpperBound)
	require.Equal(t, 3, fixture.downloads)
	cp.LowerBound = json.RawMessage(`{"cursor":null}`)
	_, invalid, err := svc.ExecuteInlineIncremental(ctx, org, ds, stmt, nil, cp)
	require.Error(t, err)
	require.Nil(t, invalid)
	require.Equal(t, 3, fixture.downloads)
}

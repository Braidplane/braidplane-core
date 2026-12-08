package datasourcessvc

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
)

func TestWriteModeReviewChecksExactSavedSource(t *testing.T) {
	const org = slug.Slug("fixture")
	stored := repods.DataSource{
		Slug: "warehouse", Type: model.DataSourceTypePostgres, ReadOnly: true, ConnectionTestRevision: 7,
		CreatedAt: time.Unix(100, 0), UpdatedAt: time.Unix(200, 0),
	}
	ds, err := toDataSourceFromRepo(&stored)
	require.NoError(t, err)
	digest := ds.WriteModeReviewDigest(org)
	require.NoError(t, checkWriteModeReview(org, &stored, digest))
	require.ErrorIs(t, checkWriteModeReview("foreign", &stored, digest), ErrConnectionTestConflict)

	for _, change := range []func(*repods.DataSource){
		func(source *repods.DataSource) { source.Slug = "replacement" },
		func(source *repods.DataSource) { source.ConnectionTestRevision++ },
		func(source *repods.DataSource) { source.CreatedAt = source.CreatedAt.Add(time.Second) },
		func(source *repods.DataSource) { source.UpdatedAt = source.UpdatedAt.Add(time.Second) },
		func(source *repods.DataSource) { source.ReadOnly = false },
		func(source *repods.DataSource) { source.IsActive = true },
	} {
		current := stored
		change(&current)
		require.ErrorIs(t, checkWriteModeReview(org, &current, digest), ErrConnectionTestConflict)
	}
}

func TestWriteModeReviewRejectsCombinedTimeoutUpdate(t *testing.T) {
	svc := service{}
	_, err := svc.Update(t.Context(), "fixture", "warehouse", model.EventActor{}, &UpdateParams{
		ReadOnlySet:              true,
		WriteModeReviewDigest:    "fixture-review",
		ConnectionTimeoutSeconds: new(30),
	})
	require.ErrorIs(t, err, ErrInvalidInput)
}

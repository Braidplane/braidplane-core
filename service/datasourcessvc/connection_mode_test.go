package datasourcessvc

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
)

func TestStaticCredentialKinds(t *testing.T) {
	for _, id := range append(model.DataSourceTypeValues(), "example/custom", "environment_secret") {
		kind, err := staticCredentialTypeForDataSource(id)
		switch id {
		case model.DataSourceTypeUnknown, model.DataSourceTypeGoogleWorkspace, "environment_secret":
			require.ErrorIs(t, err, ErrInvalidDataSourceType)
		case model.DataSourceTypeGit, model.DataSourceTypeGithub, model.DataSourceTypeGitlab:
			require.NoError(t, err)
			require.Equal(t, "git", kind.String())
		case "example/custom":
			require.NoError(t, err)
			require.Equal(t, "registered", kind.String())
		default:
			require.NoError(t, err, id)
			require.Equal(t, id.String(), kind.String())
		}
	}
}

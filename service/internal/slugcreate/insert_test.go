package slugcreate

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
)

func TestInsert(t *testing.T) {
	t.Parallel()
	taken := xerror.AlreadyExists(xerror.Project)
	other := xerror.AlreadyExists(xerror.Organization)
	for _, tt := range []struct {
		name      string
		generated bool
		firstErr  error
		retryErr  error
		wantErr   error
		attempts  int
	}{
		{"explicit conflict", false, taken, nil, taken, 1},
		{"generated available", true, nil, nil, nil, 1},
		{"unrelated conflict", true, other, nil, other, 1},
		{"generated conflict", true, taken.Detail("reserved"), nil, nil, 2},
		{"second conflict", true, taken, taken, taken, 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var attempts []slug.Slug
			got, err := Insert(t.Context(), nil, "orders", tt.generated, taken, func(_ postgres.DBTX, candidate slug.Slug) (slug.Slug, error) {
				attempts = append(attempts, candidate)
				if len(attempts) == 1 {
					return candidate, tt.firstErr
				}
				return candidate, tt.retryErr
			})
			require.ErrorIs(t, err, tt.wantErr)
			require.Len(t, attempts, tt.attempts)
			require.Equal(t, slug.Slug("orders"), attempts[0])
			if len(attempts) == 2 {
				require.Regexp(t, "^orders-[a-z0-9]{6}$", attempts[1])
			}
			require.Equal(t, attempts[len(attempts)-1], got)
		})
	}
}

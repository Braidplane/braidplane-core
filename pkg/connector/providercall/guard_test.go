package providercall

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestAdditionalCheck(t *testing.T) {
	t.Parallel()
	calls := 0
	check := func(child context.Context) error {
		calls++
		_, ok := child.Deadline()
		require.True(t, ok)
		return child.Err()
	}
	require.False(t, HasCheck(WithAdditionalCheck(t.Context(), check)))
	parent := WithCheck(t.Context(), check)
	require.True(t, HasCheck(WithAdditionalCheck(parent, nil)))
	child, cancel := context.WithTimeout(WithAdditionalCheck(parent, check), time.Minute)
	defer cancel()
	require.NoError(t, CheckDispatch(child))
	require.Equal(t, 2, calls)
	cancel()
	require.ErrorIs(t, CheckDispatch(child), context.Canceled)
	require.Equal(t, 3, calls, "a denied parent must stop the next check")
}

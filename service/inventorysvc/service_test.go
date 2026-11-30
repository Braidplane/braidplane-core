package inventorysvc

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
)

type rejectedRead struct {
	postgres.TransactionManager
	err error
}

func (txm rejectedRead) RunRead(context.Context, func(context.Context, postgres.DBTX) error) error {
	return txm.err
}

func TestInventoryPreservesTypedReadError(t *testing.T) {
	rejection := xerror.Forbidden(xerror.User)
	service := New(rejectedRead{err: rejection})
	_, err := service.Organizations(t.Context(), 20, "")

	var reported *xerror.Error
	require.ErrorAs(t, err, &reported)
	require.Same(t, rejection, reported)
}

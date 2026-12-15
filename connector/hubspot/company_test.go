package hubspot

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

type companyStub struct {
	stubClient
	calls []string
	err   error
}

func (s *companyStub) ArchiveCompany(_ context.Context, id string, _ int64) error {
	s.calls = append(s.calls, "archive "+id)
	return s.err
}

func (s *companyStub) AssociateContactCompany(_ context.Context, contact, company string, _ int64) error {
	s.calls = append(s.calls, "link "+contact+" "+company)
	return s.err
}

func TestCompanyActions(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		op, call string
		row      map[string]any
		scopes   []string
	}{
		{"archive_company", "archive 22", map[string]any{"company_id": "22"}, []string{"crm.objects.companies.write"}},
		{"associate_contact_company", "link 11 22", map[string]any{"company_id": "22", "contact_id": "11"}, []string{"crm.objects.companies.write", "crm.objects.contacts.write"}},
	} {
		t.Run(tc.op, func(t *testing.T) {
			stub := &companyStub{}
			ctx := sinkbinding.WithSinkExecution(t.Context())
			stmt := json.RawMessage(`{"type":"hubspot","object_type":"companies","operation":"` + tc.op + `","rows":"{{input}}"}`)
			run := func(ctx context.Context, scopes []string, policy string, rows any, readOnly bool) error {
				c := newWithClientAndScopes(stub, scopes)
				res, err := c.Execute(ctx, stmt, map[string]types.TypedParam{sinkbinding.Input: {Value: rows}, sinkbinding.InternalIdempotencyClass: {Value: policy}}, types.ExecutionLimits{ReadOnly: readOnly})
				require.NoError(t, err)
				return res.Error()
			}
			rows := []any{tc.row}
			for i := range tc.scopes {
				scopes := append([]string{}, tc.scopes[:i]...)
				scopes = append(scopes, tc.scopes[i+1:]...)
				require.ErrorIs(t, run(ctx, scopes, "unsafe", rows, false), xerror.Forbidden(xerror.DataSource))
			}
			require.ErrorIs(t, run(ctx, nil, "unsafe", rows, true), xerror.DataSourceReadOnly())
			require.Error(t, run(t.Context(), nil, "unsafe", rows, false))
			require.Error(t, run(ctx, nil, "idempotent_with_key", rows, false))
			for _, bad := range []any{[]any{}, []any{tc.row, tc.row}, []any{map[string]any{"company_id": 22}}, []any{map[string]any{"company_id": "22", "extra": "1"}}} {
				require.Error(t, run(ctx, nil, "unsafe", bad, false))
			}
			blocked := writegate.WithBeforeWrite(ctx, func(context.Context) error { return context.Canceled })
			require.ErrorIs(t, run(blocked, nil, "unsafe", rows, false), context.Canceled)
			require.Empty(t, stub.calls)
			require.NoError(t, run(ctx, tc.scopes, "unsafe", rows, false))
			stub.err = writegate.ErrAcknowledgementUncertain
			require.ErrorIs(t, run(ctx, nil, "unsafe", rows, false), writegate.ErrAcknowledgementUncertain)
			require.Equal(t, []string{tc.call, tc.call}, stub.calls)
		})
	}
}

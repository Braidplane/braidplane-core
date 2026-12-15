package crm

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

const linkReceipt = `{"status":"COMPLETE","results":[{"from":{"id":"11"},"to":{"id":"22"},"associationSpec":{"associationCategory":"HUBSPOT_DEFINED","associationTypeId":279}}]}`

func companyClient(t *testing.T, transport roundTripFunc) *Client {
	t.Helper()
	client := newTestClient(t, defaultBaseURL, "synthetic")
	client.client.Transport = providercall.HTTPTransport{Base: transport}
	return client
}

func TestCompanyWrites(t *testing.T) {
	t.Parallel()
	calls := 0
	c := companyClient(t, func(r *http.Request) (*http.Response, error) {
		calls++
		require.Equal(t, "Bearer synthetic", r.Header.Get("Authorization"))
		require.Nil(t, r.Body)
		status, body := 200, linkReceipt
		if calls <= 2 {
			require.Equal(t, "PUT", r.Method)
			require.Equal(t, "/crm/objects/2026-03/contacts/11/associations/default/companies/22", r.URL.RequestURI())
		} else {
			require.Equal(t, "DELETE", r.Method)
			require.Equal(t, "/crm/objects/2026-03/companies/22", r.URL.RequestURI())
			status, body = 204, ""
			if calls == 4 {
				status = 404
			}
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	for range 2 {
		require.NoError(t, c.AssociateContactCompany(t.Context(), "11", "22", 0))
	}
	require.NoError(t, c.ArchiveCompany(t.Context(), "22", 0))
	require.ErrorIs(t, c.ArchiveCompany(t.Context(), "22", 0), writegate.ErrAcknowledgementUncertain)
	require.Equal(t, 4, calls)
}

func TestCompanyWriteRefusals(t *testing.T) {
	t.Parallel()
	c := companyClient(t, func(*http.Request) (*http.Response, error) {
		t.Error("unexpected dispatch")
		return nil, io.ErrUnexpectedEOF
	})
	for _, id := range []string{"", "0", "01", "-1", "+1", " 1", "1/2", "1?x", "9223372036854775808"} {
		require.ErrorIs(t, c.ArchiveCompany(t.Context(), id, 0), xerror.InvalidInput(xerror.Query))
		require.ErrorIs(t, c.AssociateContactCompany(t.Context(), id, "22", 0), xerror.InvalidInput(xerror.Query))
		require.ErrorIs(t, c.AssociateContactCompany(t.Context(), "11", id, 0), xerror.InvalidInput(xerror.Query))
	}
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return context.Canceled })
	var denied providercall.DispatchDeniedError
	require.ErrorAs(t, c.ArchiveCompany(ctx, "22", 0), &denied)
	require.ErrorAs(t, c.AssociateContactCompany(ctx, "11", "22", 0), &denied)
}

func TestCompanyWriteFailures(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   error
	}{
		{"unauthorized", 401, `{"message":"sensitive"}`, xerror.InvalidCredentials()},
		{"forbidden", 403, `{"message":"sensitive"}`, xerror.Forbidden(xerror.DataSource)},
		{"lost", 0, "", writegate.ErrAcknowledgementUncertain},
		{"pending", 202, linkReceipt, writegate.ErrAcknowledgementUncertain},
		{"partial", 207, linkReceipt, writegate.ErrAcknowledgementUncertain},
		{"unavailable", 503, "sensitive", writegate.ErrAcknowledgementUncertain},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			c := companyClient(t, func(*http.Request) (*http.Response, error) {
				calls++
				if tc.status == 0 {
					return nil, io.ErrUnexpectedEOF
				}
				return &http.Response{StatusCode: tc.status, Body: io.NopCloser(strings.NewReader(tc.body))}, nil
			})
			for _, err := range []error{c.AssociateContactCompany(t.Context(), "11", "22", 0), c.ArchiveCompany(t.Context(), "22", 0)} {
				require.ErrorIs(t, err, tc.want)
				require.NotContains(t, err.Error(), "sensitive")
			}
			require.Equal(t, 2, calls)
		})
	}
}

func TestCompanyWriteReceipt(t *testing.T) {
	t.Parallel()
	for _, body := range []string{
		"", "{", "{}", strings.Replace(linkReceipt, "COMPLETE", "PROCESSING", 1),
		strings.Replace(linkReceipt, "11", "12", 1), strings.Replace(linkReceipt, "22", "23", 1),
		strings.Replace(linkReceipt, "279", "1", 1), strings.Replace(linkReceipt, "HUBSPOT_DEFINED", "USER_DEFINED", 1),
		`{"numErrors":1,` + linkReceipt[1:], `{"errors":[{}],` + linkReceipt[1:], linkReceipt,
	} {
		c := companyClient(t, func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
		})
		limit := int64(0)
		if body == linkReceipt {
			limit = 8
		}
		require.ErrorIs(t, c.AssociateContactCompany(t.Context(), "11", "22", limit), writegate.ErrAcknowledgementUncertain)
		require.ErrorIs(t, c.ArchiveCompany(t.Context(), "22", 0), writegate.ErrAcknowledgementUncertain)
	}
}

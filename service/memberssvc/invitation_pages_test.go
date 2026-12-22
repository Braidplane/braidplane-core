package memberssvc

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/memberinvitations"
)

func TestInvitationPagesPreserveTiesAcrossSortKeys(t *testing.T) {
	a, b, c := invitationFixture(), invitationFixture(), invitationFixture()
	a.Slug, b.Slug, c.Slug = "alpha", "bravo", "charlie"
	a.OrganizationSlug, b.OrganizationSlug, c.OrganizationSlug = "alpha-org", "bravo-org", "charlie-org"
	a.UpdatedAt = stubTime.Add(time.Minute)
	c.UpdatedAt = a.UpdatedAt
	b.UpdatedAt = a.UpdatedAt.Add(time.Nanosecond)
	b.ExpiresAt = b.ExpiresAt.Add(time.Nanosecond)
	c.Email = "Jane@example.com"
	repo := &testutil.FakeMemberInvitationsRepo{
		ListPendingByEmailFn: func(_ context.Context, _ postgres.DBTX, email string, asOf time.Time) ([]*memberinvitations.Invitation, error) {
			require.Equal(t, a.Email, email)
			require.Equal(t, stubTime, asOf)
			return []*memberinvitations.Invitation{&b, &c, &a}, nil
		},
	}
	svc := newInvitationTestService(&testutil.FakeMembersRepo{}, repo, &testutil.FakeEmailProducer{})
	for _, tc := range []struct {
		sort, value          string
		order                string
		first, second, third slug.Slug
	}{
		{model.ListSortUpdatedAt, a.UpdatedAt.Format(time.RFC3339Nano), model.ListOrderAsc, "alpha", "charlie", "bravo"},
		{model.ListSortExpiresAt, b.ExpiresAt.Format(time.RFC3339Nano), model.ListOrderDesc, "bravo", "charlie", "alpha"},
		{model.ListSortEmail, c.Email, model.ListOrderAsc, "charlie", "alpha", "bravo"},
	} {
		t.Run(tc.sort, func(t *testing.T) {
			req := model.ListRequest{Limit: 1, Order: tc.order, SortBy: tc.sort}
			first, err := svc.ListMyMemberInvitations(t.Context(), "invitee", req)
			require.NoError(t, err)
			require.Len(t, first.Items, 1)
			require.Equal(t, tc.first, first.Items[0].Slug)
			require.Equal(t, model.EncodeCursor(tc.value, tc.first.String()), first.NextCursor)
			req.Cursor = *first.NextCursor
			second, err := svc.ListMyMemberInvitations(t.Context(), "invitee", req)
			require.NoError(t, err)
			require.Len(t, second.Items, 1)
			require.Equal(t, tc.second, second.Items[0].Slug)
			require.NotNil(t, second.NextCursor)
			req.Cursor = *second.NextCursor
			third, err := svc.ListMyMemberInvitations(t.Context(), "invitee", req)
			require.NoError(t, err)
			require.Len(t, third.Items, 1)
			require.Equal(t, tc.third, third.Items[0].Slug)
			require.Nil(t, third.NextCursor)
		})
	}
	_, err := svc.ListMyMemberInvitations(t.Context(), "invitee", model.ListRequest{SortBy: model.ListSortExpiresAt, Cursor: "yesterday_alpha"})
	require.ErrorIs(t, err, xerror.InvalidInput(xerror.Cursor))
}

func TestInvitationPagesWithholdRowsOnFailure(t *testing.T) {
	failure := xerror.New(xerror.KindInternal, "MEMBERSHIP_TEST_FAILURE", "list failed")
	inv := invitationFixture()
	inv.Status = model.MemberInvitationStatusExpired
	for _, stage := range []string{"expire", "audit", "list", "account", "unavailable"} {
		t.Run(stage, func(t *testing.T) {
			events := &fakeMembersEventRecorder{}
			if stage == "audit" {
				events.err = failure
			}
			repo := &testutil.FakeMemberInvitationsRepo{
				ExpirePendingByOrganizationFn: func(_ context.Context, _ postgres.DBTX, org slug.Slug, now time.Time) ([]*memberinvitations.Invitation, error) {
					require.Equal(t, inv.OrganizationSlug, org)
					require.Equal(t, stubTime, now)
					if stage == "expire" {
						return nil, failure
					}
					return []*memberinvitations.Invitation{&inv}, nil
				},
				ListByOrganizationFn: func(context.Context, postgres.DBTX, slug.Slug, model.ListRequest) ([]*memberinvitations.Invitation, error) {
					require.Equal(t, "list", stage)
					return []*memberinvitations.Invitation{&inv}, failure
				},
				ListPendingByEmailFn: func(context.Context, postgres.DBTX, string, time.Time) ([]*memberinvitations.Invitation, error) {
					require.Equal(t, "account", stage)
					return []*memberinvitations.Invitation{&inv}, failure
				},
			}
			svc := newInvitationTestServiceWithEventRecorder(&testutil.FakeMembersRepo{}, repo, &testutil.FakeEmailProducer{}, events).(*service)
			var page model.ListResponse[model.MemberInvitation]
			var err error
			want := failure
			if stage == "account" || stage == "unavailable" {
				if stage == "unavailable" {
					svc.memberInvitationsRepo = nil
					want = xerror.Unexpected()
				}
				page, err = svc.ListMyMemberInvitations(t.Context(), "invitee", model.ListRequest{})
			} else {
				page, err = svc.ListMemberInvitations(t.Context(), "acme", model.ListRequest{})
			}
			require.ErrorIs(t, err, want)
			require.Empty(t, page)
			if stage == "audit" || stage == "list" {
				require.Len(t, events.calls, 1)
				require.Equal(t, model.EventActionExpire, events.calls[0].Action)
			} else {
				require.Empty(t, events.calls)
			}
		})
	}
}

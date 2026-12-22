package memberssvc

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/fakes"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/members"
)

func TestMembershipChangeStopsBeforeUnverifiedAdminLoss(t *testing.T) {
	for _, operation := range []string{"remove", "demote"} {
		for _, stage := range []string{"find", "count admins", "audit"} {
			t.Run(operation+"/"+stage, func(t *testing.T) {
				failure := xerror.New(xerror.KindInternal, "MEMBERSHIP_TEST_FAILURE", "membership change failed")
				events := &fakeMembersEventRecorder{}
				if stage == "audit" {
					events.err = failure
				}
				var writes []string
				repo := &testutil.FakeMembersRepo{
					FindFn: func(_ context.Context, _ postgres.DBTX, org, user slug.Slug) (*members.Member, error) {
						require.Equal(t, slug.Slug("acme"), org)
						require.Equal(t, slug.Slug("owner"), user)
						if stage == "find" {
							return nil, failure
						}
						return stubMember(user, "owner@example.com", "admin"), nil
					},
					CountByOrganizationFn: func(_ context.Context, _ postgres.DBTX, org slug.Slug) (int64, error) {
						require.Equal(t, slug.Slug("acme"), org)
						return 2, nil
					},
					CountByRoleFn: func(_ context.Context, _ postgres.DBTX, org, role slug.Slug) (int64, error) {
						require.Equal(t, slug.Slug("acme"), org)
						require.Equal(t, slug.Slug("admin"), role)
						if stage == "count admins" {
							return 0, failure
						}
						return 2, nil
					},
					DisconnectMemberGrantsFn: func(_ context.Context, _ postgres.DBTX, org, user slug.Slug) error {
						writes = append(writes, "disconnect "+org.String()+"/"+user.String())
						return nil
					},
					RemoveFn: func(_ context.Context, _ postgres.DBTX, org, user slug.Slug) error {
						writes = append(writes, "remove "+org.String()+"/"+user.String())
						return nil
					},
					UpdateFn: func(_ context.Context, _ postgres.DBTX, org, user, role slug.Slug) error {
						writes = append(writes, "update "+org.String()+"/"+user.String()+"/"+role.String())
						return nil
					},
				}
				svc := newInvitationTestServiceWithEventRecorder(repo, &testutil.FakeMemberInvitationsRepo{}, &testutil.FakeEmailProducer{}, events)
				actor := model.UserEventActor("other-admin")
				var err error
				if operation == "remove" {
					err = svc.RemoveMember(t.Context(), "acme", "owner", actor)
				} else {
					var got *model.Member
					got, err = svc.UpdateMember(t.Context(), "acme", "owner", actor, model.UpdateMember{Role: "viewer"})
					require.Nil(t, got)
				}
				require.ErrorIs(t, err, failure)
				if stage != "audit" {
					require.Empty(t, writes)
					require.Empty(t, events.calls)
					return
				}
				require.Len(t, events.calls, 1)
				require.Equal(t, slug.Slug("acme"), events.calls[0].OrgSlug)
				require.Equal(t, slug.Slug("owner"), *events.calls[0].EntitySlug)
				if operation == "remove" {
					require.Equal(t, []string{"disconnect acme/owner", "remove acme/owner"}, writes)
					require.Equal(t, model.EventActionDelete, events.calls[0].Action)
				} else {
					require.Equal(t, []string{"update acme/owner/viewer"}, writes)
					require.Equal(t, model.EventActionUpdate, events.calls[0].Action)
				}
			})
		}
	}
}

func TestMembershipChangeRejectsUnavailableDependencies(t *testing.T) {
	failure := xerror.New(xerror.KindInternal, "MEMBERSHIP_TEST_FAILURE", "lookup failed")
	repo := &testutil.FakeMembersRepo{
		FindFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*members.Member, error) {
			return nil, failure
		},
		CountByOrganizationFn: func(context.Context, postgres.DBTX, slug.Slug) (int64, error) { return 0, failure },
		DisconnectMemberGrantsFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) error {
			t.Fatal("unexpected grant disconnect")
			return nil
		},
	}
	svc := newTestService(repo).(*service)
	actor := model.UserEventActor("owner")
	input := model.NewMember{UserSlug: "invitee", Role: "viewer"}
	_, err := svc.CreateBootstrapMember(t.Context(), "acme", input)
	require.ErrorIs(t, err, failure)
	_, err = svc.UpdateMember(t.Context(), "acme", "invitee", actor, model.UpdateMember{})
	require.ErrorIs(t, err, xerror.ValidationFailed())
	repo.FindFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*members.Member, error) {
		return nil, members.ErrNotFound
	}
	svc.usersService = &fakes.UsersService{GetUserBySlugFn: func(context.Context, slug.Slug) (*model.User, error) { return nil, failure }}
	_, err = svc.CreateMember(t.Context(), "acme", actor, input)
	require.ErrorIs(t, err, failure)
	repo.FindFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*members.Member, error) {
		return stubMember("invitee", "invitee@example.com", "viewer"), nil
	}
	require.ErrorIs(t, svc.RemoveMember(t.Context(), "acme", "invitee", actor), failure)
	svc.eventProducer = nil
	repo.UpdateFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug) error { return nil }
	got, err := svc.UpdateMember(t.Context(), "acme", "invitee", actor, model.UpdateMember{Role: "viewer"})
	require.ErrorIs(t, err, xerror.Unexpected())
	require.Nil(t, got)
}

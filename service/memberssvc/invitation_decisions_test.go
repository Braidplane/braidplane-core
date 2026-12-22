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
	"github.com/Braidplane/braidplane-core/postgres/memberinvitations"
	"github.com/Braidplane/braidplane-core/postgres/members"
)

type decisionRepo struct {
	testutil.FakeMemberInvitationsRepo
	lockErr, matchErr error
}

func (r *decisionRepo) LockRecipient(context.Context, postgres.DBTX, slug.Slug) error {
	return r.lockErr
}

func (r *decisionRepo) RecipientMatches(ctx context.Context, tx postgres.DBTX, invite, user string) (bool, error) {
	if r.matchErr != nil {
		return false, r.matchErr
	}
	return r.FakeMemberInvitationsRepo.RecipientMatches(ctx, tx, invite, user)
}

func TestInvitationDecisionRejectsFailedLookups(t *testing.T) {
	failure := xerror.New(xerror.KindInternal, "MEMBERSHIP_TEST_FAILURE", "lookup failed")
	for _, action := range []string{"accept token", "decline token", "accept listed", "decline listed"} {
		for _, stage := range []string{"unknown", "read", "user", "recipient", "different email"} {
			t.Run(action+"/"+stage, func(t *testing.T) {
				inv := invitationFixture()
				want := failure
				lookup := func() (*memberinvitations.Invitation, error) {
					switch stage {
					case "unknown":
						return nil, memberinvitations.ErrNotFound
					case "read":
						return nil, failure
					default:
						return &inv, nil
					}
				}
				repo := &decisionRepo{}
				repo.MarkAcceptedFn = func(context.Context, postgres.DBTX, memberinvitations.MarkAcceptedParams) (*memberinvitations.Invitation, error) {
					t.Fatal("unexpected acceptance")
					return nil, failure
				}
				repo.MarkDeclinedFn = func(context.Context, postgres.DBTX, memberinvitations.MarkDeclinedParams) (*memberinvitations.Invitation, error) {
					t.Fatal("unexpected decline")
					return nil, failure
				}
				memberRepo := &testutil.FakeMembersRepo{CreateFn: func(context.Context, postgres.DBTX, *members.CreateParams) (*members.Member, error) {
					t.Fatal("unexpected membership creation")
					return nil, failure
				}}
				repo.FindFn = func(_ context.Context, _ postgres.DBTX, org, id slug.Slug) (*memberinvitations.Invitation, error) {
					require.Equal(t, inv.OrganizationSlug, org)
					require.Equal(t, inv.Slug, id)
					return lookup()
				}
				repo.FindByTokenHashFn = func(_ context.Context, _ postgres.DBTX, hash string) (*memberinvitations.Invitation, error) {
					require.Equal(t, hashInvitationToken("sample"), hash)
					return lookup()
				}
				events := &fakeMembersEventRecorder{}
				svc := newInvitationTestServiceWithEventRecorder(memberRepo, &repo.FakeMemberInvitationsRepo, &testutil.FakeEmailProducer{}, events).(*service)
				svc.memberInvitationsRepo = repo
				switch stage {
				case "unknown":
					want = ErrInvitationNotFound
				case "different email":
					inv.Email = "other@example.com"
					want = ErrInvitationNotFound
				case "recipient":
					repo.matchErr = failure
				case "user":
					svc.usersService = &fakes.UsersService{GetUserBySlugFn: func(context.Context, slug.Slug) (*model.User, error) { return nil, failure }}
				}
				actor := model.UserEventActor("invitee")
				var got any
				var err error
				switch action {
				case "accept token":
					got, err = svc.AcceptMemberInvitation(t.Context(), "invitee", " sample ", actor)
				case "decline token":
					got, err = svc.DeclineMemberInvitation(t.Context(), "invitee", " sample ", actor)
				case "accept listed":
					got, err = svc.AcceptMyMemberInvitation(t.Context(), "invitee", "acme", inv.Slug, actor)
				case "decline listed":
					got, err = svc.DeclineMyMemberInvitation(t.Context(), "invitee", "acme", inv.Slug, actor)
				}
				require.ErrorIs(t, err, want)
				require.Nil(t, got)
				require.Empty(t, events.calls)
			})
		}
	}
}

func TestInvitationDecisionRequiresTokenOrRecipientLock(t *testing.T) {
	svc := newInvitationTestService(&testutil.FakeMembersRepo{}, &testutil.FakeMemberInvitationsRepo{}, &testutil.FakeEmailProducer{}).(*service)
	repo := &decisionRepo{lockErr: xerror.New(xerror.KindInternal, "MEMBERSHIP_TEST_FAILURE", "lock failed")}
	svc.memberInvitationsRepo = repo
	actor := model.UserEventActor("invitee")
	_, err := svc.AcceptMemberInvitation(t.Context(), "invitee", "  ", actor)
	require.ErrorIs(t, err, xerror.ValidationFailed())
	_, err = svc.DeclineMemberInvitation(t.Context(), "invitee", "  ", actor)
	require.ErrorIs(t, err, xerror.ValidationFailed())
	_, err = svc.AcceptMyMemberInvitation(t.Context(), "invitee", "acme", "invite", actor)
	require.ErrorIs(t, err, repo.lockErr)
}

func TestInvitationAcceptanceReconcilesMembership(t *testing.T) {
	failure := xerror.New(xerror.KindInternal, "MEMBERSHIP_TEST_FAILURE", "membership unavailable")
	for _, tc := range []struct {
		name                  string
		first, create, reload error
		role                  string
		want                  error
	}{
		{"already present", nil, nil, nil, "viewer", nil},
		{"read failed", failure, nil, nil, "", failure},
		{"create failed", members.ErrNotFound, failure, nil, "", failure},
		{"same role won race", members.ErrNotFound, members.ErrAlreadyMember, nil, "viewer", nil},
		{"different role won race", members.ErrNotFound, members.ErrAlreadyMember, nil, "admin", ErrInvitationNotFound},
		{"reload failed", members.ErrNotFound, members.ErrAlreadyMember, failure, "", failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inv := invitationFixture()
			reads, creates, accepts := 0, 0, 0
			repo := &testutil.FakeMembersRepo{
				FindFn: func(_ context.Context, _ postgres.DBTX, org, user slug.Slug) (*members.Member, error) {
					require.Equal(t, inv.OrganizationSlug, org)
					require.Equal(t, slug.Slug("invitee"), user)
					reads++
					if reads == 1 && tc.first != nil {
						return nil, tc.first
					}
					if tc.reload != nil {
						return nil, tc.reload
					}
					return stubMember(user, inv.Email, tc.role), nil
				},
				CreateFn: func(_ context.Context, _ postgres.DBTX, p *members.CreateParams) (*members.Member, error) {
					creates++
					require.Equal(t, inv.OrganizationSlug, p.OrganizationSlug)
					require.Equal(t, slug.Slug("invitee"), p.UserSlug)
					require.Equal(t, inv.RoleSlug, p.RoleSlug)
					return nil, tc.create
				},
			}
			invitations := &testutil.FakeMemberInvitationsRepo{
				FindFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*memberinvitations.Invitation, error) {
					return &inv, nil
				},
				MarkAcceptedFn: func(_ context.Context, _ postgres.DBTX, p memberinvitations.MarkAcceptedParams) (*memberinvitations.Invitation, error) {
					accepts++
					require.Equal(t, memberinvitations.MarkAcceptedParams{OrganizationSlug: "acme", InvitationSlug: inv.Slug, AcceptedUserSlug: "invitee", AcceptedAt: stubTime}, p)
					inv.Status = model.MemberInvitationStatusAccepted
					inv.AcceptedUserSlug = &p.AcceptedUserSlug
					return &inv, nil
				},
			}
			events := &fakeMembersEventRecorder{}
			svc := newInvitationTestServiceWithEventRecorder(repo, invitations, &testutil.FakeEmailProducer{}, events)
			got, err := svc.AcceptMyMemberInvitation(t.Context(), "invitee", "acme", inv.Slug, model.UserEventActor("invitee"))
			if tc.create != nil {
				require.Equal(t, 1, creates)
			} else {
				require.Zero(t, creates)
			}
			if xerror.Is(tc.create, members.ErrAlreadyMember) {
				require.Equal(t, 2, reads)
			} else {
				require.Equal(t, 1, reads)
			}
			if tc.want != nil {
				require.ErrorIs(t, err, tc.want)
				require.Nil(t, got)
				require.Zero(t, accepts)
				require.Empty(t, events.calls)
				return
			}
			require.NoError(t, err)
			require.Equal(t, 1, accepts)
			require.Equal(t, slug.Slug("invitee"), got.Member.UserSlug)
			require.Equal(t, inv.RoleSlug, got.Member.Role)
			require.Equal(t, model.MemberInvitationStatusAccepted, got.Invitation.Status)
			require.Len(t, events.calls, 1)
			requireMemberInvitationEvent(t, events.calls[0], "acme", "invitee", got.Invitation, model.EventActionAccept)
		})
	}
}

func TestInvitationAcceptanceRetryHonorsOriginalRecipient(t *testing.T) {
	inv := invitationFixture()
	inv.Status = model.MemberInvitationStatusAccepted
	user := slug.Slug("other")
	inv.AcceptedUserSlug = &user
	failure := xerror.New(xerror.KindInternal, "MEMBERSHIP_TEST_FAILURE", "retry failed")
	events := &fakeMembersEventRecorder{}
	repo := &testutil.FakeMembersRepo{}
	invitations := &testutil.FakeMemberInvitationsRepo{FindFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*memberinvitations.Invitation, error) {
		return &inv, nil
	}}
	base := newInvitationTestServiceWithEventRecorder(repo, invitations, &testutil.FakeEmailProducer{}, events).(*service)
	retries := 0
	svc := New(base.txm, repo, invitations, base.orgsRepo, base.rolesService, base.usersService, base.emailProducer, base.eventProducer, base.frontendURL, base.clock,
		WithInvitationAccepted(func(_ context.Context, _ postgres.DBTX, row *memberinvitations.Invitation, u model.User, retry bool) error {
			require.True(t, retry)
			require.Equal(t, inv, *row)
			require.Equal(t, user, u.Slug)
			retries++
			return failure
		}))
	accept := func(want error) {
		t.Helper()
		got, err := svc.AcceptMyMemberInvitation(t.Context(), "invitee", "acme", inv.Slug, model.UserEventActor("invitee"))
		require.ErrorIs(t, err, want)
		require.Nil(t, got)
	}
	accept(ErrInvitationNotFound)
	user = "invitee"
	repo.FindFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*members.Member, error) {
		return nil, members.ErrNotFound
	}
	accept(members.ErrNotFound)
	repo.FindFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*members.Member, error) {
		return stubMember(user, inv.Email, "viewer"), nil
	}
	accept(failure)
	require.Equal(t, 1, retries)
	require.Empty(t, events.calls)
}

func TestInvitationDeclineRepeatAndConflict(t *testing.T) {
	inv := invitationFixture()
	writes := 0
	repo := &testutil.FakeMemberInvitationsRepo{
		FindFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*memberinvitations.Invitation, error) {
			return &inv, nil
		},
		MarkDeclinedFn: func(_ context.Context, _ postgres.DBTX, p memberinvitations.MarkDeclinedParams) (*memberinvitations.Invitation, error) {
			require.Equal(t, memberinvitations.MarkDeclinedParams{OrganizationSlug: "acme", InvitationSlug: inv.Slug, DeclinedAt: stubTime}, p)
			writes++
			inv.Status = model.MemberInvitationStatusDeclined
			inv.DeclinedAt = &p.DeclinedAt
			return &inv, nil
		},
	}
	events := &fakeMembersEventRecorder{}
	svc := newInvitationTestServiceWithEventRecorder(&testutil.FakeMembersRepo{}, repo, &testutil.FakeEmailProducer{}, events)
	decline := func() (*model.MemberInvitation, error) {
		return svc.DeclineMyMemberInvitation(t.Context(), "invitee", "acme", inv.Slug, model.UserEventActor("invitee"))
	}
	first, err := decline()
	require.NoError(t, err)
	require.Equal(t, model.MemberInvitationStatusDeclined, first.Status)
	again, err := decline()
	require.NoError(t, err)
	require.Equal(t, first, again)
	inv.Status = model.MemberInvitationStatusRevoked
	_, err = decline()
	require.ErrorIs(t, err, ErrInvitationNotFound)
	require.Equal(t, 1, writes)
	require.Len(t, events.calls, 1)
	requireMemberInvitationEvent(t, events.calls[0], "acme", "invitee", *first, model.EventActionDecline)
}

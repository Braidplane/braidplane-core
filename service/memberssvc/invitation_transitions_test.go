package memberssvc

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/fakes"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/memberinvitations"
	"github.com/Braidplane/braidplane-core/postgres/members"
	"github.com/Braidplane/braidplane-core/postgres/organizations"
)

func TestInvitationExpiryAtDeadline(t *testing.T) {
	for _, operation := range []string{"accept", "decline", "resend", "revoke", "get", "replace"} {
		for _, stage := range []string{"write fails", "audit fails", "expired"} {
			t.Run(operation+"/"+stage, func(t *testing.T) {
				inv := invitationFixture()
				inv.ExpiresAt = stubTime
				failure := xerror.New(xerror.KindInternal, "MEMBERSHIP_TEST_FAILURE", "expiration failed")
				events := &fakeMembersEventRecorder{}
				if stage == "audit fails" {
					events.err = failure
				}
				writes, creates := 0, 0
				repo := &testutil.FakeMemberInvitationsRepo{
					FindFn: func(_ context.Context, _ postgres.DBTX, org, id slug.Slug) (*memberinvitations.Invitation, error) {
						require.Equal(t, inv.OrganizationSlug, org)
						require.Equal(t, inv.Slug, id)
						return &inv, nil
					},
					FindPendingByEmailFn: func(_ context.Context, _ postgres.DBTX, org slug.Slug, email string) (*memberinvitations.Invitation, error) {
						require.Equal(t, inv.OrganizationSlug, org)
						require.Equal(t, inv.Email, email)
						return &inv, nil
					},
					MarkExpiredFn: func(_ context.Context, _ postgres.DBTX, p memberinvitations.MarkExpiredParams) (*memberinvitations.Invitation, error) {
						writes++
						require.Equal(t, memberinvitations.MarkExpiredParams{OrganizationSlug: "acme", InvitationSlug: inv.Slug, ExpiredAt: stubTime}, p)
						if stage == "write fails" {
							return nil, failure
						}
						inv.Status = model.MemberInvitationStatusExpired
						inv.ExpiredAt = &p.ExpiredAt
						return &inv, nil
					},
					CreateFn: func(context.Context, postgres.DBTX, memberinvitations.CreateParams) (*memberinvitations.Invitation, error) {
						creates++
						require.Equal(t, "expired", stage)
						require.Equal(t, model.MemberInvitationStatusExpired, inv.Status)
						require.Len(t, events.calls, 1)
						return nil, memberinvitations.ErrAlreadyPending
					},
				}
				mail := &testutil.FakeEmailProducer{}
				svc := newInvitationTestServiceWithEventRecorder(&testutil.FakeMembersRepo{}, repo, mail, events)
				actor := model.UserEventActor("owner")
				invitee := model.UserEventActor("invitee")
				var got *model.MemberInvitation
				var err, want error
				switch operation {
				case "accept":
					result, acceptErr := svc.AcceptMyMemberInvitation(t.Context(), "invitee", "acme", inv.Slug, invitee)
					require.Nil(t, result)
					err, want = acceptErr, ErrInvitationNotFound
				case "decline":
					got, err = svc.DeclineMyMemberInvitation(t.Context(), "invitee", "acme", inv.Slug, invitee)
					want = ErrInvitationNotFound
				case "resend":
					got, err = svc.ResendMemberInvitation(t.Context(), "acme", inv.Slug, actor)
					want = ErrInvitationExpired
				case "revoke":
					got, err = svc.RevokeMemberInvitation(t.Context(), "acme", inv.Slug, actor)
				case "get":
					got, err = svc.GetMemberInvitation(t.Context(), "acme", inv.Slug)
				case "replace":
					got, err = svc.CreateMemberInvitation(t.Context(), "acme", "owner", actor, model.NewMemberInvitation{Email: inv.Email, Role: "viewer"})
					want = ErrInvitationPending
				}
				require.Equal(t, 1, writes)
				if operation == "replace" && stage == "expired" {
					require.Equal(t, 1, creates)
				} else {
					require.Zero(t, creates)
				}
				require.Zero(t, mail.EnqueueMemberInvitationCalls)
				if stage != "expired" {
					want = failure
				}
				require.ErrorIs(t, err, want)
				if stage == "expired" && (operation == "resend" || operation == "revoke" || operation == "get") {
					require.Equal(t, model.MemberInvitationStatusExpired, got.Status)
					require.Equal(t, &stubTime, got.ExpiredAt)
				} else {
					require.Nil(t, got)
				}
				if stage == "write fails" {
					require.Empty(t, events.calls)
					return
				}
				require.Len(t, events.calls, 1)
				event := events.calls[0]
				require.Equal(t, model.EventActionExpire, event.Action)
				require.Equal(t, inv.OrganizationSlug, event.OrgSlug)
				require.Equal(t, &inv.Slug, event.EntitySlug)
				if operation == "get" {
					require.Equal(t, model.EventActorTypeSystem, event.ActorType)
					return
				}
				user := slug.Slug("owner")
				if operation == "accept" || operation == "decline" {
					user = "invitee"
				}
				requireMemberInvitationEvent(t, event, "acme", user, *toMemberInvitation(&inv), model.EventActionExpire)
			})
		}
	}
}

func TestInvitationTransitionRequiresWriteAndAudit(t *testing.T) {
	for _, operation := range []string{"accept", "decline", "resend", "revoke", "create"} {
		for _, stage := range []string{"write", "audit", "email"} {
			if stage == "email" && operation != "resend" && operation != "create" {
				continue
			}
			t.Run(operation+"/"+stage, func(t *testing.T) {
				inv := invitationFixture()
				failure := xerror.New(xerror.KindInternal, "MEMBERSHIP_TEST_FAILURE", "transition failed")
				events := &fakeMembersEventRecorder{}
				mail := &testutil.FakeEmailProducer{}
				if stage == "audit" {
					events.err = failure
				}
				if stage == "email" {
					mail.EnqueueMemberInvitationFn = func(context.Context, postgres.DBTX, model.MemberInvitationEmail, string, string) (queue.QueuedJob, error) {
						return queue.QueuedJob{}, failure
					}
				}
				writes := 0
				write := func(name string) (*memberinvitations.Invitation, error) {
					require.Equal(t, operation, name)
					writes++
					if stage == "write" {
						return nil, failure
					}
					return &inv, nil
				}
				repo := &testutil.FakeMemberInvitationsRepo{
					FindFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*memberinvitations.Invitation, error) {
						return &inv, nil
					},
					CreateFn: func(context.Context, postgres.DBTX, memberinvitations.CreateParams) (*memberinvitations.Invitation, error) {
						return write("create")
					},
					RefreshTokenFn: func(context.Context, postgres.DBTX, memberinvitations.RefreshTokenParams) (*memberinvitations.Invitation, error) {
						return write("resend")
					},
					MarkRevokedFn: func(context.Context, postgres.DBTX, memberinvitations.MarkRevokedParams) (*memberinvitations.Invitation, error) {
						inv.Status = model.MemberInvitationStatusRevoked
						return write("revoke")
					},
					MarkDeclinedFn: func(context.Context, postgres.DBTX, memberinvitations.MarkDeclinedParams) (*memberinvitations.Invitation, error) {
						inv.Status = model.MemberInvitationStatusDeclined
						return write("decline")
					},
					MarkAcceptedFn: func(context.Context, postgres.DBTX, memberinvitations.MarkAcceptedParams) (*memberinvitations.Invitation, error) {
						inv.Status = model.MemberInvitationStatusAccepted
						return write("accept")
					},
				}
				memberRepo := &testutil.FakeMembersRepo{FindFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*members.Member, error) {
					return stubMember("invitee", inv.Email, "viewer"), nil
				}}
				svc := newInvitationTestServiceWithEventRecorder(memberRepo, repo, mail, events)
				actor := model.UserEventActor("owner")
				var got any
				var err error
				var action model.EventAction
				switch operation {
				case "accept":
					action = model.EventActionAccept
					got, err = svc.AcceptMyMemberInvitation(t.Context(), "invitee", "acme", inv.Slug, model.UserEventActor("invitee"))
				case "decline":
					action = model.EventActionDecline
					got, err = svc.DeclineMyMemberInvitation(t.Context(), "invitee", "acme", inv.Slug, model.UserEventActor("invitee"))
				case "resend":
					action = model.EventActionRefresh
					got, err = svc.ResendMemberInvitation(t.Context(), "acme", inv.Slug, actor)
				case "revoke":
					action = model.EventActionRevoke
					got, err = svc.RevokeMemberInvitation(t.Context(), "acme", inv.Slug, actor)
				case "create":
					action = model.EventActionCreate
					got, err = svc.CreateMemberInvitation(t.Context(), "acme", "owner", actor, model.NewMemberInvitation{Email: inv.Email, Role: "viewer"})
				}
				require.ErrorIs(t, err, failure)
				require.Nil(t, got)
				require.Equal(t, 1, writes)
				if stage != "write" && (operation == "resend" || operation == "create") {
					require.Equal(t, 1, mail.EnqueueMemberInvitationCalls)
				} else {
					require.Zero(t, mail.EnqueueMemberInvitationCalls)
				}
				if stage == "audit" {
					require.Len(t, events.calls, 1)
					require.Equal(t, action, events.calls[0].Action)
					require.Equal(t, inv.OrganizationSlug, events.calls[0].OrgSlug)
				} else {
					require.Empty(t, events.calls)
				}
			})
		}
	}
}

func TestInvitationDeliveryRejectsIncompleteContext(t *testing.T) {
	failure := xerror.New(xerror.KindInternal, "MEMBERSHIP_TEST_FAILURE", "lookup unavailable")
	for _, stage := range []string{"organization", "inviter", "unattributed", "revoked", "invitation", "membership", "pending"} {
		t.Run(stage, func(t *testing.T) {
			inv := invitationFixture()
			repo := &testutil.FakeMemberInvitationsRepo{FindFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*memberinvitations.Invitation, error) {
				if stage == "invitation" {
					return nil, failure
				}
				return &inv, nil
			}}
			events := &fakeMembersEventRecorder{}
			mail := &testutil.FakeEmailProducer{}
			memberRepo := &testutil.FakeMembersRepo{}
			svc := newInvitationTestServiceWithEventRecorder(memberRepo, repo, mail, events).(*service)
			actor := model.UserEventActor("owner")
			want := failure
			switch stage {
			case "organization":
				svc.orgsRepo = &testutil.FakeOrgsRepo{FindBySlugFn: func(context.Context, postgres.DBTX, slug.Slug) (*organizations.Organization, error) {
					return nil, failure
				}}
			case "inviter":
				svc.usersService = &fakes.UsersService{GetUserBySlugFn: func(context.Context, slug.Slug) (*model.User, error) { return nil, failure }}
			case "unattributed":
				inv.InvitedByUserSlug = nil
				want = xerror.Unexpected()
			case "revoked":
				inv.Status = model.MemberInvitationStatusRevoked
				want = ErrInvitationNotPending
			case "membership":
				memberRepo.FindByEmailFn = func(context.Context, postgres.DBTX, slug.Slug, string) (*members.Member, error) { return nil, failure }
			case "pending":
				repo.FindPendingByEmailFn = func(context.Context, postgres.DBTX, slug.Slug, string) (*memberinvitations.Invitation, error) {
					return nil, failure
				}
			}
			if stage == "organization" || stage == "inviter" || stage == "membership" || stage == "pending" {
				got, err := svc.CreateMemberInvitation(t.Context(), "acme", "owner", actor, model.NewMemberInvitation{Email: inv.Email, Role: "viewer"})
				require.ErrorIs(t, err, want)
				require.Nil(t, got)
			}
			if stage != "membership" && stage != "pending" {
				got, err := svc.ResendMemberInvitation(t.Context(), "acme", inv.Slug, actor)
				require.ErrorIs(t, err, want)
				require.Nil(t, got)
			}
			if stage == "invitation" {
				_, err := svc.GetMemberInvitation(t.Context(), "acme", inv.Slug)
				require.ErrorIs(t, err, failure)
				_, err = svc.RevokeMemberInvitation(t.Context(), "acme", inv.Slug, actor)
				require.ErrorIs(t, err, failure)
			}
			require.Empty(t, events.calls)
			require.Zero(t, mail.EnqueueMemberInvitationCalls)
		})
	}
}

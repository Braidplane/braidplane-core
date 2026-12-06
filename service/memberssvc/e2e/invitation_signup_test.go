package e2e

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/testutil/fakes"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/memberinvitations"
	"github.com/Braidplane/braidplane-core/postgres/members"
	"github.com/Braidplane/braidplane-core/postgres/organizations"
	"github.com/Braidplane/braidplane-core/postgres/users"
	"github.com/Braidplane/braidplane-core/service/memberssvc"
	"github.com/Braidplane/braidplane-core/service/userssvc"
)

func TestInvitationSignupAndAcceptance(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	pool := e2edb.OpenIsolatedPostgresPool(t, "invitation signup")
	_, err := pool.Exec(ctx, `INSERT INTO organizations (slug, name) VALUES ('invited-org', 'Invited organization');
		INSERT INTO roles (organization_id, slug, name)
		SELECT id, 'viewer', 'Viewer' FROM organizations WHERE slug = 'invited-org'`)
	require.NoError(t, err)

	txm := postgres.NewTransactionManager(pool)
	userRepo := users.NewRepository()
	memberRepo := members.NewRepository()
	invitations := memberinvitations.NewRepository()
	mail := &testutil.FakeEmailProducer{}
	userService := userssvc.New(txm, &testutil.FakeHasher{}, userRepo, mail, nil, "https://app.example.com",
		userssvc.WithInvitationSignup(invitations))
	roleService := &fakes.RolesService{GetRoleFn: func(context.Context, slug.Slug, slug.Slug) (*model.OrgRole, error) {
		return &model.OrgRole{Slug: "viewer"}, nil
	}}
	memberService := memberssvc.New(txm, memberRepo, invitations, organizations.NewRepository(), roleService,
		userService, mail, eventtest.NewProducer(nil), "https://app.example.com", nil)

	const org = slug.Slug("invited-org")
	const password = "fixture-Passphrase-295!"
	const email = "invitee@example.com"
	inviter, err := userRepo.CreateUser(ctx, pool, &users.CreateParams{
		Slug: "inviter", FullName: "Fixture Inviter", Email: "inviter@example.com", Role: model.RoleUser, Locale: "en",
	})
	require.NoError(t, err)
	inviterActor := model.UserEventActor(inviter.Slug)
	invite := func(email string) (*model.MemberInvitation, string) {
		t.Helper()
		invitation, err := memberService.CreateMemberInvitation(ctx, org, inviter.Slug, inviterActor,
			model.NewMemberInvitation{Email: email, Role: "viewer"})
		require.NoError(t, err)
		return invitation, mail.LastMemberInvitationToken
	}
	register := func(email, token string) (*model.User, error) {
		return userService.CreateUser(ctx, model.NewUser{
			FullName: "Fixture Invitee", Email: email, Password: password, Role: model.RoleUser,
			Locale: "en", InvitationToken: token,
		})
	}

	invitation, originalToken := invite(email)
	_, err = memberService.ResendMemberInvitation(ctx, org, invitation.Slug, inviterActor)
	require.NoError(t, err)
	token := mail.LastMemberInvitationToken
	expired, expiredToken := invite("expired@example.com")
	_, err = pool.Exec(ctx, `UPDATE organization_member_invitations SET expires_at = $2 WHERE slug = $1`, expired.Slug, time.Now().UTC().Add(-time.Minute))
	require.NoError(t, err)
	require.NoError(t, txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		_, err := tx.Exec(ctx, "SET LOCAL TIME ZONE 'Europe/Warsaw'")
		require.NoError(t, err)
		assertIndexRoundTrip(t, func(req model.ListRequest) (model.ListResponse[model.MemberInvitation], error) {
			return memberService.ListMemberInvitations(ctx, org, req)
		})
		return nil
	}))
	for _, tc := range []struct{ name, email, token string }{
		{"rotated", email, originalToken},
		{"unknown", email, "unknown-token"},
		{"wrong email", "mismatch@example.com", token},
		{"expired", "expired@example.com", expiredToken},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := register(tc.email, tc.token)
			require.ErrorIs(t, err, userssvc.ErrSignupInvitationUnavailable)
			require.Nil(t, result)
		})
	}
	require.Zero(t, mail.EnqueueEmailVerificationCalls)

	start := make(chan struct{})
	var signup sync.WaitGroup
	results := make(chan *model.User, 2)
	errors := make(chan error, 2)
	for _, address := range []string{email, strings.ToUpper(email)} {
		signup.Go(func() {
			<-start
			user, err := register(address, token)
			results <- user
			errors <- err
		})
	}
	close(start)
	signup.Wait()
	require.NoError(t, <-errors)
	require.NoError(t, <-errors)
	first, second := <-results, <-results
	if first == nil {
		first, second = second, first
	}
	require.NotNil(t, first)
	require.Nil(t, second)
	require.Equal(t, email, first.Email)
	require.True(t, first.VerifiedAt.IsZero())
	require.Equal(t, 1, mail.EnqueueEmailVerificationCalls)
	verificationCode := mail.LastEmailVerificationToken

	actor := model.UserEventActor(first.Slug)
	_, err = memberService.AcceptMemberInvitation(ctx, first.Slug, token, actor)
	require.ErrorIs(t, err, xerror.EmailNotVerified())
	_, err = userService.LoginUser(ctx, email, password)
	require.ErrorIs(t, err, userssvc.ErrEmailNotVerified)

	_, err = memberService.RevokeMemberInvitation(ctx, org, invitation.Slug, inviterActor)
	require.NoError(t, err)
	_, err = register(email, token)
	require.ErrorIs(t, err, userssvc.ErrSignupInvitationUnavailable)
	require.ErrorIs(t, userService.VerifyEmail(ctx, verificationCode), userssvc.ErrInvalidToken)

	invitation, token = invite(email)
	_, err = pool.Exec(ctx, `UPDATE roles SET deleted_at = NOW() WHERE slug = 'viewer'`)
	require.NoError(t, err)
	_, err = register(email, token)
	require.ErrorIs(t, err, userssvc.ErrSignupInvitationUnavailable)
	require.ErrorIs(t, userService.VerifyEmail(ctx, verificationCode), userssvc.ErrInvalidToken)
	_, err = pool.Exec(ctx, `UPDATE roles SET deleted_at = NULL WHERE slug = 'viewer'`)
	require.NoError(t, err)
	require.NoError(t, userService.VerifyEmail(ctx, verificationCode))
	require.ErrorIs(t, userService.VerifyEmail(ctx, verificationCode), userssvc.ErrInvalidToken)
	_, err = userService.LoginUser(ctx, "İnvitee@example.com", password)
	require.NoError(t, err)
	require.NoError(t, userService.RequestPasswordReset(ctx, "Invitee@example.com"))
	require.Equal(t, first.Slug, mail.LastPasswordResetUser.Slug)
	_, err = register("Invitee@example.com", "")
	require.ErrorIs(t, err, userssvc.ErrEmailAlreadyExists)
	_, err = userService.LoginOrCreateOIDCUser(ctx, &model.OIDCUserInfo{
		Email: "Invitee@example.com", Provider: "google", ProviderID: "fixture-oidc", Name: "Fixture Invitee",
	})
	require.ErrorIs(t, err, userssvc.ErrEmailAlreadyExists)
	_, err = memberRepo.Find(ctx, pool, org, first.Slug)
	require.ErrorIs(t, err, members.ErrNotFound)

	// Account closure can still lock the invitation while acceptance waits for the recipient.
	closure, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = closure.Rollback(context.Background()) }()
	var closurePID int
	require.NoError(t, closure.QueryRow(ctx, `SELECT pg_backend_pid() FROM users WHERE slug = $1 FOR UPDATE`, first.Slug).Scan(&closurePID))
	waitCtx, stopWaiting := context.WithCancel(ctx)
	defer stopWaiting()
	waiting := make(chan error, 1)
	go func() {
		_, err := memberService.AcceptMemberInvitation(waitCtx, first.Slug, token, actor)
		waiting <- err
	}()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var blocked bool
		assert.NoError(c, pool.QueryRow(ctx, `SELECT EXISTS (
			SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND $1 = ANY(pg_blocking_pids(pid))
		)`, closurePID).Scan(&blocked))
		assert.True(c, blocked)
	}, 3*time.Second, 20*time.Millisecond)
	_, err = closure.Exec(ctx, `SELECT id FROM organization_member_invitations WHERE slug = $1 FOR UPDATE NOWAIT`, invitation.Slug)
	require.NoError(t, err)
	stopWaiting()
	require.ErrorIs(t, <-waiting, context.Canceled)
	require.NoError(t, closure.Rollback(ctx))

	start = make(chan struct{})
	var acceptance sync.WaitGroup
	accepts := make(chan *model.MemberInvitationAcceptance, 2)
	acceptance.Go(func() {
		<-start
		result, err := memberService.AcceptMemberInvitation(ctx, first.Slug, token, actor)
		accepts <- result
		errors <- err
	})
	acceptance.Go(func() {
		<-start
		result, err := memberService.AcceptMyMemberInvitation(ctx, first.Slug, org, invitation.Slug, actor)
		accepts <- result
		errors <- err
	})
	close(start)
	acceptance.Wait()
	for range 2 {
		require.NoError(t, <-errors)
		result := <-accepts
		require.Equal(t, model.MemberInvitationStatusAccepted, result.Invitation.Status)
		require.Equal(t, slug.Slug("viewer"), result.Member.Role)
	}
	count, err := memberRepo.CountByOrganization(ctx, pool, org)
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	_, err = register(email, token)
	require.ErrorIs(t, err, userssvc.ErrSignupInvitationUnavailable)

	const existing = slug.Slug("already-exists")
	_, err = pool.Exec(ctx, `INSERT INTO users (slug, email, password, role) VALUES ($1, 'Existing@example.com', $2, 'user')`, existing, password)
	require.NoError(t, err)
	require.NoError(t, userRepo.MarkEmailAsVerified(ctx, pool, existing, time.Now().UTC()))
	_, err = userService.LoginUser(ctx, "Existing@example.com", password)
	require.NoError(t, err)
	_, token = invite("existing@example.com")
	result, err := register("existing@example.com", token)
	require.NoError(t, err)
	require.Nil(t, result)
	require.Equal(t, 1, mail.EnqueueEmailVerificationCalls)
	accepted, err := memberService.AcceptMemberInvitation(ctx, existing, token, model.UserEventActor(existing))
	require.NoError(t, err)
	require.Equal(t, existing, accepted.Member.UserSlug)
	require.NoError(t, txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		_, err := tx.Exec(ctx, "SET LOCAL TIME ZONE 'Europe/Warsaw'")
		require.NoError(t, err)
		assertIndexRoundTrip(t, func(req model.ListRequest) (model.ListResponse[model.Member], error) {
			return memberService.ListMembers(ctx, org, req)
		})
		return nil
	}))

	// Legacy case collisions retain exact login and recovery without an ambiguous fallback.
	const legacy = slug.Slug("legacy-duplicate")
	_, err = pool.Exec(ctx, `INSERT INTO users (slug, email, password, role, verified_at)
		VALUES ($1, 'existing@example.com', $2, 'user', $3)`, legacy, password, time.Now().UTC())
	require.NoError(t, err)
	matched, err := userService.LoginUser(ctx, "Existing@example.com", password)
	require.NoError(t, err)
	require.Equal(t, existing, matched.Slug)
	matched, err = userService.LoginUser(ctx, "existing@example.com", password)
	require.NoError(t, err)
	require.Equal(t, legacy, matched.Slug)
	_, err = userService.LoginUser(ctx, "EXISTING@example.com", password)
	require.ErrorIs(t, err, userssvc.ErrInvalidUsernameOrPassword)

	const legacyInviteEmail = "\u1c89case@example.com"
	const normalizedInviteEmail = "\u1c8acase@example.com"
	unicodeInvite, token := invite(legacyInviteEmail)
	require.Equal(t, normalizedInviteEmail, unicodeInvite.Email)
	_, err = pool.Exec(ctx, `UPDATE organization_member_invitations SET email = $2 WHERE slug = $1`, unicodeInvite.Slug, legacyInviteEmail)
	require.NoError(t, err)
	unicodeUser, err := register(legacyInviteEmail, token)
	require.NoError(t, err)
	require.Equal(t, normalizedInviteEmail, unicodeUser.Email)
	require.NoError(t, userService.VerifyEmail(ctx, mail.LastEmailVerificationToken))
	pending, err := memberService.ListMyMemberInvitations(ctx, unicodeUser.Slug, model.ListRequest{})
	require.NoError(t, err)
	require.Len(t, pending.Items, 1)
	require.Equal(t, unicodeInvite.Slug, pending.Items[0].Slug)
	_, err = memberService.AcceptMemberInvitation(ctx, unicodeUser.Slug, token, model.UserEventActor(unicodeUser.Slug))
	require.NoError(t, err)
}

func assertIndexRoundTrip[T any](t *testing.T, list func(model.ListRequest) (model.ListResponse[T], error)) {
	t.Helper()
	first, err := list(model.ListRequest{Limit: 1})
	require.NoError(t, err)
	require.Len(t, first.Items, 1)
	require.True(t, first.HasMore)
	require.NotNil(t, first.NextCursor)
	require.Nil(t, first.PrevCursor)
	last, err := list(model.ListRequest{Limit: 1, Cursor: *first.NextCursor})
	require.NoError(t, err)
	require.Len(t, last.Items, 1)
	require.NotEqual(t, first.Items, last.Items)
	require.False(t, last.HasMore)
	require.Nil(t, last.NextCursor)
	require.NotNil(t, last.PrevCursor)
	back, err := list(model.ListRequest{Limit: 1, Cursor: *last.PrevCursor, Direction: model.ListDirectionPrev})
	require.NoError(t, err)
	require.Equal(t, first, back)
	fromEnd, err := list(model.ListRequest{Limit: 1, Direction: model.ListDirectionPrev})
	require.NoError(t, err)
	require.Equal(t, last, fromEnd)
}

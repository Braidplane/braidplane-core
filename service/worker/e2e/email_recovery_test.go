package e2e

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/service/email"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	"github.com/Braidplane/braidplane-core/service/worker/producer"
)

func TestWorkerHostEmailRecoveryPacesBacklogAndSendsFreshVerification(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL and River")
	}

	ctx := t.Context()
	pool := openWorkerE2EPool(t)
	emailQueue := uniqueWorkerE2EQueue(jobs.EmailQueue)
	user := workerE2EUser(t, pool, "email-recovery")
	enqueuer, err := queue.NewEnqueueOnly(pool)
	require.NoError(t, err)
	mailProducer, err := producer.NewEmailProducerForQueue(queue.NewEnqueuer(enqueuer), workerE2ETokenCipher(t), emailQueue)
	require.NoError(t, err)

	prefix := uniqueWorkerE2ELink("verify")
	expiredLink := prefix + "/expired"
	expired := enqueueEmailVerificationInTx(t, pool, mailProducer, user, expiredLink, "expired-code", false)
	var priority int
	require.NoError(t, pool.QueryRow(ctx, `SELECT priority FROM river_job WHERE id = $1`, expired.ID).Scan(&priority))
	require.Equal(t, 1, priority)

	_, err = pool.Exec(ctx, `UPDATE river_job SET created_at = NOW() - INTERVAL '2 days',
		args = args - 'verification_expires_at' WHERE id = $1`, expired.ID)
	require.NoError(t, err)

	const backlogSize = 8
	for i := range backlogSize {
		link := fmt.Sprintf("%s/retry/%d", prefix, i)
		retry := enqueueEmailVerificationInTx(t, pool, mailProducer, user, link, "backlog-code", false)
		_, err := pool.Exec(ctx, `UPDATE river_job SET attempt = 1, state = 'running' WHERE id = $1`, retry.ID)
		require.NoError(t, err)
		_, err = pool.Exec(ctx, `UPDATE river_job SET state = 'available' WHERE id = $1`, retry.ID)
		require.NoError(t, err)
	}

	sends := make(chan recoveryEmail, backlogSize+2)
	_, _, _ = newWorkerE2EHarness(t, pool, recoveryEmailService{sent: sends},
		noopPipelineGitExecutor{}, workerE2EQueues{email: emailQueue})

	nextSend := func() recoveryEmail {
		t.Helper()
		select {
		case sent := <-sends:
			return sent
		case <-time.After(12 * time.Second):
			t.Fatal("queue did not send a verification email")
			return recoveryEmail{}
		}
	}
	firstRetry := nextSend()
	require.Contains(t, firstRetry.link, "/retry/")

	freshLink := prefix + "/fresh"
	freshQueued := enqueueEmailVerificationInTx(t, pool, mailProducer, user, freshLink, "fresh-code", false)
	require.Equal(t, freshLink, nextSend().link)
	fresh := waitForRiverJobState(t, ctx, pool, emailQueue, jobs.EmailSendArgs{}.Kind(), map[string]any{"link": freshLink}, "completed")
	require.Equal(t, 1, fresh.attempt)
	require.NoError(t, pool.QueryRow(ctx, `SELECT priority FROM river_job WHERE id = $1`, freshQueued.ID).Scan(&priority))
	require.Equal(t, 2, priority)

	secondRetry := nextSend()
	require.Contains(t, secondRetry.link, "/retry/")
	require.GreaterOrEqual(t, secondRetry.at.Sub(firstRetry.at), 4900*time.Millisecond)

	skipped := waitForRiverJobState(t, ctx, pool, emailQueue, jobs.EmailSendArgs{}.Kind(), map[string]any{"link": expiredLink}, "cancelled")
	require.Contains(t, skipped.errorsJSON, "EMAIL_VERIFICATION_EXPIRED")
}

type recoveryEmail struct {
	link string
	at   time.Time
}

type recoveryEmailService struct {
	email.Service
	sent chan<- recoveryEmail
}

func (s recoveryEmailService) EmailVerification(ctx context.Context, _ *model.User, link, _, _ string) error {
	select {
	case s.sent <- recoveryEmail{link: link, at: time.Now()}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

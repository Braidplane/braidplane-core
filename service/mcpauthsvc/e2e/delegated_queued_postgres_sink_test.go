package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinewebhooksvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

func checkQueuedPostgresSink(t *testing.T, db, provider, executorDB *pgxpool.Pool, stack *datasourcee2e.Stack,
	info *pgx.ConnConfig, config []byte, queuedExecutor *queriessvc.ConnectorExecutor, pipelines pipelinesvc.Service,
	webhooks *pipelinewebhooksvc.Service, webhookCipher crypto.CredentialCipher,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	ctx := t.Context()
	_, err := provider.Exec(ctx, "CREATE TABLE queued_write_fixture (value text NOT NULL)")
	require.NoError(t, err)
	_, err = provider.Exec(ctx, "GRANT INSERT, SELECT ON queued_write_fixture TO "+pgx.Identifier{info.User}.Sanitize())
	require.NoError(t, err)
	fixture := queuedSQLSinkFixture{
		kind: model.DataSourceTypePostgres, credentialType: credentialssvc.StaticCredentialTypePostgres,
		pipelineID: 9725, config: config, username: info.User, password: info.Password,
		upstream: net.JoinHostPort(info.Host, strconv.Itoa(int(info.Port))),
		read:     "SELECT 'synthetic-sink-row'::text AS value", replayRead: "SELECT 'synthetic-sink-row-' || CAST(CAST({{count}} AS bigint) AS text) AS value",
		relay: relayPostgresSink, replayWrite: queuedSinkInsert + " RETURNING value", replayReturning: true,
		countWrites: func(ctx context.Context) (int, error) {
			var count int
			err := provider.QueryRow(ctx, "SELECT count(*) FROM queued_write_fixture").Scan(&count)
			return count, err
		},
	}
	checkQueuedSQLSink(t, db, executorDB, stack, fixture, queuedExecutor, pipelines, webhooks, webhookCipher, request, issueToken)
}

const postgresSinkExecutorExitCode = 83

type postgresSinkExecutorInput struct {
	DatabaseURL string
	RequestID   uuid.UUID
}

func exitPostgresSinkExecutor(t *testing.T, ctx context.Context, db *pgxpool.Pool, id uuid.UUID) {
	t.Helper()
	input, err := json.Marshal(postgresSinkExecutorInput{DatabaseURL: db.Config().ConnString(), RequestID: id})
	require.NoError(t, err)
	executable, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.CommandContext(ctx, executable, "-test.short", "-test.run=^TestPostgresSinkExecutorProcess$")
	cmd.Env = append(os.Environ(), "BRAIDPLANE_POSTGRES_SINK_EXECUTOR_FIXTURE=1")
	cmd.Stdin = bytes.NewReader(input)
	output, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, "%s", output)
	require.Equal(t, postgresSinkExecutorExitCode, exit.ExitCode(), "%s", output)
}

func TestPostgresSinkExecutorProcess(t *testing.T) {
	if os.Getenv("BRAIDPLANE_POSTGRES_SINK_EXECUTOR_FIXTURE") != "1" {
		t.Skip("subprocess for the delegated PostgreSQL sink fixture")
	}
	var input postgresSinkExecutorInput
	require.NoError(t, json.NewDecoder(os.Stdin).Decode(&input))
	config, err := pgxpool.ParseConfig(input.DatabaseURL)
	require.NoError(t, err)
	config.ConnConfig.RuntimeParams["role"] = "core_308_fixture_executor"
	pool, err := pgxpool.NewWithConfig(t.Context(), config)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	admission := testutil.FakeOperationAdmission{WithOperationFn: func(ctx context.Context, _, source slug.Slug, execute func(context.Context) error) error {
		require.Equal(t, slug.Slug("postgres-sink-provider"), source)
		if err := execute(ctx); err != nil {
			return err
		}
		// Exit after the real connector operation and before the broker stores the response.
		os.Exit(postgresSinkExecutorExitCode)
		return nil
	}}
	executor, err := executionbroker.New(postgres.NewTransactionManager(pool), cipher, executionbroker.NewPollerDispatcher(),
		12*time.Second, connector.NewConnectorWithTransportPolicy(connector.NewConnector, true), slog.New(slog.DiscardHandler), admission)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, executor.Close()) })
	_, err = executor.Process(t.Context(), input.RequestID)
	require.NoError(t, err)
	t.Fatal("executor never reached the exit point")
}

func relayPostgresSink(t *testing.T, client, server net.Conn, proxy *queuedSQLProxy, returnedRows *atomic.Int32, phase string, revoke func() error) {
	t.Helper()
	if !forwardPostgresStartup(server, client) {
		return
	}
	clientDone := make(chan struct{})
	go func() {
		defer close(clientDone)
		defer func() { _ = server.Close() }()
		relayPostgresFrames(server, client, func(kind byte, _ []byte) bool {
			if kind == 'E' {
				proxy.statements.Add(1)
			}
			return false
		})
	}()
	inserted := false
	relayPostgresFrames(client, server, func(kind byte, payload []byte) bool {
		if kind == 'D' {
			returnedRows.Add(1)
		}
		if kind == '1' && phase == "revoked-after-prepare" {
			if err := revoke(); err != nil {
				t.Errorf("revoke queued authority: %v", err)
				return true
			}
		}
		if kind == 'Z' && inserted && phase == "revoked-after-commit" && bytes.Equal(payload, []byte{'I'}) {
			inserted = false
			if err := revoke(); err != nil {
				t.Errorf("revoke queued authority: %v", err)
				return true
			}
		}
		if kind != 'C' || !bytes.HasPrefix(payload, []byte("INSERT ")) {
			return false
		}
		inserted = true
		proxy.rows.Add(1)
		if phase == "lost-ack" {
			// Wait for implicit commit and withhold the command and transaction acknowledgements.
			committed := false
			relayPostgresFrames(io.Discard, server, func(kind byte, payload []byte) bool {
				committed = kind == 'Z' && bytes.Equal(payload, []byte{'I'})
				return committed
			})
			if !committed {
				t.Error("PostgreSQL closed before reaching the idle transaction state")
			}
			_ = client.Close()
			return true
		}
		return false
	})
	_ = client.Close()
	<-clientDone
}

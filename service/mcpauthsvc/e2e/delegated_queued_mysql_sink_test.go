package e2e

import (
	"context"
	"database/sql"
	"net"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/depsports"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
)

func newQueuedMySQLSinkFixture(t *testing.T, config []byte) queuedSQLSinkFixture {
	t.Helper()
	connection := mysqldriver.NewConfig()
	connection.User = "braidplane"
	connection.Passwd = queuedMySQLSource().password
	connection.Net = "tcp"
	connection.Addr = net.JoinHostPort("127.0.0.1", strconv.Itoa(depsports.MySQLConnectorPort()))
	connection.DBName = "braidplane"
	connection.Timeout = 5 * time.Second
	driver, err := mysqldriver.NewConnector(connection)
	require.NoError(t, err)
	provider := sql.OpenDB(driver)
	t.Cleanup(func() { require.NoError(t, provider.Close()) })
	_, err = provider.ExecContext(t.Context(), "CREATE TABLE queued_write_fixture (value VARCHAR(255) NOT NULL) ENGINE=InnoDB")
	require.NoError(t, err)
	_, err = provider.ExecContext(t.Context(), "CREATE TABLE queued_update_fixture (id INT PRIMARY KEY, value VARCHAR(255)) ENGINE=InnoDB")
	require.NoError(t, err)
	_, err = provider.ExecContext(t.Context(), "INSERT INTO queued_update_fixture (id) VALUES (1), (2), (3), (4)")
	require.NoError(t, err)
	return queuedSQLSinkFixture{
		kind: model.DataSourceTypeMySQL, credentialType: credentialssvc.StaticCredentialTypeMySQL,
		pipelineID: 9727, config: config, username: connection.User, password: connection.Passwd, upstream: connection.Addr,
		read: "SELECT 'synthetic-sink-row' AS value", replayRead: "SELECT CONCAT('synthetic-sink-row-', {{count}}) AS value",
		replayWrite: "UPDATE queued_update_fixture SET value = (SELECT value FROM input) WHERE value IS NULL ORDER BY id LIMIT 1",
		relay:       relayMySQLSink,
		countWrites: func(ctx context.Context) (int, error) {
			var count int
			err := provider.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM queued_write_fixture) +
                (SELECT count(value) FROM queued_update_fixture)`).Scan(&count)
			return count, err
		},
	}
}

func relayMySQLSink(t *testing.T, client, server net.Conn, proxy *queuedSQLProxy, _ *atomic.Int32, phase string, revoke func() error) {
	t.Helper()
	const comStmtPrepare, comStmtExecute = 0x16, 0x17
	clientDone := make(chan struct{})
	var awaitingReply atomic.Uint32
	go func() {
		defer close(clientDone)
		defer func() { _ = server.Close() }()
		relayMySQLPackets(server, client, func(sequence byte, payload []byte) bool {
			if sequence != 0 || len(payload) == 0 {
				return false
			}
			switch payload[0] {
			case comStmtPrepare:
				proxy.prepares.Add(1)
				awaitingReply.Store(comStmtPrepare)
			case comStmtExecute:
				proxy.statements.Add(1)
				awaitingReply.Store(comStmtExecute)
			}
			return false
		})
	}()
	relayMySQLPackets(client, server, func(sequence byte, payload []byte) bool {
		if sequence != 1 {
			return false
		}
		command := awaitingReply.Swap(0)
		if command == 0 {
			return false
		}
		if len(payload) == 0 || payload[0] != 0x00 {
			t.Errorf("MySQL returned a non-OK response to command %#x: %x", command, payload)
			return true
		}
		if command == comStmtExecute {
			proxy.rows.Add(1)
			if phase == "lost-ack" {
				// Close before the relay can forward the server's OK packet.
				_ = client.Close()
				return true
			}
		}
		if command == comStmtPrepare && phase == "revoked-after-prepare" || command == comStmtExecute && phase == "revoked-after-commit" {
			if err := revoke(); err != nil {
				t.Errorf("revoke queued authority: %v", err)
				return true
			}
		}
		return false
	})
	_ = client.Close()
	<-clientDone
}

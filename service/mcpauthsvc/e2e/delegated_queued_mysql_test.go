package e2e

import (
	"bytes"
	"context"
	"io"
	"net"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/Braidplane/braidplane-core/pkg/depsports"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
)

const queuedMySQLRow = "synthetic-queued-mysql-first-row"

func queuedMySQLSource() queuedSQLSource {
	return queuedSQLSource{
		kind: model.DataSourceTypeMySQL, pipelineID: 9723, slug: "mysql-provider",
		password: "braidplanepass", marker: queuedMySQLRow, openProxy: newQueuedMySQLProxy,
	}
}

func newQueuedMySQLProxy(t *testing.T, ctx context.Context, change string, revoke func() error) *queuedSQLProxy {
	t.Helper()
	upstream := net.JoinHostPort("127.0.0.1", strconv.Itoa(depsports.MySQLConnectorPort()))
	return newQueuedSQLProxy(t, ctx, upstream, func(proxy *queuedSQLProxy, client, server net.Conn) {
		clientDone := make(chan struct{})
		var revokeOnReply atomic.Bool
		go func() {
			defer close(clientDone)
			defer func() { _ = server.Close() }()
			relayMySQLPackets(server, client, func(sequence byte, payload []byte) bool {
				if sequence != 0 || len(payload) == 0 {
					return false
				}
				const comQuery, comStmtPrepare, comStmtExecute = 0x03, 0x16, 0x17
				switch payload[0] {
				case comQuery:
					if bytes.EqualFold(payload[1:], []byte("START TRANSACTION READ ONLY")) {
						proxy.begins.Add(1)
						revokeOnReply.Store(change == "begin")
					}
					if bytes.Contains(payload[1:], []byte(queuedMySQLRow)) {
						proxy.statements.Add(1)
					}
				case comStmtPrepare:
					proxy.prepares.Add(1)
					revokeOnReply.Store(change == "prepare")
				case comStmtExecute:
					proxy.statements.Add(1)
				}
				return false
			})
		}()
		relayMySQLPackets(client, server, func(sequence byte, payload []byte) bool {
			acknowledged := sequence == 1 && revokeOnReply.Swap(false)
			if acknowledged && (len(payload) == 0 || payload[0] != 0) {
				t.Error("MySQL did not acknowledge the transaction start or prepare")
				return true
			}
			firstRow := bytes.Contains(payload, []byte(queuedMySQLRow)) && proxy.rows.Add(1) == 1
			if acknowledged || firstRow && change == "result" {
				if err := revoke(); err != nil {
					t.Errorf("revoke queued authority: %v", err)
					return true
				}
			}
			return firstRow && change == "truncated"
		})
		_ = client.Close()
		<-clientDone
	})
}

// The loopback fixture uses plaintext MySQL framing to cut a response after a complete row.
func relayMySQLPackets(dst io.Writer, src io.Reader, stopAfter func(byte, []byte) bool) {
	var header [4]byte
	for {
		if _, err := io.ReadFull(src, header[:]); err != nil {
			return
		}
		length := int(header[0]) | int(header[1])<<8 | int(header[2])<<16
		payload := make([]byte, length)
		if _, err := io.ReadFull(src, payload); err != nil {
			return
		}
		stop := stopAfter(header[3], payload)
		if _, err := dst.Write(header[:]); err != nil {
			return
		}
		if _, err := dst.Write(payload); err != nil || stop {
			return
		}
	}
}

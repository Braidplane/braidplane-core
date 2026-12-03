package e2e

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
)

const queuedPostgresRow = "synthetic-queued-postgres-first-row"

func queuedPostgresSource(info *pgx.ConnConfig) queuedSQLSource {
	upstream := net.JoinHostPort(info.Host, strconv.Itoa(int(info.Port)))
	return queuedSQLSource{
		kind: model.DataSourceTypePostgres, pipelineID: 9724, slug: "postgres-provider",
		password: info.Password, marker: queuedPostgresRow,
		openProxy: func(t *testing.T, ctx context.Context, change string, revoke func() error) *queuedSQLProxy {
			t.Helper()
			return newQueuedSQLProxy(t, ctx, upstream, func(proxy *queuedSQLProxy, client, server net.Conn) {
				relayQueuedPostgres(t, client, server, proxy, change, revoke)
			})
		},
	}
}

func relayQueuedPostgres(t *testing.T, client, server net.Conn, proxy *queuedSQLProxy, change string, revoke func() error) {
	t.Helper()
	if !forwardPostgresStartup(server, client) {
		return
	}
	clientDone := make(chan struct{})
	var begin, prepare atomic.Bool
	go func() {
		defer close(clientDone)
		defer func() { _ = server.Close() }()
		relayPostgresFrames(server, client, func(kind byte, payload []byte) bool {
			switch kind {
			case 'Q':
				if bytes.EqualFold(bytes.TrimRight(payload, "\x00"), []byte("begin read only")) {
					proxy.begins.Add(1)
					begin.Store(change == "begin")
				}
			case 'P':
				if bytes.Contains(payload, []byte(queuedPostgresRow)) {
					proxy.prepares.Add(1)
					prepare.Store(change == "prepare")
				}
			case 'E':
				proxy.statements.Add(1)
			}
			return false
		})
	}()
	relayPostgresFrames(client, server, func(kind byte, payload []byte) bool {
		acknowledged := kind == 'C' && bytes.Equal(payload, []byte("BEGIN\x00")) && begin.Swap(false) || kind == '1' && prepare.Swap(false)
		firstRow := kind == 'D' && bytes.Contains(payload, []byte(queuedPostgresRow)) && proxy.rows.Add(1) == 1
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
}

func forwardPostgresStartup(server, client net.Conn) bool {
	var startup [4]byte
	if _, err := io.ReadFull(client, startup[:]); err != nil {
		return false
	}
	length := binary.BigEndian.Uint32(startup[:])
	if length < 8 || length > 16<<20 {
		return false
	}
	if _, err := server.Write(startup[:]); err != nil {
		return false
	}
	_, err := io.CopyN(server, client, int64(length)-int64(len(startup)))
	return err == nil
}

// The fixture relays plaintext PostgreSQL frames and can stop after a complete DataRow.
func relayPostgresFrames(dst io.Writer, src io.Reader, stopAfter func(byte, []byte) bool) {
	var header [5]byte
	for {
		if _, err := io.ReadFull(src, header[:]); err != nil {
			return
		}
		length := binary.BigEndian.Uint32(header[1:])
		if length < 4 || length > 16<<20 {
			return
		}
		payload := make([]byte, length-4)
		if _, err := io.ReadFull(src, payload); err != nil {
			return
		}
		stop := stopAfter(header[0], payload)
		if _, err := dst.Write(header[:]); err != nil {
			return
		}
		if _, err := dst.Write(payload); err != nil || stop {
			return
		}
	}
}

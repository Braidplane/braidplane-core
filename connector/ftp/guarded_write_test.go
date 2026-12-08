package ftp

import (
	"bufio"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/remotefile"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
)

func TestGuardedFTPSStoreRequiresFinalReply(t *testing.T) {
	t.Parallel()
	fixture := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(fixture.Close)
	for _, finalReply := range []bool{true, false} {
		t.Run(fmt.Sprintf("final=%t", finalReply), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			control, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
			require.NoError(t, err)
			defer func() { _ = control.Close() }()
			passive, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
			require.NoError(t, err)
			defer func() { _ = passive.Close() }()
			received := make(chan string, 1)
			go serveGuardedFTPSStore(t, ctx, control, passive, fixture.TLS.Clone(), finalReply, received)
			guard := providercall.WithCheck(ctx, func(context.Context) error { return nil })
			tlsConfig := transportsecurity.TLS("127.0.0.1")
			tlsConfig.RootCAs = fixture.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
			conn, err := dialFTP(guard, Config{Host: "127.0.0.1", Port: control.Addr().(*net.TCPAddr).Port, AllowPrivateHosts: true},
				Credentials{Username: "synthetic", Password: "synthetic"}, tlsConfig)
			require.NoError(t, err)
			defer func() { require.NoError(t, conn.Close()) }()
			result, err := (ftpProvider{connector: conn}).WriteFile(guard, remotefile.WriteRequest{
				Target: "/exports/target.csv", Content: []byte("fixture upload"),
			})
			if finalReply {
				require.NoError(t, err)
				require.Equal(t, len("fixture upload"), result.WrittenBytes)
			} else {
				require.ErrorIs(t, err, writegate.ErrAcknowledgementUncertain)
				require.Nil(t, result)
			}
			select {
			case body := <-received:
				require.Equal(t, "fixture upload", body)
			case <-ctx.Done():
				t.Fatal("FTPS fixture did not receive the upload")
			}
		})
	}
}

func serveGuardedFTPSStore(t *testing.T, ctx context.Context, control, passive net.Listener, config *tls.Config, finalReply bool, received chan<- string) {
	t.Helper()
	raw, err := control.Accept()
	if err != nil {
		t.Errorf("accept control socket: %v", err)
		return
	}
	defer func() { _ = raw.Close() }()
	deadline, _ := ctx.Deadline()
	_ = raw.SetDeadline(deadline)
	_, _ = fmt.Fprint(raw, "220 test FTP\r\n")
	line, err := bufio.NewReader(raw).ReadString('\n')
	if err != nil || line != "AUTH TLS\r\n" {
		t.Errorf("expected explicit TLS upgrade: %q, %v", line, err)
		return
	}
	_, _ = fmt.Fprint(raw, "234 begin TLS\r\n")
	secure := tls.Server(raw, config)
	reply := func(response string) { _, _ = fmt.Fprint(secure, response+"\r\n") }
	input := bufio.NewReader(secure)
	for {
		line, err := input.ReadString('\n')
		if err != nil {
			t.Errorf("read FTP command: %v", err)
			return
		}
		command, arg, _ := strings.Cut(strings.TrimSpace(line), " ")
		switch command {
		case "USER":
			reply("331 need password")
		case "PASS":
			reply("230 logged in")
		case "FEAT":
			reply("211 no features")
		case "PBSZ", "PROT", "TYPE":
			reply("200 ready")
		case "SIZE":
			reply("502 SIZE unavailable")
		case "EPSV":
			reply(fmt.Sprintf("229 passive (|||%d|)", passive.Addr().(*net.TCPAddr).Port))
		case "RETR":
			data, err := passive.Accept()
			if err != nil {
				t.Errorf("accept inspection socket: %v", err)
				return
			}
			_ = data.Close()
			reply("550 File not found")
		case "STOR":
			if arg != "/exports/target.csv" {
				t.Errorf("unexpected FTPS target %q", arg)
				return
			}
			data, err := passive.Accept()
			if err != nil {
				t.Errorf("accept data socket: %v", err)
				return
			}
			defer func() { _ = data.Close() }()
			_ = data.SetDeadline(deadline)
			reply("150 transfer starting")
			body, err := io.ReadAll(tls.Server(data, config))
			if err != nil {
				t.Errorf("receive FTPS upload: %v", err)
				return
			}
			received <- string(body)
			if finalReply {
				reply("226 transfer complete")
			}
			return
		default:
			t.Errorf("unexpected FTPS command %s", command)
			return
		}
	}
}

package ftp

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/remotefile"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	filepayload "github.com/Braidplane/braidplane-core/pkg/payload/file"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestStreamingWriteReportsRenameOutcome(t *testing.T) {
	for _, stage := range []string{"RNTO-disconnect", "RNTO-timeout", "RNTO-reject", "RNTO-revoked"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			connector, reached, _ := newCancellationFTP(t, t.Context(), stage)
			t.Cleanup(func() { _ = connector.Close() })
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			authorityLost := xerror.Forbidden(xerror.DataSource).Detail("fixture authority expired")
			if stage == "RNTO-revoked" {
				ctx = providercall.WithCheck(ctx, func(context.Context) error {
					select {
					case <-reached:
						return authorityLost
					default:
						return nil
					}
				})
			}
			body := "synthetic staged bytes"
			_, err := (ftpProvider{connector}).WriteFileFrom(ctx, remotefile.StreamWriteRequest{
				Target: "/fixture", Body: strings.NewReader(body), Overwrite: true,
				Reference: filepayload.Reference{SizeBytes: int64(len(body)), SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(body)))},
			})
			if stage == "RNTO-reject" {
				require.ErrorIs(t, err, xerror.ExecutionFailed())
				require.Contains(t, xerror.PublicDetail(err), "FTP server rejected the rename")
			} else {
				var outer *xerror.Error
				require.ErrorAs(t, err, &outer)
				require.Equal(t, writegate.ErrAcknowledgementUncertain.Code(), outer.Code())
				require.Contains(t, xerror.PublicDetail(err), "Compare the destination with the source before retrying")
			}
			if stage == "RNTO-revoked" {
				require.ErrorIs(t, err, authorityLost)
			}
			select {
			case <-reached:
			default:
				t.Fatal("FTP fixture did not reach the expected rename or cleanup command")
			}
		})
	}
}

func TestStreamingReadCancellationInterruptsBlockedData(t *testing.T) {
	connector, reached, release := newCancellationFTP(t, t.Context(), "RETR-data")
	defer func() { _ = connector.Close() }()
	defer release()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := (ftpProvider{connector}).ReadFileTo(ctx, "/fixture", 64, io.Discard)
		done <- err
	}()
	select {
	case <-reached:
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not reach the FTP data stall")
	}
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("cancellation did not interrupt the FTP stream")
	}
	require.Error(t, connector.TestConnection(t.Context()))
}

func TestStreamingReadPreservesSizeErrorWhenFinalReplyStalls(t *testing.T) {
	connector, reached, release := newCancellationFTP(t, t.Context(), "RETR-size-final")
	defer func() { _ = connector.Close() }()
	defer release()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := (ftpProvider{connector}).ReadFileTo(ctx, "/fixture", 1, io.Discard)
		done <- err
	}()
	select {
	case <-reached:
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not reach the FTP final reply stall")
	}
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, xerror.ExecutionResponseSizeExceeded())
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("cancellation did not interrupt the FTP final reply")
	}
}

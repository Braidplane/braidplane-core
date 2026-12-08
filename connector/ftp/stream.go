package ftp

import (
	"context"
	"io"
	"net/textproto"
	"path"
	"time"

	ftpclient "github.com/jlaffaye/ftp"

	"github.com/Braidplane/braidplane-core/connector/remotefile"
	"github.com/Braidplane/braidplane-core/pkg/connector/filestream"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func (p ftpProvider) ReadFileTo(ctx context.Context, target string, maxBytes int64, dst io.Writer) (metadata *filestream.Metadata, retErr error) {
	finish, err := p.connector.beginOperation(ctx)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err := xerror.Join(finish(), providercall.Check(ctx)); err != nil {
			metadata, retErr = nil, xerror.ExecutionFailed().With(xerror.Join(retErr, err))
		}
	}()
	response, err := p.connector.conn.Retr(target)
	if err != nil {
		return nil, xerror.ExecutionFailed().With(err)
	}
	metadata, copyErr := filestream.Copy(ctx, dst, response, maxBytes)
	closeErr := response.Close()
	if closeErr != nil {
		_ = p.connector.closeSockets()
	}
	if err := xerror.Join(copyErr, closeErr); err != nil {
		return nil, xerror.ExecutionFailed().With(err)
	}
	return metadata, nil
}

func (p ftpProvider) WriteFileFrom(ctx context.Context, req remotefile.StreamWriteRequest) (int64, error) {
	// FTP has no atomic conditional rename; refuse a racy no-overwrite promise.
	if !req.Overwrite {
		return 0, xerror.Unsupported(xerror.DataSource).WithPublicDetail("FTP streaming writes require overwrite; atomic no-overwrite publication is unavailable.")
	}
	verified, err := filestream.NewVerifiedReader(ctx, req.Body, req.Reference.SizeBytes, req.Reference.SHA256)
	if err != nil {
		return 0, err
	}
	if err := p.connector.writeStagedFile(ctx, context.WithoutCancel(ctx), req.Target, verified); err != nil {
		return 0, err
	}
	return req.Reference.SizeBytes, nil
}

func (c *Connector) writeStagedFile(ctx, cleanupCtx context.Context, target string, content io.Reader) (retErr error) {
	finish, err := c.beginOperation(ctx)
	if err != nil {
		return err
	}
	guarded := providercall.HasCheck(ctx)
	var staged, published, renameUncertain bool
	defer func() {
		if err := xerror.Join(finish(), providercall.Check(ctx)); err != nil {
			if renameUncertain {
				retErr = writegate.ErrAcknowledgementUncertain.With(xerror.Join(retErr, err)).
					WithPublicDetail(xerror.PublicDetail(retErr))
				return
			}
			if guarded && published {
				err = xerror.Join(writegate.ErrAcknowledgementUncertain, err)
			}
			retErr = xerror.ExecutionFailed().With(xerror.Join(retErr, err))
		}
	}()
	if err := ctx.Err(); err != nil {
		return xerror.ExecutionFailed().With(err)
	}
	temporary := path.Join(path.Dir(target), ".braidplane-stream-"+uuid.New().String()+".part")
	defer func() {
		if published || renameUncertain || guarded && !staged || cleanupCtx.Err() != nil {
			return
		}
		if err := c.deleteTemporaryFile(cleanupCtx, temporary); err != nil {
			if guarded {
				retErr = writegate.ErrAcknowledgementUncertain.With(xerror.Join(retErr, err))
				return
			}
			retErr = xerror.ExecutionFailed().With(xerror.Join(retErr, err)).WithPublicDetail("FTP temporary-file cleanup failed; inspect partial uploads before recovery.")
		}
	}()
	staged, err = c.storeFile(ctx, temporary, content)
	if err != nil {
		return xerror.ExecutionFailed().With(err)
	}
	staged = true
	if err := ctx.Err(); err != nil {
		return xerror.ExecutionFailed().With(err)
	}
	if err := c.conn.Rename(temporary, target); err != nil {
		if !ftpRenameRejected(err) {
			// A failed exchange can follow a completed rename. Deleting the temporary name cannot resolve it.
			renameUncertain = true
			_ = c.closeSockets()
			return writegate.ErrAcknowledgementUncertain.With(err).
				WithPublicDetail("FTP server did not acknowledge the rename. Compare the destination with the source before retrying.")
		}
		return xerror.ExecutionFailed().With(err).WithPublicDetail("FTP server rejected the rename. Check destination permissions and server settings before retrying.")
	}
	published = true
	return nil
}

func ftpRenameRejected(err error) bool {
	var reply *textproto.Error
	if !xerror.As(err, &reply) {
		return false
	}
	switch reply.Code {
	case ftpclient.StatusFileActionIgnored, ftpclient.StatusFileUnavailable, ftpclient.StatusBadFileName,
		ftpclient.StatusBadCommand, ftpclient.StatusBadArguments, ftpclient.StatusNotImplemented,
		ftpclient.StatusBadSequence, ftpclient.StatusNotImplementedParameter, ftpclient.StatusNotLoggedIn,
		ftpclient.StatusStorNeedAccount:
		return true
	default:
		return false
	}
}

func (c *Connector) deleteTemporaryFile(ctx context.Context, temporary string) error {
	// An interrupted transfer may have closed the original session. Recheck before reconnecting.
	cleanupCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := providercall.Check(cleanupCtx); err != nil {
		return err
	}
	cleanup, err := dialFTP(cleanupCtx, c.config, c.credentials, c.tlsConfig)
	if err != nil {
		return err
	}
	finish, err := cleanup.beginOperation(cleanupCtx)
	if err != nil {
		return xerror.Join(err, cleanup.Close())
	}
	return xerror.Join(cleanup.conn.Delete(temporary), finish(), cleanup.Close())
}

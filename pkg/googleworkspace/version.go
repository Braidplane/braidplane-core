package googleworkspace

import (
	"context"
	"net/http"
	"strings"

	"google.golang.org/api/drive/v3"

	workspace "github.com/Braidplane/braidplane-core/pkg/connector/googleworkspace"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// SelectedReadVersion checks the exact file on each call, including when a
// previous run saw the same version. Drive versions cover the whole file.
// They cannot identify which rows changed or pin a subsequent content read.
func (c *Client) SelectedReadVersion(ctx context.Context, s workspace.Statement, limits Limits) (int64, error) {
	if err := s.Validate(); err != nil {
		return 0, err
	}
	if err := c.CheckAccess(false); err != nil {
		return 0, err
	}
	id := s.FileID
	mime := s.NativeMIMEType()
	if s.Resource == "spreadsheet" {
		id = s.SpreadsheetID
		mime = "application/vnd.google-apps.spreadsheet"
	}
	if s.Operation != "read" || id == "root" || id == "" {
		return 0, xerror.SourceQueryInvalid().Detail("Choose one selected Workspace file to read")
	}
	f, err := read(ctx, limits, func(ctx context.Context) (*drive.File, error) {
		return c.drive.Files.Get(id).SupportsAllDrives(true).Fields("id,mimeType,version,trashed,capabilities(canDownload)").Context(ctx).Do()
	})
	if err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := providercall.Check(ctx); err != nil {
		return 0, err
	}
	if f == nil || f.HTTPStatusCode != http.StatusOK || f.Id != id || f.Version <= 0 || f.MimeType == "" {
		return 0, xerror.ExecutionFailed().Detail("Expected the selected Google file and its current version")
	}
	if f.Trashed || f.Capabilities == nil || !f.Capabilities.CanDownload {
		return 0, xerror.Forbidden(xerror.DataSource).Detail("Google no longer allows the selected file read")
	}
	if (mime != "" && f.MimeType != mime) || (s.Resource == "file" && strings.HasPrefix(f.MimeType, "application/vnd.google-apps.")) {
		return 0, xerror.SourceQueryInvalid().Detail("The selected file type does not match the read")
	}
	return f.Version, nil
}

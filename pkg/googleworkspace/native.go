package googleworkspace

import (
	"context"
	"encoding/json"
	"net/http"

	"google.golang.org/api/docs/v1"
	"google.golang.org/api/drive/v3"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/slides/v1"

	workspace "github.com/Braidplane/braidplane-core/pkg/connector/googleworkspace"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/googleclient"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// ReadNative retains the native structure, including every Google Docs tab.
func (c *Client) ReadNative(ctx context.Context, resource, id string, limits Limits) (json.RawMessage, error) {
	if err := c.CheckAccess(false); err != nil {
		return nil, err
	}
	if resource == "document" {
		doc, err := read(ctx, limits, func(ctx context.Context) (*docs.Document, error) {
			return c.docs.Documents.Get(id).IncludeTabsContent(true).Context(ctx).Do()
		})
		if err != nil {
			return nil, err
		}
		if doc == nil || doc.DocumentId != id {
			return nil, xerror.ExecutionFailed().Detail("Google returned another document")
		}
		return json.Marshal(doc)
	}
	presentation, err := read(ctx, limits, func(ctx context.Context) (*slides.Presentation, error) {
		return c.slides.Presentations.Get(id).Context(ctx).Do()
	})
	if err != nil {
		return nil, err
	}
	if presentation == nil || presentation.PresentationId != id {
		return nil, xerror.ExecutionFailed().Detail("Google returned another presentation")
	}
	return json.Marshal(presentation)
}

// CreateNative uses Drive so the blank file is created directly in the selected folder.
func (c *Client) CreateNative(ctx context.Context, folder, name, mimeType string, limits Limits) (*workspace.File, error) {
	if err := c.CheckAccess(true); err != nil {
		return nil, err
	}
	ctx, cancel := operationContext(ctx, limits)
	defer cancel()
	fields := fileFields
	guarded := providercall.HasCheck(ctx)
	if guarded {
		if err := validateDriveUploadTarget("", folder); err != nil {
			return nil, err
		}
		fields += ",parents"
	}
	f, err := c.drive.Files.Create(&drive.File{Name: name, Parents: []string{folder}, MimeType: mimeType}).SupportsAllDrives(true).Fields(googleapi.Field(fields)).Context(ctx).Do()
	if err != nil {
		googleclient.LogError(ctx, err)
		return nil, nativeWriteError(ctx, err)
	}
	confirmed := f != nil && workspace.ValidateID(f.Id) == nil && f.MimeType == mimeType && f.Name == name &&
		(!guarded || !f.Trashed && f.Id != "root" && f.Id != folder && len(f.Parents) == 1 && f.Parents[0] == folder)
	if err := confirmNativeWrite(ctx, confirmed, "Native create outcome is ambiguous; inspect the folder before replay"); err != nil {
		return nil, err
	}
	return fileMetadata(f), nil
}

// ReplaceNative exposes only a single literal, case-sensitive replacement request.
func (c *Client) ReplaceNative(ctx context.Context, resource, id, match, text string, limits Limits) (int64, error) {
	if err := c.CheckAccess(true); err != nil {
		return 0, err
	}
	ctx, cancel := operationContext(ctx, limits)
	defer cancel()
	if providercall.HasCheck(ctx) && (workspace.ValidateID(id) != nil || id == "root") {
		return 0, xerror.DestinationConstraintViolation().WithPublicDetail("The native update requires an exact saved file ID.")
	}
	var changed int64
	var confirmed bool
	if resource == "document" {
		replace := &docs.ReplaceAllTextRequest{
			ContainsText: &docs.SubstringMatchCriteria{Text: match, MatchCase: true}, ReplaceText: text, ForceSendFields: []string{"ReplaceText"},
		}
		request := &docs.BatchUpdateDocumentRequest{Requests: []*docs.Request{{ReplaceAllText: replace}}}
		response, err := c.docs.Documents.BatchUpdate(id, request).Context(ctx).Do()
		if err != nil {
			googleclient.LogError(ctx, err)
			return 0, nativeWriteError(ctx, err)
		}
		confirmed = response != nil && response.DocumentId == id && len(response.Replies) == 1 && response.Replies[0] != nil && response.Replies[0].ReplaceAllText != nil
		if confirmed {
			changed = response.Replies[0].ReplaceAllText.OccurrencesChanged
		}
	} else {
		replace := &slides.ReplaceAllTextRequest{
			ContainsText: &slides.SubstringMatchCriteria{Text: match, MatchCase: true}, ReplaceText: text, ForceSendFields: []string{"ReplaceText"},
		}
		request := &slides.BatchUpdatePresentationRequest{Requests: []*slides.Request{{ReplaceAllText: replace}}}
		response, err := c.slides.Presentations.BatchUpdate(id, request).Context(ctx).Do()
		if err != nil {
			googleclient.LogError(ctx, err)
			return 0, nativeWriteError(ctx, err)
		}
		confirmed = response != nil && response.PresentationId == id && len(response.Replies) == 1 && response.Replies[0] != nil && response.Replies[0].ReplaceAllText != nil
		if confirmed {
			changed = response.Replies[0].ReplaceAllText.OccurrencesChanged
		}
	}
	if err := confirmNativeWrite(ctx, confirmed && (changed >= 0 || !providercall.HasCheck(ctx)), "Native update outcome is ambiguous; inspect before replay"); err != nil {
		return 0, err
	}
	return changed, nil
}

func (c *Client) ExportPDF(ctx context.Context, id string, limits Limits) ([]byte, error) {
	if err := c.CheckAccess(false); err != nil {
		return nil, err
	}
	response, err := read(ctx, limits, func(ctx context.Context) (*http.Response, error) {
		return c.drive.Files.Export(id, "application/pdf").Context(ctx).Download()
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = response.Body.Close() }()
	body, err := googleclient.ReadResponse(response.Body, responseLimit(ctx, limits))
	if err != nil {
		googleclient.LogError(ctx, err)
		return nil, safeError(err)
	}
	return body, nil
}

func confirmNativeWrite(ctx context.Context, confirmed bool, detail string) error {
	if !confirmed {
		if providercall.HasCheck(ctx) {
			return writegate.ErrAcknowledgementUncertain
		}
		return xerror.ExecutionFailed().Detail(detail)
	}
	if err := providercall.Check(ctx); err != nil {
		return writegate.ErrAcknowledgementUncertain.With(err)
	}
	return nil
}

func nativeWriteError(ctx context.Context, err error) error {
	if providercall.HasCheck(ctx) {
		return guardedWorkspaceWriteError(err)
	}
	mapped := safeError(err)
	for _, rejection := range []error{xerror.InvalidCredentials(), xerror.Forbidden(xerror.DataSource), xerror.NotFound(xerror.DataSource), xerror.InvalidInput(xerror.DataSource), xerror.ExecutionRequestSizeExceeded()} {
		if xerror.Is(mapped, rejection) {
			return mapped
		}
	}
	return xerror.ExecutionFailed().Detail("Native write outcome is ambiguous; inspect the target before replay")
}

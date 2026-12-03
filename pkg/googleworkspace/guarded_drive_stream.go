package googleworkspace

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"

	"google.golang.org/api/drive/v3"
	"google.golang.org/api/googleapi"

	"github.com/Braidplane/braidplane-core/pkg/connector/filestream"
	workspace "github.com/Braidplane/braidplane-core/pkg/connector/googleworkspace"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

const driveUploadPath = "/upload/drive/v3/files"

func (c *Client) uploadGuardedStream(ctx context.Context, id, folder, name, contentType string, body io.Reader, size int64, limits Limits) (*workspace.File, error) {
	if err := validateDriveUploadTarget(id, folder); err != nil {
		return nil, err
	}
	var extra [1]byte
	if size == 0 {
		if _, err := io.ReadFull(body, extra[:]); err != io.EOF {
			return nil, xerror.ValidationFailed().With(err).Detail("Drive upload requires complete retained input")
		}
		return c.Upload(ctx, id, folder, name, contentType, nil, limits)
	}

	const alignment = 256 << 10
	chunkBytes := min(int64(filestream.ChunkBytes), requestLimit(limits))
	if size > chunkBytes {
		chunkBytes -= chunkBytes % alignment
		if chunkBytes == 0 {
			return nil, xerror.ExecutionRequestSizeExceeded().Detail("Drive requires 256 KiB non-final upload chunks")
		}
	}
	session, err := c.startGuardedDriveUpload(ctx, id, folder, name, contentType, size)
	if err != nil {
		return nil, err
	}

	buffer := make([]byte, min(chunkBytes, size))
	digest := sha256.New()
	var file drive.File
	for offset := int64(0); offset < size; {
		chunk := buffer[:min(int64(len(buffer)), size-offset)]
		if _, err := io.ReadFull(body, chunk); err != nil {
			return nil, writegate.ErrAcknowledgementUncertain.With(err)
		}
		next := offset + int64(len(chunk))
		if next == size {
			if _, err := io.ReadFull(body, extra[:]); err != io.EOF {
				return nil, writegate.ErrAcknowledgementUncertain
			}
		}
		_, _ = digest.Write(chunk)
		file, err = c.putGuardedDriveChunk(ctx, session, contentType, chunk, offset, size)
		if err != nil {
			return nil, err
		}
		offset = next
	}
	return confirmDriveUpload(ctx, &file, id, folder, name, contentType, size, hex.EncodeToString(digest.Sum(nil)))
}

func (c *Client) startGuardedDriveUpload(ctx context.Context, id, folder, name, contentType string, size int64) (*url.URL, error) {
	endpoint := url.URL{Scheme: "https", Host: "www.googleapis.com", Path: driveUploadPath}
	method := http.MethodPost
	metadata := drive.File{Name: name, Parents: []string{folder}, MimeType: contentType}
	if id != "" {
		method, metadata = http.MethodPatch, drive.File{}
		endpoint.Path += "/" + id
	}
	endpoint.RawQuery = url.Values{"uploadType": {"resumable"}, "supportsAllDrives": {"true"}, "fields": {driveUploadFields}}.Encode()
	raw, err := json.Marshal(&metadata)
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint.String(), bytes.NewReader(raw))
	if err != nil {
		return nil, xerror.ValidationFailed()
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Upload-Content-Type", contentType)
	req.Header.Set("X-Upload-Content-Length", strconv.FormatInt(size, 10))
	resp, err := c.sendGuardedDriveUpload(req)
	if err != nil {
		return nil, guardedWorkspaceWriteError(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, guardedWorkspaceWriteError(&googleapi.Error{Code: resp.StatusCode})
	}
	locations := resp.Header.Values("Location")
	if len(locations) != 1 {
		return nil, writegate.ErrAcknowledgementUncertain
	}
	session, err := url.Parse(locations[0])
	if err != nil || !validDriveUploadSession(session, endpoint.Path) {
		return nil, writegate.ErrAcknowledgementUncertain
	}
	return session, nil
}

func validDriveUploadSession(session *url.URL, targetPath string) bool {
	if session.Scheme != "https" || session.Host != "www.googleapis.com" && session.Host != "www.googleapis.com:443" ||
		session.User != nil || session.Opaque != "" || session.Fragment != "" || session.RawPath != "" ||
		session.Path != driveUploadPath && session.Path != targetPath || len(session.RawQuery) > 8192 {
		return false
	}
	query, err := url.ParseQuery(session.RawQuery)
	if err != nil || query.Get("upload_id") == "" {
		return false
	}
	for name, values := range query {
		if len(values) != 1 {
			return false
		}
		switch name {
		case "upload_id":
		case "uploadType":
			if values[0] != "resumable" {
				return false
			}
		case "supportsAllDrives":
			if values[0] != "true" {
				return false
			}
		case "fields":
			if values[0] != driveUploadFields {
				return false
			}
		case "alt":
			if values[0] != "json" {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func (c *Client) putGuardedDriveChunk(ctx context.Context, session *url.URL, contentType string, chunk []byte, offset, size int64) (drive.File, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, session.String(), bytes.NewReader(chunk))
	if err != nil {
		return drive.File{}, writegate.ErrAcknowledgementUncertain
	}
	next := offset + int64(len(chunk))
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", offset, next-1, size))
	resp, err := c.sendGuardedDriveUpload(req)
	if err != nil {
		var denied providercall.DispatchDeniedError
		if xerror.As(err, &denied) {
			return drive.File{}, writegate.ErrAcknowledgementUncertain.With(denied.Unwrap())
		}
		return drive.File{}, writegate.ErrAcknowledgementUncertain
	}
	defer func() { _ = resp.Body.Close() }()
	if next < size {
		ranges := resp.Header.Values("Range")
		if resp.StatusCode != http.StatusPermanentRedirect || len(ranges) != 1 || ranges[0] != fmt.Sprintf("bytes=0-%d", next-1) ||
			resp.Header.Get("Location") != "" && resp.Header.Get("Location") != session.String() {
			return drive.File{}, writegate.ErrAcknowledgementUncertain
		}
		return drive.File{}, nil
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return drive.File{}, writegate.ErrAcknowledgementUncertain
	}
	var file drive.File
	decoder := json.NewDecoder(resp.Body)
	if err := decoder.Decode(&file); err != nil || decoder.Decode(new(json.RawMessage)) != io.EOF {
		return drive.File{}, writegate.ErrAcknowledgementUncertain
	}
	return file, nil
}

func (c *Client) sendGuardedDriveUpload(req *http.Request) (*http.Response, error) {
	client := *c.client
	client.Transport = &boundedTransport{client: c.client}
	req.Header.Set("Authorization", "Bearer "+c.credentials.AccessToken)
	// #nosec G704 -- Initiation uses the fixed Drive origin and chunks use the validated session URL. Redirects are disabled.
	return client.Do(req) //nolint:wrapcheck // Callers classify transport outcomes without exposing the session URL.
}

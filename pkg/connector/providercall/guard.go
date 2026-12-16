// Package providercall carries the caller's authority check to provider I/O.
package providercall

import (
	"bytes"
	"context"
	"io"
	"net/http"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

type contextKey struct{}

func WithCheck(ctx context.Context, check func(context.Context) error) context.Context {
	return context.WithValue(ctx, contextKey{}, check)
}

// WithAdditionalCheck runs both checks with the provider's deadline and
// cancellation. If either is missing, leave the original guard unchanged.
func WithAdditionalCheck(ctx context.Context, next func(context.Context) error) context.Context {
	prior, _ := ctx.Value(contextKey{}).(func(context.Context) error)
	if prior == nil || next == nil {
		return ctx
	}
	return WithCheck(ctx, func(child context.Context) error {
		if err := prior(child); err != nil {
			return err
		}
		return next(child)
	})
}

func HasCheck(ctx context.Context) bool {
	check, _ := ctx.Value(contextKey{}).(func(context.Context) error)
	return check != nil
}

func Check(ctx context.Context) error {
	if check, _ := ctx.Value(contextKey{}).(func(context.Context) error); check != nil {
		return check(ctx)
	}
	return nil
}

// DispatchDeniedError marks an authority check that stopped a request before provider I/O.
type DispatchDeniedError struct{ error }

func (e DispatchDeniedError) Unwrap() error { return e.error }

// CheckDispatch marks a refusal that happened before sending a provider request.
func CheckDispatch(ctx context.Context) error {
	if err := Check(ctx); err != nil {
		return DispatchDeniedError{err}
	}
	return nil
}

// SuccessfulResponseBodyError marks a guarded 2xx whose response body could not be read completely.
type SuccessfulResponseBodyError struct{ error }

func (e SuccessfulResponseBodyError) Unwrap() error { return e.error }

// HTTPTransport checks authority even for redirects and connector-level retries.
type HTTPTransport struct {
	Base http.RoundTripper
	// MaxResponseBytes requires a complete, bounded successful response for guarded calls.
	MaxResponseBytes int64
}

func (t HTTPTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if err := CheckDispatch(req.Context()); err != nil {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, err
	}
	base := t.Base
	if base == nil {
		base = http.DefaultTransport
	}
	response, err := base.RoundTrip(req)
	if err != nil || response == nil || t.MaxResponseBytes <= 0 || !HasCheck(req.Context()) || response.StatusCode < 200 || response.StatusCode >= 300 || response.Body == nil {
		return response, err
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, t.MaxResponseBytes+1))
	_ = response.Body.Close()
	if err != nil {
		return nil, SuccessfulResponseBodyError{xerror.Unavailable(xerror.DataSource).With(err)}
	}
	if int64(len(body)) > t.MaxResponseBytes {
		return nil, SuccessfulResponseBodyError{xerror.Unavailable(xerror.DataSource).Detail("provider response exceeded the byte limit")}
	}
	response.Body = io.NopCloser(bytes.NewReader(body))
	return response, nil
}

func (t HTTPTransport) CloseIdleConnections() {
	if closer, ok := t.Base.(interface{ CloseIdleConnections() }); ok {
		closer.CloseIdleConnections()
	}
}

package authorization

import (
	"context"
	"slices"
	"sync"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres/mcpauth"
)

type operationReadCaptureKey struct{}

// OperationRead pins an authorized input disclosed by a retained result.
type OperationRead struct {
	Resource                  model.Resource
	Target                    model.AuthorizationTarget
	ExpectedTargetID          string
	CheckPurpose              string
	ProjectDataSourceBindings bool
}

type operationReadCapture struct {
	operation string
	mu        sync.Mutex
	reads     []OperationRead
	seen      map[OperationRead]struct{}
}

// WithOperationReadCapture records successful read decisions for this operation.
func WithOperationReadCapture(ctx context.Context, operation string) context.Context {
	capture := &operationReadCapture{operation: operation, seen: make(map[OperationRead]struct{})}
	return context.WithValue(ctx, operationReadCaptureKey{}, capture)
}

func captureOperationRead(ctx context.Context, input Input, targetID string) {
	capture, _ := ctx.Value(operationReadCaptureKey{}).(*operationReadCapture)
	if capture == nil || capture.operation != input.Operation || input.Action != model.Read {
		return
	}
	read := OperationRead{
		Resource: input.Resource, Target: input.Target, ExpectedTargetID: targetID, CheckPurpose: input.CheckPurpose,
		ProjectDataSourceBindings: input.ProjectDataSourceBindings,
	}
	capture.mu.Lock()
	defer capture.mu.Unlock()
	if _, exists := capture.seen[read]; exists {
		return
	}
	capture.seen[read] = struct{}{}
	capture.reads = append(capture.reads, read)
}

func CapturedOperationReads(ctx context.Context, operation string) []OperationRead {
	capture, _ := ctx.Value(operationReadCaptureKey{}).(*operationReadCapture)
	if capture == nil || capture.operation != operation {
		return nil
	}
	capture.mu.Lock()
	defer capture.mu.Unlock()
	return slices.Clone(capture.reads)
}

// DelegatedGrantID identifies the issuer-verified grant independently of bearer rotation.
func DelegatedGrantID(ctx context.Context, org slug.Slug) (int64, bool) {
	if !DelegatedForOrganization(ctx, org) {
		return 0, false
	}
	credential, ok := ctx.Value(delegatedCredentialKey{}).(mcpauth.QueuedAuthorization)
	return credential.GrantID, ok && credential.GrantID > 0
}

func RequireDelegatedOperation(ctx context.Context, org slug.Slug, policy Service, input Input) error {
	if !DelegatedForOrganization(ctx, org) {
		return ErrDelegatedAuthorizationChanged
	}
	allowed, err := canAccessPipelineInput(ctx, org, policy, input)
	if err != nil {
		return err
	}
	if !allowed {
		return ErrDelegatedAuthorizationChanged
	}
	return nil
}

func (read OperationRead) Recheck(ctx context.Context, org slug.Slug, policy Service, operation string) error {
	if read.Target != (model.AuthorizationTarget{}) && read.ExpectedTargetID == "" {
		return ErrDelegatedAuthorizationChanged
	}
	return RequireDelegatedOperation(ctx, org, policy, Input{
		Operation: operation, Action: model.Read, Resource: read.Resource, Target: read.Target,
		ExpectedTargetID: read.ExpectedTargetID, CheckPurpose: read.CheckPurpose,
		ProjectDataSourceBindings: read.ProjectDataSourceBindings,
	})
}

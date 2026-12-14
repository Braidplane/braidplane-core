package reqctx

import (
	"context"
	"crypto/sha256"
	"encoding/hex"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

type (
	auditOperationKey struct{}
	auditActorKey     struct{}
)

// WithAuditOperation binds credential releases to a server-owned request or job identity.
func WithAuditOperation(ctx context.Context, id string) context.Context {
	digest := sha256.Sum256([]byte(id))
	return context.WithValue(ctx, auditOperationKey{}, hex.EncodeToString(digest[:]))
}

func AuditOperation(ctx context.Context) string {
	id, _ := ctx.Value(auditOperationKey{}).(string)
	return id
}

func WithAuditActor(ctx context.Context, actor model.EventActor) context.Context {
	return context.WithValue(ctx, auditActorKey{}, actor)
}

func AuditActor(ctx context.Context) model.EventActor {
	actor, _ := ctx.Value(auditActorKey{}).(model.EventActor)
	return actor
}

type mcpAuditKey struct{}

type mcpAudit struct {
	org   slug.Slug
	actor model.EventActor
}

// WithMCPAudit retains a fingerprint because client URLs may contain private data.
func WithMCPAudit(ctx context.Context, org slug.Slug, actor model.EventActor, clientID string) context.Context {
	if clientID == "" || actor.Slug == nil {
		return ctx
	}
	digest := sha256.Sum256([]byte(clientID))
	actor.MCPClientFingerprint = hex.EncodeToString(digest[:12])
	return context.WithValue(ctx, mcpAuditKey{}, mcpAudit{org: org, actor: actor})
}

// AttributedActor snapshots the initiator before a job leaves the request context.
func AttributedActor(ctx context.Context, org slug.Slug, actor model.EventActor) model.EventActor {
	origin, ok := ctx.Value(mcpAuditKey{}).(mcpAudit)
	if ok && (origin.org == "" || origin.org == org) && actor.Type == origin.actor.Type &&
		actor.Slug != nil && *actor.Slug == *origin.actor.Slug {
		actor.MCPClientFingerprint = origin.actor.MCPClientFingerprint
	}
	return actor
}

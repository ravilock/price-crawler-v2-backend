package catalog

import (
	"context"
	"strings"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// SystemAuditActor is the actor for an automatic catalog change. A manual
// change uses the authenticated local profile.
const SystemAuditActor = "system"

type auditActorKey struct{}

// WithAuditActor attaches the authenticated actor to a request context. A
// blank actor leaves the context unchanged, so a caller without a profile uses
// the system actor.
func WithAuditActor(ctx context.Context, actor string) context.Context {
	actor = strings.TrimSpace(actor)
	if actor == "" {
		return ctx
	}
	return context.WithValue(ctx, auditActorKey{}, actor)
}

// AuditActor returns the actor for a catalog change, or the system actor.
func AuditActor(ctx context.Context) string {
	if actor, ok := ctx.Value(auditActorKey{}).(string); ok && strings.TrimSpace(actor) != "" {
		return actor
	}
	return SystemAuditActor
}

// PendingCatalogAudit is one staged audit that recovery flushes. Collection
// names the changed collection, and ID identifies the changed document.
type PendingCatalogAudit struct {
	Collection string
	ID         bson.ObjectID
	Audit      models.CatalogChangeAudit
}

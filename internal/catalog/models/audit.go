package models

import (
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// Catalog change audit actions and entity types. They match the
// catalog_change_audit validator and the pending_audit schema on a changed
// product or offer.
const (
	AuditActionProductCreate   = "product_create"
	AuditActionOfferCreate     = "offer_create"
	AuditActionOfferLink       = "offer_link"
	AuditActionOfferReactivate = "offer_reactivate"
	AuditActionDisplayCorrect  = "display_correct"

	AuditEntityProduct = "product_identity"
	AuditEntityOffer   = "catalog_offer"
)

// CatalogChangeAudit records one catalog mutation. The same object is staged as
// the `pending_audit` on a changed product or offer until recovery inserts it
// into `catalog_change_audit`. The stable `_id` makes the insert idempotent.
type CatalogChangeAudit struct {
	ID         string    `bson:"_id"`
	Actor      string    `bson:"actor"`
	Action     string    `bson:"action"`
	EntityType string    `bson:"entity_type"`
	EntityID   string    `bson:"entity_id"`
	Time       time.Time `bson:"time"`
	Before     *bson.M   `bson:"before"`
	After      bson.M    `bson:"after"`
}

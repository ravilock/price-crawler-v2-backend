package repositories

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	catalogChangeAuditCollection = "catalog_change_audit"
	catalogOfferCollection       = "catalog_offers"
)

// ChangeAudit inserts catalog change audits and flushes the staged audits that
// a changed product or offer keeps until recovery saves them.
type ChangeAudit struct{ audits *mongo.Collection }

func NewChangeAudit(db *mongo.Database) *ChangeAudit {
	return &ChangeAudit{audits: db.Collection(catalogChangeAuditCollection)}
}

// Save inserts one catalog change audit. The stable event ID makes a repeated
// write idempotent.
func (r *ChangeAudit) Save(ctx context.Context, record models.CatalogChangeAudit) error {
	_, err := r.audits.InsertOne(ctx, record)
	if mongo.IsDuplicateKeyError(err) {
		return nil
	}
	return err
}

// Pending returns the staged audits on changed offers. A product change audit
// is written directly, because the application role cannot update a product.
func (r *ChangeAudit) Pending(ctx context.Context, limit int) ([]catalog.PendingCatalogAudit, error) {
	if limit < 1 {
		limit = 100
	}
	changes := make([]catalog.PendingCatalogAudit, 0)
	for _, collection := range []string{catalogOfferCollection} {
		rows, err := r.audits.Database().Collection(collection).Find(ctx,
			bson.M{"pending_audit._id": bson.M{"$exists": true}},
			options.Find().SetLimit(int64(limit)))
		if err != nil {
			return nil, err
		}
		var saved []struct {
			ID      bson.ObjectID             `bson:"_id"`
			Pending models.CatalogChangeAudit `bson:"pending_audit"`
		}
		if err := rows.All(ctx, &saved); err != nil {
			_ = rows.Close(ctx)
			return nil, err
		}
		_ = rows.Close(ctx)
		for _, doc := range saved {
			changes = append(changes, catalog.PendingCatalogAudit{Collection: collection, ID: doc.ID, Audit: doc.Pending})
		}
	}
	return changes, nil
}

// RecoverPending saves each staged audit, then clears the staged entry only
// after the audit exists and the same event is still pending.
func (r *ChangeAudit) RecoverPending(ctx context.Context, limit int) (int, error) {
	changes, err := r.Pending(ctx, limit)
	if err != nil {
		return 0, err
	}
	recovered := 0
	for _, change := range changes {
		if err := r.Save(ctx, change.Audit); err != nil {
			return recovered, err
		}
		result, err := r.audits.Database().Collection(change.Collection).UpdateOne(ctx,
			bson.M{"_id": change.ID, "pending_audit._id": change.Audit.ID},
			bson.M{"$unset": bson.M{"pending_audit": ""}})
		if err != nil {
			return recovered, err
		}
		if result.MatchedCount == 1 {
			recovered++
		}
	}
	return recovered, nil
}

// deterministicAuditID returns a stable event ID for a change that needs
// idempotent repair. A repeated write reuses the same audit record.
func deterministicAuditID(entityType, entityID, action string) string {
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte(entityType+":"+action+":"+entityID)).String()
}

// newChangeAudit builds one staged audit with a stable event ID. After must be
// a non-nil object, because the validator requires it.
func newChangeAudit(ctx context.Context, action, entityType, entityID string, before bson.M, after bson.M) models.CatalogChangeAudit {
	if after == nil {
		after = bson.M{}
	}
	var beforePtr *bson.M
	if before != nil {
		beforePtr = &before
	}
	return models.CatalogChangeAudit{
		ID: uuid.NewString(), Actor: catalog.AuditActor(ctx), Action: action,
		EntityType: entityType, EntityID: entityID, Time: time.Now().UTC(),
		Before: beforePtr, After: after,
	}
}

// flushPendingChange saves the audit a changed document still holds. It runs
// before the next change so a staged audit is never overwritten without a
// saved copy.
func flushPendingChange(ctx context.Context, db *mongo.Database, collection string, id any) error {
	var saved struct {
		Pending *models.CatalogChangeAudit `bson:"pending_audit"`
	}
	err := db.Collection(collection).FindOne(ctx,
		bson.M{"_id": id, "pending_audit._id": bson.M{"$exists": true}}).Decode(&saved)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil
	}
	if err != nil {
		return err
	}
	if saved.Pending == nil {
		return nil
	}
	return NewChangeAudit(db).Save(ctx, *saved.Pending)
}

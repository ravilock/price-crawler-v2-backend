package repositories

import (
	"context"
	"errors"
	"strings"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// AuditRepository stores monitoring audit entries. The application role has
// insert-only access, so a duplicate event_key is the idempotency signal.
type AuditRepository struct {
	audits *mongo.Collection
}

func NewAuditRepository(db *mongo.Database) *AuditRepository {
	return &AuditRepository{audits: db.Collection("monitoring_audit")}
}

// Record saves one audit entry. A repeated event_key changes nothing.
func (r *AuditRepository) Record(ctx context.Context, record models.AuditRecord) error {
	if record.ID.IsZero() {
		record.ID = bson.NewObjectID()
	}
	_, err := r.audits.InsertOne(ctx, record)
	if mongo.IsDuplicateKeyError(err) {
		if duplicateEventKey(err) {
			return nil
		}
		// A full retry reuses the _id and event_key. MongoDB may report the
		// _id index first, so confirm the event was already recorded.
		exists, lookupErr := r.eventKeyExists(ctx, record.EventKey)
		if lookupErr != nil {
			return monitoring.ErrUnavailable
		}
		if exists {
			return nil
		}
		return monitoring.ErrConflict
	}
	if err != nil {
		return monitoring.ErrUnavailable
	}
	return nil
}

// eventKeyExists reports whether the idempotency key was already recorded.
func (r *AuditRepository) eventKeyExists(ctx context.Context, eventKey string) (bool, error) {
	if eventKey == "" {
		return false, nil
	}
	err := r.audits.FindOne(ctx, bson.M{"event_key": eventKey},
		options.FindOne().SetProjection(bson.M{"_id": 1})).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// duplicateEventKey reports whether the duplicate key is the event_key index.
// A repeated event_key is a correct retry; another duplicate is a real error.
func duplicateEventKey(err error) bool {
	var writeErr mongo.WriteException
	if !errors.As(err, &writeErr) {
		return false
	}
	for _, write := range writeErr.WriteErrors {
		if write.Code != 11000 {
			continue
		}
		if strings.Contains(write.Message, "uq_monitoring_audit_event_key") {
			return true
		}
		var details struct {
			KeyPattern bson.M `bson:"keyPattern"`
		}
		if len(write.Details) > 0 && bson.Unmarshal(write.Details, &details) == nil {
			if _, ok := details.KeyPattern["event_key"]; ok {
				return true
			}
		}
	}
	return false
}

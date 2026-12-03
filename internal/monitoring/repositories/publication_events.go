package repositories

import (
	"context"
	"errors"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// PublicationEventRepository stores publication work and its leases.
type PublicationEventRepository struct{ events *mongo.Collection }

func NewPublicationEventRepository(db *mongo.Database) *PublicationEventRepository {
	return &PublicationEventRepository{events: db.Collection("alert_publication_events")}
}

func (r *PublicationEventRepository) Upsert(ctx context.Context, event models.PublicationEvent, now time.Time) error {
	event.Status = models.PublicationEventStatusPending
	event.DispatchState = models.PublicationDispatchPending
	event.CreatedAt = now
	event.UpdatedAt = now
	_, err := r.events.UpdateOne(ctx, bson.M{"_id": event.ID}, bson.M{"$setOnInsert": event}, options.UpdateOne().SetUpsert(true))
	return storageError(err)
}

// ClaimNext claims only the earliest unfinished event for a reconciled product.
// An in-flight event is head-of-line: resume it when its lease expired, else
// block until it completes. This preserves the product event order.
func (r *PublicationEventRepository) ClaimNext(ctx context.Context, productID bson.ObjectID, token string, now, expires time.Time) (models.PublicationEvent, bool, error) {
	var head models.PublicationEvent
	err := r.events.FindOne(ctx,
		bson.M{"product_id": productID, "status": models.PublicationEventStatusProcessing},
		options.FindOne().SetSort(bson.D{{Key: "effective_at", Value: 1}, {Key: "collected_at", Value: 1}, {Key: "_id", Value: 1}})).Decode(&head)
	switch {
	case err == nil:
		if head.LeaseExpiresAt != nil && head.LeaseExpiresAt.After(now) {
			return head, false, nil
		}
		return r.claim(ctx, bson.M{"_id": head.ID, "status": models.PublicationEventStatusProcessing, "$or": bson.A{
			bson.M{"lease_expires_at": bson.M{"$lte": now}},
			bson.M{"lease_expires_at": nil},
		}}, token, now, expires)
	case errors.Is(err, mongo.ErrNoDocuments):
		// No in-flight event. Claim the earliest pending event below.
	default:
		return models.PublicationEvent{}, false, monitoring.ErrUnavailable
	}

	var next models.PublicationEvent
	err = r.events.FindOne(ctx,
		bson.M{"product_id": productID, "status": models.PublicationEventStatusPending},
		options.FindOne().SetSort(bson.D{{Key: "effective_at", Value: 1}, {Key: "collected_at", Value: 1}, {Key: "_id", Value: 1}})).Decode(&next)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return models.PublicationEvent{}, false, nil
	}
	if err != nil {
		return models.PublicationEvent{}, false, monitoring.ErrUnavailable
	}
	return r.claim(ctx, bson.M{"_id": next.ID, "status": models.PublicationEventStatusPending}, token, now, expires)
}

// claim sets the processing status and lease for one matched event.
func (r *PublicationEventRepository) claim(ctx context.Context, filter bson.M, token string, now, expires time.Time) (models.PublicationEvent, bool, error) {
	update := bson.M{"$set": bson.M{
		"status": models.PublicationEventStatusProcessing, "claim_token": token,
		"lease_expires_at": expires, "updated_at": now,
	}}
	var claimed models.PublicationEvent
	err := r.events.FindOneAndUpdate(ctx, filter, update, options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&claimed)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return claimed, false, nil
	}
	if err != nil {
		return claimed, false, monitoring.ErrUnavailable
	}
	return claimed, true, nil
}

func (r *PublicationEventRepository) Complete(ctx context.Context, id, token string, now time.Time) (bool, error) {
	result, err := r.events.UpdateOne(ctx, bson.M{"_id": id, "status": models.PublicationEventStatusProcessing, "claim_token": token}, bson.M{"$set": bson.M{"status": models.PublicationEventStatusCompleted, "completed_at": now, "updated_at": now}, "$unset": bson.M{"claim_token": "", "lease_expires_at": ""}})
	if err != nil {
		return false, monitoring.ErrUnavailable
	}
	return result.MatchedCount == 1, nil
}

func (r *PublicationEventRepository) ClaimDispatch(ctx context.Context, id, token string, now, expires time.Time) (bool, error) {
	filter := bson.M{"_id": id, "status": bson.M{"$ne": models.PublicationEventStatusCompleted}, "$or": bson.A{
		bson.M{"dispatch_state": models.PublicationDispatchPending},
		bson.M{"dispatch_state": models.PublicationDispatchClaiming, "dispatch_lease_expires_at": bson.M{"$lte": now}},
	}}
	result, err := r.events.UpdateOne(ctx, filter, bson.M{"$set": bson.M{"dispatch_state": models.PublicationDispatchClaiming, "dispatch_claim_token": token, "dispatch_lease_expires_at": expires, "updated_at": now}})
	if err != nil {
		return false, monitoring.ErrUnavailable
	}
	return result.MatchedCount == 1, nil
}

// RecoverableDispatches lists unsent events and expired dispatch leases.
func (r *PublicationEventRepository) RecoverableDispatches(ctx context.Context, now time.Time, limit int64) ([]string, error) {
	filter := bson.M{"status": bson.M{"$ne": models.PublicationEventStatusCompleted}, "$or": bson.A{
		bson.M{"dispatch_state": models.PublicationDispatchPending},
		bson.M{"dispatch_state": models.PublicationDispatchClaiming, "dispatch_lease_expires_at": bson.M{"$lte": now}},
	}}
	cursor, err := r.events.Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "created_at", Value: 1}, {Key: "_id", Value: 1}}).SetLimit(limit))
	if err != nil {
		return nil, monitoring.ErrUnavailable
	}
	defer func() { _ = cursor.Close(ctx) }()
	var events []models.PublicationEvent
	if err := cursor.All(ctx, &events); err != nil {
		return nil, monitoring.ErrUnavailable
	}
	ids := make([]string, 0, len(events))
	for _, event := range events {
		ids = append(ids, event.ID)
	}
	return ids, nil
}

func (r *PublicationEventRepository) MarkDispatched(ctx context.Context, id, token string, now time.Time) (bool, error) {
	return r.finishDispatch(ctx, id, token, models.PublicationDispatchSent, now)
}

func (r *PublicationEventRepository) ReleaseDispatch(ctx context.Context, id, token string, now time.Time) (bool, error) {
	return r.finishDispatch(ctx, id, token, models.PublicationDispatchPending, now)
}

func (r *PublicationEventRepository) finishDispatch(ctx context.Context, id, token string, state models.PublicationDispatchState, now time.Time) (bool, error) {
	result, err := r.events.UpdateOne(ctx, bson.M{"_id": id, "dispatch_state": models.PublicationDispatchClaiming, "dispatch_claim_token": token}, bson.M{"$set": bson.M{"dispatch_state": state, "updated_at": now}, "$unset": bson.M{"dispatch_claim_token": "", "dispatch_lease_expires_at": ""}})
	if err != nil {
		return false, monitoring.ErrUnavailable
	}
	return result.MatchedCount == 1, nil
}

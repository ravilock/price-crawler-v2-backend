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
func (r *PublicationEventRepository) ClaimNext(ctx context.Context, productID bson.ObjectID, token string, now, expires time.Time) (models.PublicationEvent, bool, error) {
	var earliest models.PublicationEvent
	err := r.events.FindOne(ctx, bson.M{"product_id": productID, "status": bson.M{"$in": bson.A{models.PublicationEventStatusPending, models.PublicationEventStatusProcessing}}}, options.FindOne().SetSort(bson.D{{Key: "effective_at", Value: 1}, {Key: "collected_at", Value: 1}, {Key: "_id", Value: 1}})).Decode(&earliest)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return earliest, false, nil
	}
	if err != nil {
		return earliest, false, monitoring.ErrUnavailable
	}
	filter := bson.M{"_id": earliest.ID, "$or": bson.A{
		bson.M{"status": models.PublicationEventStatusPending},
		bson.M{"status": models.PublicationEventStatusProcessing, "lease_expires_at": bson.M{"$lte": now}},
	}}
	update := bson.M{"$set": bson.M{"status": models.PublicationEventStatusProcessing, "claim_token": token, "lease_expires_at": expires, "updated_at": now}}
	var claimed models.PublicationEvent
	err = r.events.FindOneAndUpdate(ctx, filter, update, options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&claimed)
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

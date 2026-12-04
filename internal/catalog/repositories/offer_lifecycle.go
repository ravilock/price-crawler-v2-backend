package repositories

import (
	"context"
	"errors"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// collectionRefresh is the recurring collection interval for one offer.
const collectionRefresh = 6 * time.Hour

// DueOffers selects active, unpaused offers with no open cycle whose recurring
// time has passed. An offer with no cycle or due time is due immediately; an
// offer with a closed cycle uses six hours after the latest cycle start.
func (s *PublicStore) DueOffers(ctx context.Context, now time.Time, limit int) ([]OfferRecord, error) {
	if limit < 1 {
		return nil, catalog.ErrInvalidInput
	}
	cycleLookup := func(open bool, alias string) bson.M {
		return bson.M{
			"from": "catalog_jobs",
			"let":  bson.M{"offer": bson.M{"$toString": "$_id"}},
			"pipeline": bson.A{
				bson.M{"$match": bson.M{"$expr": bson.M{"$and": bson.A{
					bson.M{"$eq": bson.A{"$target", "$$offer"}},
					bson.M{"$eq": bson.A{"$operation", models.JobOperationOfferCollection}},
					bson.M{"$eq": bson.A{"$open", open}},
				}}}},
				bson.M{"$sort": bson.M{"started_at": -1, "collected_at": -1, "due_at": -1, "_id": -1}},
				bson.M{"$limit": 1},
			},
			"as": alias,
		}
	}
	pipeline := mongo.Pipeline{
		{{Key: "$match", Value: bson.M{"active": true, "paused": bson.M{"$ne": true}}}},
		// An open cycle keeps its intent and its schedule; exclude it so it does
		// not consume the bounded batch.
		{{Key: "$lookup", Value: cycleLookup(true, "open_cycle")}},
		{{Key: "$match", Value: bson.M{"open_cycle.0": bson.M{"$exists": false}}}},
		// An offer with no cycle or due time is due immediately; an offer with a
		// closed cycle uses six hours after the latest cycle start.
		{{Key: "$lookup", Value: cycleLookup(false, "latest_cycle")}},
		{{Key: "$addFields", Value: bson.M{"_started": bson.M{"$ifNull": bson.A{
			bson.M{"$first": "$latest_cycle.started_at"},
			bson.M{"$first": "$latest_cycle.collected_at"},
			bson.M{"$first": "$latest_cycle.due_at"},
		}}}}},
		{{Key: "$addFields", Value: bson.M{"_due": bson.M{"$ifNull": bson.A{
			"$next_due_at",
			bson.M{"$ifNull": bson.A{
				bson.M{"$add": bson.A{"$_started", int64(collectionRefresh / time.Millisecond)}},
				now.UTC(),
			}},
		}}}}},
		{{Key: "$match", Value: bson.M{"_due": bson.M{"$lte": now.UTC()}}}},
		{{Key: "$sort", Value: bson.D{{Key: "_due", Value: 1}, {Key: "_id", Value: 1}}}},
		{{Key: "$limit", Value: int64(limit)}},
		{{Key: "$project", Value: bson.M{"open_cycle": 0, "latest_cycle": 0, "_started": 0, "_due": 0}}},
	}
	cursor, err := s.products.Database().Collection("catalog_offers").Aggregate(ctx, pipeline)
	if err != nil {
		return nil, err
	}
	defer func() { _ = cursor.Close(ctx) }()
	var offers []OfferRecord
	err = cursor.All(ctx, &offers)
	return offers, err
}

// AdvanceOfferDue moves the recurring due time forward after a durable cycle
// start. It never moves the time backward, so an older request cannot shorten
// the schedule of a newer cycle.
func (s *PublicStore) AdvanceOfferDue(ctx context.Context, offerID bson.ObjectID, next, now time.Time) (bool, error) {
	if offerID.IsZero() || next.IsZero() {
		return false, catalog.ErrInvalidInput
	}
	result, err := s.products.Database().Collection("catalog_offers").UpdateOne(ctx,
		bson.M{"_id": offerID, "$or": bson.A{
			bson.M{"next_due_at": bson.M{"$exists": false}},
			bson.M{"next_due_at": bson.M{"$lt": next.UTC()}},
		}},
		bson.M{"$set": bson.M{"next_due_at": next.UTC(), "updated_at": now.UTC()}})
	return err == nil && result.MatchedCount == 1, err
}

// RecordOfferFailure increments the consecutive failed cycle count at most once
// per cycle, then pauses the offer at the threshold. A valid collection resets
// the count.
func (s *PublicStore) RecordOfferFailure(ctx context.Context, offerID bson.ObjectID, cycleID string, now time.Time) (int32, bool, error) {
	if offerID.IsZero() || cycleID == "" {
		return 0, false, catalog.ErrInvalidInput
	}
	offers := s.products.Database().Collection("catalog_offers")
	var saved struct {
		ConsecutiveFailures int32 `bson:"failed_cycles"`
	}
	err := offers.FindOneAndUpdate(ctx,
		bson.M{"_id": offerID, "last_failed_cycle": bson.M{"$ne": cycleID}},
		bson.M{"$inc": bson.M{"failed_cycles": int32(1)}, "$set": bson.M{"last_failed_cycle": cycleID, "updated_at": now.UTC()}},
		options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&saved)
	if errors.Is(err, mongo.ErrNoDocuments) {
		// The offer is missing or this cycle was already counted.
		var current struct {
			ConsecutiveFailures int32 `bson:"failed_cycles"`
		}
		if readErr := offers.FindOne(ctx, bson.M{"_id": offerID}).Decode(&current); readErr != nil {
			return 0, false, readError(readErr)
		}
		return s.maybePause(ctx, offerID, current.ConsecutiveFailures, now)
	}
	if err != nil {
		return 0, false, readError(err)
	}
	return s.maybePause(ctx, offerID, saved.ConsecutiveFailures, now)
}

func (s *PublicStore) maybePause(ctx context.Context, offerID bson.ObjectID, failures int32, now time.Time) (int32, bool, error) {
	if failures >= models.OfferPauseThreshold {
		matched, err := s.PauseOffer(ctx, offerID, "collection_failed", now)
		return failures, matched, err
	}
	return failures, false, nil
}

// ResetOfferFailures clears the failed cycle count after a valid collection.
func (s *PublicStore) ResetOfferFailures(ctx context.Context, offerID bson.ObjectID, now time.Time) (bool, error) {
	if offerID.IsZero() {
		return false, catalog.ErrInvalidInput
	}
	result, err := s.products.Database().Collection("catalog_offers").UpdateOne(ctx,
		bson.M{"_id": offerID},
		bson.M{"$set": bson.M{"failed_cycles": int32(0), "updated_at": now.UTC()}, "$unset": bson.M{"last_failed_cycle": ""}})
	return err == nil && result.MatchedCount == 1, err
}

// PauseOffer stops scheduled collection until an operator reactivates it.
func (s *PublicStore) PauseOffer(ctx context.Context, offerID bson.ObjectID, reason string, now time.Time) (bool, error) {
	if offerID.IsZero() {
		return false, catalog.ErrInvalidInput
	}
	result, err := s.products.Database().Collection("catalog_offers").UpdateOne(ctx,
		bson.M{"_id": offerID},
		bson.M{"$set": bson.M{"paused": true, "pause_reason": reason, "updated_at": now.UTC()}})
	return err == nil && result.MatchedCount == 1, err
}

// ClearOfferPause reactivates a paused offer after operator review.
func (s *PublicStore) ClearOfferPause(ctx context.Context, offerID bson.ObjectID, now time.Time) (bool, error) {
	if offerID.IsZero() {
		return false, catalog.ErrInvalidInput
	}
	if err := flushPendingChange(ctx, s.products.Database(), catalogOfferCollection, offerID); err != nil {
		return false, err
	}
	updated := now.UTC()
	audit := newChangeAudit(ctx, models.AuditActionOfferReactivate, models.AuditEntityOffer, offerID.Hex(),
		bson.M{"paused": true}, bson.M{"paused": false})
	result, err := s.products.Database().Collection("catalog_offers").UpdateOne(ctx,
		bson.M{"_id": offerID, "paused": true},
		bson.M{"$set": bson.M{"paused": false, "failed_cycles": int32(0), "next_due_at": updated, "updated_at": updated, "pending_audit": audit},
			"$unset": bson.M{"pause_reason": ""}})
	return err == nil && result.MatchedCount == 1, err
}

// RecordReactivation keeps the operator reason on the offer for review.
func (s *PublicStore) RecordReactivation(ctx context.Context, offerID bson.ObjectID, reason string, now time.Time) error {
	if offerID.IsZero() {
		return catalog.ErrInvalidInput
	}
	_, err := s.products.Database().Collection("catalog_offers").UpdateOne(ctx,
		bson.M{"_id": offerID},
		bson.M{"$set": bson.M{"last_reactivation_reason": reason, "reactivated_at": now.UTC(), "updated_at": now.UTC()}})
	return err
}

package repositories

import (
	"context"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// OfferCapacity stores one durable reservation record per source. Active
// offers and in-flight registrations share the configured limit.
type OfferCapacity struct {
	capacities *mongo.Collection
	offers     *mongo.Collection
}

func NewOfferCapacity(db *mongo.Database) *OfferCapacity {
	return &OfferCapacity{capacities: db.Collection("source_offer_capacity"), offers: db.Collection("catalog_offers")}
}

func (r *OfferCapacity) Ensure(ctx context.Context, source string, now time.Time) error {
	_, err := r.capacities.UpdateOne(ctx, bson.M{"_id": source}, bson.M{"$setOnInsert": bson.M{
		"active": int32(0), "in_flight": int32(0), "reservations": bson.A{}, "updated_at": now,
	}}, options.UpdateOne().SetUpsert(true))
	return err
}

// Reserve atomically adds one in-flight registration when the active and
// in-flight count is below the current limit. Expired reservations do not
// count and are removed.
func (r *OfferCapacity) Reserve(ctx context.Context, source, token string, limit int32, now, expires time.Time) (bool, error) {
	if token == "" || limit < 1 || !expires.After(now) {
		return false, ErrInvalidInput
	}
	if err := r.Ensure(ctx, source, now); err != nil {
		return false, err
	}
	live := bson.M{"$filter": bson.M{"input": "$reservations", "as": "reservation", "cond": bson.M{"$gt": bson.A{"$$reservation.expires_at", now}}}}
	filter := bson.M{"_id": source, "$expr": bson.M{"$lt": bson.A{
		bson.M{"$add": bson.A{"$active", bson.M{"$size": live}}}, limit,
	}}}
	pipeline := mongo.Pipeline{
		{{Key: "$set", Value: bson.M{"reservations": bson.M{"$concatArrays": bson.A{live, bson.A{
			bson.M{"token": token, "expires_at": expires},
		}}}, "updated_at": now}}},
		{{Key: "$set", Value: bson.M{"in_flight": bson.M{"$size": "$reservations"}}}},
	}
	result, err := r.capacities.UpdateOne(ctx, filter, pipeline)
	return err == nil && result.MatchedCount == 1, err
}

// Commit turns one in-flight registration into one active offer.
func (r *OfferCapacity) Commit(ctx context.Context, source, token string, now time.Time) (bool, error) {
	return r.release(ctx, source, token, now, true)
}

// Release drops one in-flight registration without changing the active count.
func (r *OfferCapacity) Release(ctx context.Context, source, token string, now time.Time) (bool, error) {
	return r.release(ctx, source, token, now, false)
}

func (r *OfferCapacity) release(ctx context.Context, source, token string, now time.Time, commit bool) (bool, error) {
	if token == "" {
		return false, ErrInvalidInput
	}
	filter := bson.M{"_id": source, "reservations.token": token}
	remaining := bson.M{"$filter": bson.M{"input": "$reservations", "as": "reservation", "cond": bson.M{"$ne": bson.A{"$$reservation.token", token}}}}
	fields := bson.M{"reservations": remaining, "updated_at": now}
	if commit {
		fields["active"] = bson.M{"$add": bson.A{"$active", 1}}
	}
	pipeline := mongo.Pipeline{
		{{Key: "$set", Value: fields}},
		{{Key: "$set", Value: bson.M{"in_flight": bson.M{"$size": "$reservations"}}}},
	}
	result, err := r.capacities.UpdateOne(ctx, filter, pipeline)
	return err == nil && result.MatchedCount == 1, err
}

// Reconcile replaces the active count from the saved offers and expires old
// reservations. Startup calls it for every known source.
func (r *OfferCapacity) Reconcile(ctx context.Context, source string, now time.Time) error {
	count, err := r.offers.CountDocuments(ctx, bson.M{"source_id": source, "active": true})
	if err != nil {
		return err
	}
	if err := r.Ensure(ctx, source, now); err != nil {
		return err
	}
	live := bson.M{"$filter": bson.M{"input": "$reservations", "as": "reservation", "cond": bson.M{"$gt": bson.A{"$$reservation.expires_at", now}}}}
	pipeline := mongo.Pipeline{
		{{Key: "$set", Value: bson.M{"reservations": live, "active": int32(count), "updated_at": now}}},
		{{Key: "$set", Value: bson.M{"in_flight": bson.M{"$size": "$reservations"}}}},
	}
	_, err = r.capacities.UpdateOne(ctx, bson.M{"_id": source}, pipeline)
	return err
}

// ReconcileAll scans saved source IDs so a restart cannot lose or invent
// capacity, and it drops expired in-flight reservations.
func (r *OfferCapacity) ReconcileAll(ctx context.Context, now time.Time) error {
	var ids []string
	if err := r.offers.Distinct(ctx, "source_id", bson.M{}).Decode(&ids); err != nil {
		return err
	}
	seen := make(map[string]bool, len(ids))
	for _, source := range ids {
		if source == "" {
			continue
		}
		seen[source] = true
		if err := r.Reconcile(ctx, source, now); err != nil {
			return err
		}
	}
	cursor, err := r.capacities.Find(ctx, bson.M{})
	if err != nil {
		return err
	}
	defer func() { _ = cursor.Close(ctx) }()
	var saved []struct {
		ID string `bson:"_id"`
	}
	if err := cursor.All(ctx, &saved); err != nil {
		return err
	}
	for _, record := range saved {
		if seen[record.ID] {
			continue
		}
		if err := r.Reconcile(ctx, record.ID, now); err != nil {
			return err
		}
	}
	return nil
}

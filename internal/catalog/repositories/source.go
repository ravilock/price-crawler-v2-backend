package repositories

import (
	"context"
	"errors"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

type Source struct{ states *mongo.Collection }

func NewSource(db *mongo.Database) *Source {
	return NewSourceCollection(db.Collection("source_request_state"))
}

func NewSourceCollection(states *mongo.Collection) *Source { return &Source{states: states} }

func (r *Source) LoadOrCreate(ctx context.Context, source string, now time.Time) (models.SourceRequestState, error) {
	var state models.SourceRequestState
	err := r.states.FindOne(ctx, bson.M{"_id": source}).Decode(&state)
	if errors.Is(err, mongo.ErrNoDocuments) {
		state = models.SourceRequestState{ID: source, NextStartAt: now}
		_, err = r.states.InsertOne(ctx, bson.M{"_id": source, "next_start_at": now, "updated_at": now})
		if mongo.IsDuplicateKeyError(err) {
			err = r.states.FindOne(ctx, bson.M{"_id": source}).Decode(&state)
		}
	}
	return state, err
}

func (r *Source) UnresolvedRetry(ctx context.Context, source, admission string) (time.Time, error) {
	var attempt struct {
		RetryAt time.Time `bson:"retry_at"`
	}
	err := r.states.Database().Collection("collection_attempts").FindOne(ctx, bson.M{"_id": admission, "source_id": source}).Decode(&attempt)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return time.Time{}, nil
	}
	return attempt.RetryAt, err
}

func (r *Source) MarkUnresolved(ctx context.Context, source, admission string, retry, now time.Time) error {
	filter := bson.M{"_id": source, "admission_request_id": admission, "block_reason": bson.M{"$exists": false}}
	block := bson.M{"block_id": admission, "block_reason": "unresolved_admission", "retry_at": retry, "updated_at": now}
	_, err := r.states.UpdateOne(ctx, filter, bson.M{"$set": block})
	return err
}

func (r *Source) Reserve(ctx context.Context, source, request string, now, next time.Time) (bool, error) {
	filter := bson.M{"_id": source, "block_id": bson.M{"$exists": false}, "block_reason": bson.M{"$exists": false}, "next_start_at": bson.M{"$lte": now}, "$or": bson.A{bson.M{"admission_request_id": bson.M{"$exists": false}}, bson.M{"lease_expires_at": bson.M{"$lte": now}}}}
	reservation := bson.M{"admission_request_id": request, "lease_expires_at": next, "last_start_at": now, "next_start_at": next, "updated_at": now}
	result, err := r.states.UpdateOne(ctx, filter, bson.M{"$set": reservation})
	return err == nil && result.MatchedCount == 1, err
}

func (r *Source) Finish(ctx context.Context, source, request string, next, updated time.Time, blocked bool, retry time.Time) (bool, error) {
	fields := bson.M{"next_start_at": next, "updated_at": updated}
	update := bson.M{"$set": fields}
	if blocked {
		fields["block_id"], fields["block_reason"], fields["retry_at"] = request, "source_blocked", retry
	} else {
		update["$unset"] = bson.M{"admission_request_id": "", "lease_expires_at": ""}
	}
	result, err := r.states.UpdateOne(ctx, bson.M{"_id": source, "admission_request_id": request, "lease_expires_at": bson.M{"$gt": updated}, "block_id": bson.M{"$exists": false}, "block_reason": bson.M{"$exists": false}}, update)
	return err == nil && result.MatchedCount == 1, err
}

func (r *Source) Cancel(ctx context.Context, source, request string, now time.Time) (bool, error) {
	filter := bson.M{"_id": source, "admission_request_id": request, "lease_expires_at": bson.M{"$gt": now}, "block_id": bson.M{"$exists": false}, "block_reason": bson.M{"$exists": false}}
	update := bson.M{"$set": bson.M{"next_start_at": now, "updated_at": now}, "$unset": bson.M{"admission_request_id": "", "lease_expires_at": ""}}
	result, err := r.states.UpdateOne(ctx, filter, update)
	return err == nil && result.MatchedCount == 1, err
}

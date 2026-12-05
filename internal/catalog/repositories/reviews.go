package repositories

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/requests"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Reviews stores identity and anomaly reviews with their manual decisions.
type Reviews struct{ db *mongo.Database }

func NewReviews(db *mongo.Database) *Reviews { return &Reviews{db: db} }

func (r *Reviews) collection() *mongo.Collection { return r.db.Collection("catalog_reviews") }

// GetReview reads one saved review.
func (r *Reviews) GetReview(ctx context.Context, id string) (models.ReviewRecord, error) {
	var saved models.ReviewRecord
	err := r.collection().FindOne(ctx, bson.M{"_id": id}).Decode(&saved)
	return saved, readError(err)
}

// GetReviewWithContext reads a review and its optional display context.
func (r *Reviews) GetReviewWithContext(ctx context.Context, id string) (models.ReviewWithContext, error) {
	pipeline := mongo.Pipeline{{{Key: "$match", Value: bson.M{"_id": id}}}}
	pipeline = append(pipeline, reviewContextStages(false)...)
	rows, err := r.collection().Aggregate(ctx, pipeline)
	if err != nil {
		return models.ReviewWithContext{}, err
	}
	defer func() { _ = rows.Close(ctx) }()
	if !rows.Next(ctx) {
		if err := rows.Err(); err != nil {
			return models.ReviewWithContext{}, err
		}
		return models.ReviewWithContext{}, models.ErrRecordMissing
	}
	var result models.ReviewWithContext
	if err := rows.Decode(&result); err != nil {
		return models.ReviewWithContext{}, err
	}
	return result, nil
}

func reviewContextStages(offerJoined bool) mongo.Pipeline {
	var pipeline mongo.Pipeline
	if !offerJoined {
		pipeline = append(pipeline, reviewOfferLookup())
	}
	return append(pipeline,
		bson.D{{Key: "$lookup", Value: bson.M{"from": "catalog_sources", "localField": "review_offer.source_id", "foreignField": "_id", "as": "context_source"}}},
		bson.D{{Key: "$lookup", Value: bson.M{"from": "price_observations", "localField": "observation_id", "foreignField": "_id", "let": bson.M{"offer": "$offer_id"}, "pipeline": mongo.Pipeline{
			{{Key: "$match", Value: bson.M{"$expr": bson.M{"$eq": bson.A{"$offer_id", "$$offer"}}}}},
			{{Key: "$project", Value: bson.M{"identity_evidence.title": 1}}},
		}, "as": "context_observation"}}},
		bson.D{{Key: "$set", Value: bson.M{
			"offer_url":      bson.M{"$first": "$review_offer.normalized_url"},
			"store_name":     bson.M{"$first": "$context_source.store_name"},
			"observed_title": bson.M{"$first": "$context_observation.identity_evidence.title"},
		}}},
		bson.D{{Key: "$unset", Value: bson.A{"review_offer", "review_source_doc", "context_source", "context_observation"}}},
	)
}

func reviewOfferLookup() bson.D {
	return bson.D{{Key: "$lookup", Value: bson.M{
		"from": "catalog_offers", "localField": "offer_id", "foreignField": "_id", "as": "review_offer",
		"pipeline": mongo.Pipeline{{{Key: "$project", Value: bson.M{"normalized_url": 1, "source_id": 1}}}},
	}}}
}

// ObservationForReview reads the bounded preview facts for one observation.
// The offer ID must match. The projection reads saved observation fields only
// and never the raw evidence collection.
func (r *Reviews) ObservationForReview(ctx context.Context, observationID string, offer bson.ObjectID) (models.ReviewObservation, error) {
	projection := bson.M{
		"_id": 1, "collected_at": 1, "availability": 1, "identity_evidence": 1,
		"price_cents": 1, "payment_condition": 1,
	}
	var observation models.ReviewObservation
	err := r.db.Collection("price_observations").
		FindOne(ctx, bson.M{"_id": observationID, "offer_id": offer}, options.FindOne().SetProjection(projection)).
		Decode(&observation)
	return observation, readError(err)
}

// CreateReview saves one pending review. A duplicate observation and kind
// returns the saved review so a redelivery creates no second review.
func (r *Reviews) CreateReview(ctx context.Context, record models.ReviewRecord) (models.ReviewRecord, bool, error) {
	_, err := r.collection().InsertOne(ctx, record)
	if err == nil {
		return record, true, nil
	}
	if !mongo.IsDuplicateKeyError(err) {
		return models.ReviewRecord{}, false, err
	}
	var saved models.ReviewRecord
	readErr := r.collection().FindOne(ctx, bson.M{"observation_id": record.ObservationID, "kind": record.Kind}).Decode(&saved)
	if readErr != nil {
		return models.ReviewRecord{}, false, readError(readErr)
	}
	return saved, false, nil
}

// FinalizeReview applies one final manual decision to a pending review. A
// non-pending review is never overwritten.
func (r *Reviews) FinalizeReview(ctx context.Context, id string, fields bson.M) (bool, error) {
	filter := bson.M{"_id": id, "status": models.ReviewStatusPending}
	result, err := r.collection().UpdateOne(ctx, filter, bson.M{"$set": fields})
	return err == nil && result.MatchedCount == 1, err
}

// SaveReviewAudit inserts one audit record for a final decision. The review ID
// is the audit ID, so a repeated write repairs a missing audit and never
// changes a saved audit. It uses insert only, which matches the application
// role grants.
func (r *Reviews) SaveReviewAudit(ctx context.Context, record models.ReviewAuditRecord) error {
	_, err := r.db.Collection("catalog_review_audit").InsertOne(ctx, record)
	if mongo.IsDuplicateKeyError(err) {
		return nil
	}
	return err
}

// ListReviews returns one page of reviews ordered by creation time and ID with
// the opaque cursor for the next page. Domain filters by source host.
func (r *Reviews) ListReviews(ctx context.Context, kind, status, domain, cursor string, limit int) ([]models.ReviewWithContext, *string, error) {
	if limit < 1 || limit > 100 {
		return nil, nil, catalog.ErrInvalidInput
	}
	filters := requests.CanonicalFilters(map[string]string{"kind": kind, "status": status, "domain": domain})
	filter := bson.D{}
	if kind != "" {
		filter = append(filter, bson.E{Key: "kind", Value: kind})
	}
	if status != "" {
		filter = append(filter, bson.E{Key: "status", Value: status})
	}
	if cursor != "" {
		last, err := requests.DecodeCursor(cursor, requests.CursorScope{Route: "reviews", Filters: filters})
		if err != nil {
			return nil, nil, err
		}
		filter = append(filter, bson.E{Key: "$or", Value: bson.A{
			bson.M{"created_at": bson.M{"$lt": last.Time}},
			bson.M{"created_at": last.Time, "_id": bson.M{"$lt": last.ID}},
		}})
	}
	pipeline := mongo.Pipeline{{{Key: "$match", Value: filter}}}
	if domain != "" {
		pipeline = append(pipeline,
			reviewOfferLookup(),
			bson.D{{Key: "$addFields", Value: bson.M{"review_source": bson.M{"$first": "$review_offer.source_id"}}}},
			bson.D{{Key: "$lookup", Value: bson.M{"from": "catalog_sources", "localField": "review_source", "foreignField": "_id", "as": "review_source_doc"}}},
			bson.D{{Key: "$match", Value: bson.M{"review_source_doc.host": strings.ToLower(strings.TrimSpace(domain))}}},
		)
	}
	pipeline = append(pipeline,
		bson.D{{Key: "$sort", Value: bson.D{{Key: "created_at", Value: -1}, {Key: "_id", Value: -1}}}},
		bson.D{{Key: "$limit", Value: int64(limit + 1)}},
	)
	pipeline = append(pipeline, reviewContextStages(domain != "")...)
	rows, err := r.collection().Aggregate(ctx, pipeline)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = rows.Close(ctx) }()
	var saved []models.ReviewWithContext
	if err := rows.All(ctx, &saved); err != nil {
		return nil, nil, err
	}
	var next *string
	if len(saved) > limit {
		saved = saved[:limit]
		last := saved[len(saved)-1]
		next = requests.EncodeCursor(requests.CursorScope{Route: "reviews", Filters: filters}, requests.CursorPosition{Time: last.CreatedAt.UTC(), ID: last.ID})
	}
	return saved, next, nil
}

// LatestPublishedAt returns the newest published collection time for an offer.
func (r *Reviews) LatestPublishedAt(ctx context.Context, offer bson.ObjectID) (time.Time, bool, error) {
	var saved struct {
		CollectedAt time.Time `bson:"collected_at"`
	}
	err := r.db.Collection("offer_publications").FindOne(ctx,
		bson.M{"offer_id": offer, "decision": models.PublicationDecisionPublished},
		options.FindOne().SetSort(bson.D{{Key: "collected_at", Value: -1}, {Key: "_id", Value: -1}})).Decode(&saved)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, err
	}
	return saved.CollectedAt, true, nil
}

// Observation reads the saved facts for one observation.
func (r *Reviews) Observation(ctx context.Context, key string, offer bson.ObjectID) (models.PublicationObservation, error) {
	var observation models.PublicationObservation
	err := r.db.Collection("price_observations").FindOne(ctx, bson.M{"_id": key, "offer_id": offer}).Decode(&observation)
	return observation, readError(err)
}

// PriorPrices returns at most the seven most recent eligible published prices
// before the candidate collected time. A published decision or a held decision
// with an approved review counts.
func (r *Reviews) PriorPrices(ctx context.Context, offer bson.ObjectID, before time.Time) ([]int64, error) {
	pipeline := mongo.Pipeline{
		{{Key: "$match", Value: bson.M{"offer_id": offer, "collected_at": bson.M{"$lt": before}}}},
		{{Key: "$lookup", Value: bson.M{"from": "catalog_reviews", "localField": "_id", "foreignField": "observation_id", "as": "review"}}},
		{{Key: "$match", Value: bson.M{"$or": bson.A{
			bson.M{"decision": models.PublicationDecisionPublished},
			bson.M{"review.status": models.ReviewStatusApproved, "review.publication_effect": bson.M{"$in": bson.A{
				models.PublicationEffectCurrent, models.PublicationEffectHistoryOnly,
			}}},
		}}}},
		{{Key: "$sort", Value: bson.D{{Key: "collected_at", Value: -1}, {Key: "_id", Value: -1}}}},
		{{Key: "$lookup", Value: bson.M{"from": "price_observations", "localField": "_id", "foreignField": "_id", "as": "observation"}}},
		{{Key: "$unwind", Value: "$observation"}},
		{{Key: "$match", Value: bson.M{"observation.offer_id": offer, "observation.price_cents": bson.M{"$gte": int64(1), "$lte": int64(9007199254740991)}, "$expr": bson.M{"$eq": bson.A{"$collected_at", "$observation.collected_at"}}}}},
		{{Key: "$limit", Value: int64(7)}},
	}
	rows, err := r.db.Collection("offer_publications").Aggregate(ctx, pipeline)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close(ctx) }()
	var history []struct {
		Observation models.PublicationObservation `bson:"observation"`
	}
	if err := rows.All(ctx, &history); err != nil {
		return nil, err
	}
	prices := make([]int64, 0, len(history))
	for _, entry := range history {
		if entry.Observation.PriceCents != nil {
			prices = append(prices, *entry.Observation.PriceCents)
		}
	}
	return prices, nil
}

// PublishObservation records one approved observation for public reads. A
// saved publication for the same observation is kept without a second effect.
func (r *Reviews) PublishObservation(ctx context.Context, decision models.PublicationDecision) error {
	_, err := r.db.Collection("offer_publications").InsertOne(ctx, decision)
	if mongo.IsDuplicateKeyError(err) {
		return nil
	}
	return err
}

// FindReviewByObservation reads the current review for one observation and kind.
func (r *Reviews) FindReviewByObservation(ctx context.Context, observationID, kind string) (models.ReviewRecord, error) {
	var saved models.ReviewRecord
	err := r.collection().FindOne(ctx, bson.M{"observation_id": observationID, "kind": kind}).Decode(&saved)
	return saved, readError(err)
}

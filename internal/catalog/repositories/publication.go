package repositories

import (
	"context"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

type Publication struct {
	db             *mongo.Database
	insertDecision func(context.Context, *mongo.Collection, models.PublicationDecision) error
}

func NewPublication(db *mongo.Database, insert func(context.Context, *mongo.Collection, models.PublicationDecision) error) *Publication {
	if insert == nil {
		insert = func(ctx context.Context, collection *mongo.Collection, decision models.PublicationDecision) error {
			_, err := collection.InsertOne(ctx, decision)
			return err
		}
	}
	return &Publication{db: db, insertDecision: insert}
}

func (r Publication) Find(ctx context.Context, key string) (models.PublicationDecision, error) {
	var saved models.PublicationDecision
	err := r.db.Collection("offer_publications").FindOne(ctx, bson.M{"_id": key}).Decode(&saved)
	return saved, readError(err)
}

func (r Publication) Observation(ctx context.Context, key string, offer bson.ObjectID) (models.PublicationObservation, error) {
	var candidate models.PublicationObservation
	err := r.db.Collection("price_observations").FindOne(ctx, bson.M{"_id": key, "offer_id": offer}).Decode(&candidate)
	return candidate, readError(err)
}

func (r Publication) PriorPrices(ctx context.Context, offer bson.ObjectID, candidate models.PublicationObservation) ([]int64, error) {
	pipeline := mongo.Pipeline{
		{{Key: "$match", Value: bson.M{"offer_id": offer, "collected_at": bson.M{"$lt": candidate.CollectedAt}}}},
		// The anomaly median uses the same publication rule as public reads: an
		// initial published decision or a held decision with an approved review.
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

func (r Publication) Insert(ctx context.Context, decision models.PublicationDecision) error {
	return r.insertDecision(ctx, r.db.Collection("offer_publications"), decision)
}

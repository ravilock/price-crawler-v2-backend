package catalog

import (
	"context"
	"errors"
	"math/big"
	"sort"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// holdPrice applies the 20% threshold to earlier published prices.
// The caller supplies at most the seven most recent eligible prices.
func holdPrice(candidate int64, earlier []int64) bool {
	if len(earlier) < 5 {
		return false
	}
	prices := append([]int64(nil), earlier...)
	sort.Slice(prices, func(i, j int) bool { return prices[i] < prices[j] })
	middle := len(prices) / 2
	// Compare 5*candidate with 4*median without rounding or overflow.
	left := new(big.Int).Mul(big.NewInt(candidate), big.NewInt(10))
	medianTwice := new(big.Int).SetInt64(prices[middle])
	if len(prices)%2 == 0 {
		medianTwice.Add(medianTwice, big.NewInt(prices[middle-1]))
	} else {
		medianTwice.Mul(medianTwice, big.NewInt(2))
	}
	right := medianTwice.Mul(medianTwice, big.NewInt(4))
	return left.Cmp(right) <= 0
}

// publicationObservation contains only the fields needed for the decision.
type publicationObservation struct {
	ID          string        `bson:"_id"`
	OfferID     bson.ObjectID `bson:"offer_id"`
	CollectedAt time.Time     `bson:"collected_at"`
	PriceCents  *int64        `bson:"price_cents"`
}

type publicationDecision struct {
	ID          string        `bson:"_id"`
	OfferID     bson.ObjectID `bson:"offer_id"`
	CollectedAt time.Time     `bson:"collected_at"`
	DecidedAt   time.Time     `bson:"decided_at"`
	Decision    string        `bson:"decision"`
	Reason      string        `bson:"reason"`
}

// savePublication reads the saved observation before it writes the decision.
func savePublication(ctx context.Context, db *mongo.Database, requestID string, offerID bson.ObjectID, now time.Time) (publicationDecision, error) {
	return savePublicationWithInsert(ctx, db, requestID, offerID, now, func(ctx context.Context, collection *mongo.Collection, decision publicationDecision) error {
		_, err := collection.InsertOne(ctx, decision)
		return err
	})
}

func savePublicationWithInsert(ctx context.Context, db *mongo.Database, requestID string, offerID bson.ObjectID, now time.Time, insert func(context.Context, *mongo.Collection, publicationDecision) error) (publicationDecision, error) {
	publications := db.Collection("offer_publications")
	var saved publicationDecision
	err := publications.FindOne(ctx, bson.M{"_id": requestID}).Decode(&saved)
	if err == nil {
		if saved.OfferID != offerID {
			return publicationDecision{}, ErrInvalidInput
		}
		return saved, nil
	}
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return publicationDecision{}, err
	}
	var candidate publicationObservation
	if err := db.Collection("price_observations").FindOne(ctx, bson.M{"_id": requestID, "offer_id": offerID}).Decode(&candidate); err != nil {
		return publicationDecision{}, err
	}
	result := publicationDecision{ID: requestID, OfferID: offerID, CollectedAt: candidate.CollectedAt, DecidedAt: now.UTC(), Decision: "published", Reason: "accepted"}
	if candidate.PriceCents != nil {
		pipeline := mongo.Pipeline{
			{{Key: "$match", Value: bson.M{"offer_id": offerID, "decision": "published", "collected_at": bson.M{"$lt": candidate.CollectedAt}}}},
			{{Key: "$sort", Value: bson.D{{Key: "collected_at", Value: -1}, {Key: "_id", Value: -1}}}},
			{{Key: "$lookup", Value: bson.M{"from": "price_observations", "localField": "_id", "foreignField": "_id", "as": "observation"}}},
			{{Key: "$unwind", Value: "$observation"}},
			{{Key: "$match", Value: bson.M{"observation.offer_id": offerID, "observation.price_cents": bson.M{"$gte": int64(1), "$lte": int64(9007199254740991)}, "$expr": bson.M{"$eq": bson.A{"$collected_at", "$observation.collected_at"}}}}},
			{{Key: "$limit", Value: int64(7)}},
		}
		rows, err := publications.Aggregate(ctx, pipeline)
		if err != nil {
			return publicationDecision{}, err
		}
		defer func() { _ = rows.Close(ctx) }()
		var history []struct {
			Observation publicationObservation `bson:"observation"`
		}
		if err := rows.All(ctx, &history); err != nil {
			return publicationDecision{}, err
		}
		prices := make([]int64, 0, len(history))
		for _, entry := range history {
			if entry.Observation.PriceCents != nil {
				prices = append(prices, *entry.Observation.PriceCents)
			}
		}
		if holdPrice(*candidate.PriceCents, prices) {
			result.Decision, result.Reason = "held", "price_drop"
		}
	}
	err = insert(ctx, publications, result)
	if err == nil {
		return result, nil
	}
	// A read resolves a duplicate write or a response that did not arrive.
	if readErr := publications.FindOne(ctx, bson.M{"_id": requestID}).Decode(&saved); readErr == nil && saved.OfferID == offerID {
		return saved, nil
	}
	return publicationDecision{}, err
}

package repositories

import (
	"context"
	"time"

	catalogmodels "github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	monitoringmodels "github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// EligiblePrices reads the full-tuple price set S(E) for one product. It uses
// the same publication rule as public reads but excludes history-only prices.
func (s *Store) EligiblePrices(ctx context.Context, productID bson.ObjectID, point monitoringmodels.EventPoint) (monitoringmodels.PriceSet, error) {
	if productID.IsZero() {
		return monitoringmodels.PriceSet{}, monitoring.ErrInvalidInput
	}
	rows, err := s.eligibleRows(ctx, productID, point)
	if err != nil {
		return monitoringmodels.PriceSet{}, err
	}
	options := make([]monitoringmodels.PriceOption, 0, len(rows))
	for _, row := range rows {
		options = append(options, monitoringmodels.PriceOption{
			OfferID: row.OfferID, ObservationID: row.ObservationID,
			CollectedAt: row.CollectedAt, PriceCents: row.PriceCents,
		})
	}
	return monitoringmodels.BuildPriceSet(options), nil
}

type eligibleRow struct {
	OfferID       bson.ObjectID `bson:"offer_id"`
	ObservationID string        `bson:"observation_id"`
	CollectedAt   time.Time     `bson:"collected_at"`
	PriceCents    int64         `bson:"price_cents"`
}

// eligibleRows applies the ordered tuple filter before selecting the newest
// observation for each offer. The 24-hour test is strict. It merges two
// sources by observation ID: a publication row, and a current approval that
// has no publication row yet. The second source lets a new rule evaluate a
// current approval before the reconciler repairs its publication row.
func (s *Store) eligibleRows(ctx context.Context, productID bson.ObjectID, point monitoringmodels.EventPoint) ([]eligibleRow, error) {
	currentReviews := bson.M{"$elemMatch": bson.M{
		"status": catalogmodels.ReviewStatusApproved, "publication_effect": catalogmodels.PublicationEffectCurrent,
	}}
	historyOnlyReviews := bson.M{"$elemMatch": bson.M{
		"status": catalogmodels.ReviewStatusApproved, "publication_effect": catalogmodels.PublicationEffectHistoryOnly,
	}}
	approvedReviews := bson.M{"$filter": bson.M{
		"input": "$reviews", "as": "review",
		"cond": bson.M{"$and": bson.A{
			bson.M{"$eq": bson.A{"$$review.status", catalogmodels.ReviewStatusApproved}},
			bson.M{"$eq": bson.A{"$$review.publication_effect", catalogmodels.PublicationEffectCurrent}},
		}},
	}}
	visibleAt := bson.M{"$cond": bson.A{
		bson.M{"$gt": bson.A{bson.M{"$size": approvedReviews}, 0}},
		bson.M{"$let": bson.M{
			"vars": bson.M{"review": bson.M{"$arrayElemAt": bson.A{approvedReviews, 0}}},
			"in":   "$$review.decided_at",
		}},
		"$publications.decided_at",
	}}
	// Source A reads one publication row and its optional reviewed approval.
	publicationSource := mongo.Pipeline{
		bson.D{{Key: "$match", Value: bson.M{"link.product_id": productID}}},
		bson.D{{Key: "$lookup", Value: bson.M{
			"from": "offer_publications", "localField": "_id", "foreignField": "offer_id", "as": "publications",
		}}},
		bson.D{{Key: "$unwind", Value: "$publications"}},
		bson.D{{Key: "$lookup", Value: bson.M{
			"from": "catalog_reviews", "localField": "publications._id", "foreignField": "observation_id", "as": "reviews",
		}}},
		// A current approval is authoritative. A published decision without a
		// current approval is valid only when no history-only approval exists.
		bson.D{{Key: "$match", Value: bson.M{"$or": bson.A{
			bson.M{"reviews": currentReviews},
			bson.M{
				"publications.decision": catalogmodels.PublicationDecisionPublished,
				"reviews":               bson.M{"$not": historyOnlyReviews},
			},
		}}}},
		bson.D{{Key: "$project", Value: bson.M{
			"_id": 0, "offer_id": "$_id", "observation_id": "$publications._id", "visible_at": visibleAt,
		}}},
	}
	// Source B reads one current approval without a publication row. The review
	// decision time is the visible time.
	approvalSource := mongo.Pipeline{
		bson.D{{Key: "$match", Value: bson.M{
			"status": catalogmodels.ReviewStatusApproved, "publication_effect": catalogmodels.PublicationEffectCurrent,
		}}},
		bson.D{{Key: "$lookup", Value: bson.M{
			"from": "catalog_offers", "localField": "offer_id", "foreignField": "_id", "as": "offer",
		}}},
		bson.D{{Key: "$unwind", Value: "$offer"}},
		bson.D{{Key: "$match", Value: bson.M{"offer.link.product_id": productID}}},
		bson.D{{Key: "$project", Value: bson.M{
			"_id": 0, "offer_id": "$offer_id", "observation_id": "$observation_id", "visible_at": "$decided_at",
		}}},
	}
	stages := append(mongo.Pipeline{}, publicationSource...)
	stages = append(stages, bson.D{{Key: "$unionWith", Value: bson.M{"coll": "catalog_reviews", "pipeline": approvalSource}}})
	stages = append(stages,
		bson.D{{Key: "$lookup", Value: bson.M{
			"from": "price_observations", "localField": "observation_id", "foreignField": "_id", "as": "observation",
		}}},
		bson.D{{Key: "$unwind", Value: "$observation"}},
		bson.D{{Key: "$match", Value: bson.M{
			"$expr": bson.M{"$eq": bson.A{"$observation.offer_id", "$offer_id"}},
		}}},
		bson.D{{Key: "$addFields", Value: bson.M{"effective_at": bson.M{"$max": bson.A{"$observation.collected_at", "$visible_at"}}}}},
		bson.D{{Key: "$match", Value: bson.M{"$expr": tupleAtOrBefore(point)}}},
		// Select the newest observation per offer before the availability and
		// price checks. A newer unavailable observation hides older prices.
		bson.D{{Key: "$sort", Value: bson.D{
			{Key: "observation.collected_at", Value: -1},
			{Key: "observation._id", Value: -1},
		}}},
		bson.D{{Key: "$group", Value: bson.M{
			"_id": "$offer_id",
			"row": bson.M{"$first": bson.M{
				"offer_id": "$offer_id", "observation_id": "$observation._id",
				"collected_at": "$observation.collected_at", "price_cents": "$observation.price_cents",
				"availability": "$observation.availability",
			}},
		}}},
		bson.D{{Key: "$replaceRoot", Value: bson.M{"newRoot": "$row"}}},
		bson.D{{Key: "$match", Value: bson.M{
			"availability": "available",
			"price_cents":  bson.M{"$gte": int64(1)},
		}}},
		bson.D{{Key: "$match", Value: bson.M{"$expr": bson.M{"$lt": bson.A{
			point.EffectiveAt,
			bson.M{"$add": bson.A{"$collected_at", int64(24 * time.Hour / time.Millisecond)}},
		}}}}},
	)
	rows, err := s.offers.Aggregate(ctx, stages)
	if err != nil {
		return nil, monitoring.ErrUnavailable
	}
	defer func() { _ = rows.Close(ctx) }()
	var result []eligibleRow
	if err := rows.All(ctx, &result); err != nil {
		return nil, monitoring.ErrUnavailable
	}
	return result, nil
}

// tupleAtOrBefore keeps observations ordered by effective time, collection
// time, then observation ID. A creation point accepts every observation with
// effective_at <= created_at, matching the creation-time reconstruction rule.
func tupleAtOrBefore(point monitoringmodels.EventPoint) bson.M {
	if point.ObservationID == "" {
		return bson.M{"$lte": bson.A{"$effective_at", point.EffectiveAt}}
	}
	return bson.M{"$or": bson.A{
		bson.M{"$lt": bson.A{"$effective_at", point.EffectiveAt}},
		bson.M{"$and": bson.A{
			bson.M{"$eq": bson.A{"$effective_at", point.EffectiveAt}},
			bson.M{"$lt": bson.A{"$observation.collected_at", point.CollectedAt}},
		}},
		bson.M{"$and": bson.A{
			bson.M{"$eq": bson.A{"$effective_at", point.EffectiveAt}},
			bson.M{"$eq": bson.A{"$observation.collected_at", point.CollectedAt}},
			bson.M{"$lte": bson.A{"$observation._id", point.ObservationID}},
		}},
	}}
}

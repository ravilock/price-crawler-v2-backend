package catalog

import (
	"context"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func (s *PublicStore) Compare(ctx context.Context, product string, now time.Time) (Comparison, error) {
	id, err := bson.ObjectIDFromHex(product)
	if err != nil {
		return Comparison{}, ErrInvalidInput
	}
	pipeline := publishedPipeline(bson.D{{Key: "_id", Value: id}})
	pipeline = append(pipeline, bson.D{{Key: "$sort", Value: bson.D{
		{Key: "offer._id", Value: 1}, {Key: "observation.collected_at", Value: -1}, {Key: "observation._id", Value: -1},
	}}},
		bson.D{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$offer._id"}, {Key: "latest", Value: bson.D{{Key: "$first", Value: "$$ROOT"}}}}}},
		bson.D{{Key: "$replaceRoot", Value: bson.D{{Key: "newRoot", Value: "$latest"}}}},
		bson.D{{Key: "$sort", Value: bson.D{{Key: "offer._id", Value: 1}}}},
	)
	rows, err := s.readRows(ctx, pipeline)
	if err != nil {
		return Comparison{}, err
	}
	if len(rows) == 0 {
		return Comparison{}, ErrNotFound
	}
	return compareRows(rows, now), nil
}

func compareRows(rows []publishedRow, now time.Time) Comparison {
	result := Comparison{Offers: []OfferSummary{}, BestOfferIDs: []string{}}
	if len(rows) == 0 {
		return result
	}
	result.Product = rows[0].Product.public()
	seen := make(map[bson.ObjectID]bool)
	var lowest int64
	for _, row := range rows {
		if seen[row.Offer.ID] {
			continue
		}
		seen[row.Offer.ID] = true
		collected := row.Observation.CollectedAt.UTC()
		current := now.Before(collected.Add(24 * time.Hour))
		freshness := "expired"
		if current {
			freshness = "current"
		}
		price := row.price()
		eligible := current && !collected.After(now) && row.Observation.Availability == "available" && price != nil
		offer := OfferSummary{ID: row.Offer.ID.Hex(), Store: row.Source.Name, URL: row.Offer.URL, Price: price,
			Availability: row.Observation.Availability, CollectedAt: collected, Freshness: freshness, Eligible: eligible}
		result.Offers = append(result.Offers, offer)
		if !eligible {
			continue
		}
		if len(result.BestOfferIDs) == 0 || price.AmountCents < lowest {
			lowest = price.AmountCents
			result.BestOfferIDs = []string{offer.ID}
		} else if price.AmountCents == lowest {
			result.BestOfferIDs = append(result.BestOfferIDs, offer.ID)
		}
	}
	return result
}

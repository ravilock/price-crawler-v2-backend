package repositories

import (
	"context"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func (s *PublicStore) ComparisonRows(ctx context.Context, id bson.ObjectID) ([]models.ComparisonRow, error) {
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
		return nil, err
	}
	result := make([]models.ComparisonRow, 0, len(rows))
	for _, row := range rows {
		result = append(result, models.ComparisonRow{
			ProductID: row.Product.ID.Hex(), Title: row.Product.Title, Brand: row.Product.Brand, Model: row.Product.Model,
			Variant: row.Product.Variant.Description, Packaging: row.Product.Packaging.Description, UnitCount: row.Product.Packaging.UnitCount,
			OfferID: row.Offer.ID, URL: row.Offer.URL, Store: row.Source.Name, Availability: row.Observation.Availability,
			CollectedAt: row.Observation.CollectedAt, PriceCents: row.Observation.PriceCents, PaymentCondition: row.Observation.PaymentCondition,
			OfferImage: row.Offer.Image,
		})
	}
	return result, nil
}

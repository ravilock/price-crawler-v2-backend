package repositories

import (
	"context"
	"errors"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func (s *Store) Products(ctx context.Context) ([]models.Product, error) {
	cursor, err := s.products.Find(ctx, bson.D{}, options.Find().
		SetSort(bson.D{{Key: "title_normalized", Value: 1}, {Key: "_id", Value: 1}}).
		SetProjection(bson.M{"title_normalized": 1, "variant.description": 1, "packaging.description": 1}))
	if err != nil {
		return nil, monitoring.ErrUnavailable
	}
	var docs []struct {
		ID        bson.ObjectID `bson:"_id"`
		Title     string        `bson:"title_normalized"`
		Variant   struct{ Description string }
		Packaging struct{ Description string }
	}
	if err := cursor.All(ctx, &docs); err != nil {
		return nil, monitoring.ErrUnavailable
	}
	products := make([]models.Product, 0, len(docs))
	for _, doc := range docs {
		products = append(products, models.Product{ID: doc.ID, Title: doc.Title,
			Variant: doc.Variant.Description, Packaging: doc.Packaging.Description})
	}
	return products, nil
}

func (s *Store) CheckProduct(ctx context.Context, id bson.ObjectID) error {
	err := s.products.FindOne(ctx, bson.M{"_id": id},
		options.FindOne().SetProjection(bson.M{"_id": 1})).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return monitoring.ErrNotFound
	}
	if err != nil {
		return monitoring.ErrUnavailable
	}
	return nil
}

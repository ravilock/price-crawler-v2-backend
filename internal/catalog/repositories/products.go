package repositories

import (
	"context"
	"errors"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"time"
)

func (s *PublicStore) InsertProduct(ctx context.Context, doc ProductRecord) error {
	now := time.Now().UTC()
	data := bson.M{"_id": doc.ID, "title_normalized": doc.Title, "variant": doc.Variant, "packaging": doc.Packaging, "created_at": now, "updated_at": now}
	if doc.Brand != "" {
		data["brand"] = doc.Brand
	}
	if doc.Model != "" {
		data["model"] = doc.Model
	}
	if doc.GTIN != "" {
		data["gtin"] = doc.GTIN
	}
	_, err := s.products.InsertOne(ctx, data)
	if mongo.IsDuplicateKeyError(err) {
		return ErrDuplicateProduct
	}
	return err
}

func (s *PublicStore) FindProduct(ctx context.Context, id bson.ObjectID) (ProductRecord, error) {
	var saved productDocument
	err := s.products.FindOne(ctx, bson.M{"_id": id}).Decode(&saved)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return ProductRecord{}, ErrNotFound
	}
	return saved, err
}

func (s *PublicStore) ListOperatorProducts(ctx context.Context, cursor string, limit int) (OperatorProductPage, error) {
	page := OperatorProductPage{Items: []OperatorProduct{}}
	if limit < 1 || limit > 100 {
		return page, ErrInvalidInput
	}
	filter := bson.M{}
	if cursor != "" {
		last, err := decodeCursor(cursor, "operator_products", "")
		if err != nil {
			return page, err
		}
		id, _ := bson.ObjectIDFromHex(last.ID)
		filter = bson.M{"$or": bson.A{bson.M{"title_normalized": bson.M{"$gt": last.Title}}, bson.M{"title_normalized": last.Title, "_id": bson.M{"$gt": id}}}}
	}
	rows, err := s.products.Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "title_normalized", Value: 1}, {Key: "_id", Value: 1}}).SetLimit(int64(limit+1)))
	if err != nil {
		return page, err
	}
	defer func() { _ = rows.Close(ctx) }()
	var docs []productDocument
	if err := rows.All(ctx, &docs); err != nil {
		return page, err
	}
	if len(docs) > limit {
		docs = docs[:limit]
		last := docs[len(docs)-1]
		page.NextCursor = encodeCursor(pageCursor{Route: "operator_products", Title: last.Title, ID: last.ID.Hex()})
	}
	for _, doc := range docs {
		page.Items = append(page.Items, OperatorProductFromRecord(doc))
	}
	return page, nil
}

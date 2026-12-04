package repositories

import (
	"context"
	"errors"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/requests"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"regexp"
	"time"
)

func (s *PublicStore) InsertProduct(ctx context.Context, doc ProductRecord) error {
	now := time.Now().UTC()
	displayTitle := doc.DisplayTitle
	if displayTitle == "" {
		displayTitle = doc.Title
	}
	displayVariant := doc.DisplayVariant
	if displayVariant == "" {
		displayVariant = doc.Variant.Description
	}
	displayPackaging := doc.DisplayPackaging
	if displayPackaging == "" {
		displayPackaging = doc.Packaging.Description
	}
	search := doc.Search
	if search == (models.SearchKeys{}) {
		search = catalog.ProductSearchKeys(displayTitle, doc.Brand, doc.Model)
	}
	data := bson.M{
		"_id": doc.ID, "title_normalized": doc.Title, "variant": doc.Variant, "packaging": doc.Packaging,
		"display_title": displayTitle, "display_variant": displayVariant, "display_packaging": displayPackaging,
		"search": search, "created_at": now, "updated_at": now,
	}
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

// FindProductsByGTIN returns products whose GTIN equals the observed value.
func (s *PublicStore) FindProductsByGTIN(ctx context.Context, gtin string) ([]ProductRecord, error) {
	return s.findProducts(ctx, bson.M{"gtin": gtin})
}

// FindProductsByBrandModel returns products whose brand and model match the
// observed values case-insensitively.
func (s *PublicStore) FindProductsByBrandModel(ctx context.Context, brand, model string) ([]ProductRecord, error) {
	return s.findProducts(ctx, bson.M{
		"brand": bson.M{"$regex": "^" + regexp.QuoteMeta(brand) + "$", "$options": "i"},
		"model": bson.M{"$regex": "^" + regexp.QuoteMeta(model) + "$", "$options": "i"},
	})
}

func (s *PublicStore) findProducts(ctx context.Context, filter bson.M) ([]ProductRecord, error) {
	rows, err := s.products.Find(ctx, filter, options.Find().SetLimit(50))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close(ctx) }()
	var docs []ProductRecord
	if err := rows.All(ctx, &docs); err != nil {
		return nil, err
	}
	return docs, nil
}

func (s *PublicStore) ListOperatorProducts(ctx context.Context, cursor string, limit int) (OperatorProductPage, error) {
	page := OperatorProductPage{Items: []OperatorProduct{}}
	if limit < 1 || limit > 100 {
		return page, ErrInvalidInput
	}
	filter := bson.M{}
	if cursor != "" {
		last, err := requests.DecodeCursor(cursor, requests.CursorScope{Route: "operator_products"})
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
		page.NextCursor = requests.EncodeCursor(requests.CursorScope{Route: "operator_products"}, requests.CursorPosition{Title: last.Title, ID: last.ID.Hex()})
	}
	for _, doc := range docs {
		page.Items = append(page.Items, OperatorProductFromRecord(doc))
	}
	return page, nil
}

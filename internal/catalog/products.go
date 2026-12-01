package catalog

import (
	"context"
	"errors"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var ErrProductConflict = errors.New("product conflict")

type ProductInput struct {
	Title     string    `json:"title"`
	Brand     *string   `json:"brand"`
	Model     *string   `json:"model"`
	GTIN      *string   `json:"gtin"`
	Variant   Variant   `json:"variant"`
	Packaging Packaging `json:"packaging"`
}

type ProductValidationError struct{ Fields map[string]string }

type OperatorProduct struct {
	Product
	GTIN string `json:"gtin,omitempty"`
}

type OperatorProductPage struct {
	Items      []OperatorProduct `json:"items"`
	NextCursor *string           `json:"nextCursor"`
}

func (p productDocument) operatorProduct() OperatorProduct {
	return OperatorProduct{Product: p.public(), GTIN: p.GTIN}
}

func (e *ProductValidationError) Error() string { return "invalid product" }

func normalizeText(value string) string {
	return strings.ToLower(strings.Join(strings.Fields(value), " "))
}

// validGTIN applies the GS1 check digit algorithm in section 7.9.1:
// https://ref.gs1.org/standards/genspecs/15.0.0/#page=465
// The sum includes the check digit. A valid sum is a multiple of ten.
func validGTIN(value string) bool {
	if len(value) != 8 && len(value) != 12 && len(value) != 13 && len(value) != 14 {
		return false
	}
	sum := 0
	for i := len(value) - 1; i >= 0; i-- {
		if value[i] < '0' || value[i] > '9' {
			return false
		}
		digit := int(value[i] - '0')
		if (len(value)-1-i)%2 == 1 {
			digit *= 3
		}
		sum += digit
	}
	return sum%10 == 0
}

func (p ProductInput) document() (productDocument, map[string]string) {
	fields := make(map[string]string)
	doc := productDocument{Title: normalizeText(p.Title), Variant: Variant{Description: strings.TrimSpace(p.Variant.Description)}, Packaging: Packaging{Description: strings.TrimSpace(p.Packaging.Description), UnitCount: p.Packaging.UnitCount}}
	if doc.Title == "" {
		fields["title"] = "required"
	}
	if doc.Variant.Description == "" {
		fields["variant.description"] = "required"
	}
	if doc.Packaging.Description == "" {
		fields["packaging.description"] = "required"
	}
	if doc.Packaging.UnitCount < 1 {
		fields["packaging.unitCount"] = "unit_count"
	}
	for _, optional := range []struct {
		name  string
		value *string
		dest  *string
	}{
		{"brand", p.Brand, &doc.Brand}, {"model", p.Model, &doc.Model},
	} {
		if optional.value != nil {
			*optional.dest = strings.TrimSpace(*optional.value)
			if *optional.dest == "" {
				fields[optional.name] = "required"
			}
		}
	}
	if p.GTIN != nil {
		doc.GTIN = *p.GTIN
		if !validGTIN(doc.GTIN) {
			fields["gtin"] = "format"
		}
	}
	return doc, fields
}

func matchesSavedProduct(a, b productDocument) bool {
	return normalizeText(a.Title) == normalizeText(b.Title) &&
		normalizeText(a.Brand) == normalizeText(b.Brand) &&
		normalizeText(a.Model) == normalizeText(b.Model) && a.GTIN == b.GTIN &&
		normalizeText(a.Variant.Description) == normalizeText(b.Variant.Description) &&
		normalizeText(a.Packaging.Description) == normalizeText(b.Packaging.Description) &&
		a.Packaging.UnitCount == b.Packaging.UnitCount
}

func (s *PublicStore) CreateProduct(ctx context.Context, productID string, input ProductInput) (OperatorProduct, bool, error) {
	id, err := bson.ObjectIDFromHex(productID)
	if err != nil {
		return OperatorProduct{}, false, ErrInvalidInput
	}
	doc, fields := input.document()
	if len(fields) != 0 {
		return OperatorProduct{}, false, &ProductValidationError{Fields: fields}
	}
	doc.ID = id
	now := time.Now().UTC()
	data := bson.M{"_id": id, "title_normalized": doc.Title, "variant": doc.Variant, "packaging": doc.Packaging, "created_at": now, "updated_at": now}
	if doc.Brand != "" {
		data["brand"] = doc.Brand
	}
	if doc.Model != "" {
		data["model"] = doc.Model
	}
	if doc.GTIN != "" {
		data["gtin"] = doc.GTIN
	}
	_, err = s.products.InsertOne(ctx, data)
	if err == nil {
		return doc.operatorProduct(), true, nil
	}
	if !mongo.IsDuplicateKeyError(err) {
		return OperatorProduct{}, false, err
	}
	var saved productDocument
	if err := s.products.FindOne(ctx, bson.M{"_id": id}).Decode(&saved); err != nil {
		return OperatorProduct{}, false, err
	}
	if !matchesSavedProduct(saved, doc) {
		return OperatorProduct{}, false, ErrProductConflict
	}
	return saved.operatorProduct(), false, nil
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
		page.Items = append(page.Items, doc.operatorProduct())
	}
	return page, nil
}

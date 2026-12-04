package repositories

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/assemblers"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

type PublicStore struct {
	products *mongo.Collection
	offerMu  sync.Mutex
}

func NewPublicStore(db *mongo.Database) *PublicStore {
	return &PublicStore{products: db.Collection("product_identities")}
}

func publicProduct(p productDocument, image *models.OfferImage) Product {
	return assemblers.ProductRecord(p, assemblers.ProductImage(image))
}

// productListRow decodes one grouped product row plus the offer image chosen
// for it.
type productListRow struct {
	models.ProductRecord `bson:",inline"`
	Offer                struct {
		Image *models.OfferImage `bson:"image"`
	} `bson:"offer"`
}

type publishedRow struct {
	Product productDocument `bson:",inline"`
	Offer   struct {
		ID    bson.ObjectID      `bson:"_id"`
		URL   string             `bson:"normalized_url"`
		Image *models.OfferImage `bson:"image"`
	} `bson:"offer"`
	Source struct {
		Name string `bson:"store_name"`
	} `bson:"source"`
	Observation struct {
		ID               string    `bson:"_id"`
		CollectedAt      time.Time `bson:"collected_at"`
		Availability     string    `bson:"availability"`
		PriceCents       *int64    `bson:"price_cents"`
		PaymentCondition string    `bson:"payment_condition"`
	} `bson:"observation"`
}

func (r publishedRow) price() *Price {
	if r.Observation.PriceCents == nil {
		return nil
	}
	return &Price{AmountCents: *r.Observation.PriceCents, Currency: "BRL", PaymentCondition: r.Observation.PaymentCondition}
}

// NOTE: These joins read publication history on each request.
// A future worker will rebuild one product read model after each observation and publication.
// See specs/003-catalog-comparison/research.md for the query analysis.
// publishedPipeline keeps only records with an approved link and saved decision.
func publishedPipeline(match bson.D) mongo.Pipeline {
	lookup := func(from, local, foreign, as string) bson.D {
		return bson.D{
			{
				Key: "$lookup", Value: bson.D{
					{Key: "from", Value: from},
					{Key: "localField", Value: local},
					{Key: "foreignField", Value: foreign},
					{Key: "as", Value: as},
				},
			},
		}
	}
	unwind := func(path string) bson.D { return bson.D{{Key: "$unwind", Value: "$" + path}} }
	return mongo.Pipeline{
		{{Key: "$match", Value: match}},
		lookup("catalog_offers", "_id", "link.product_id", "offer"), unwind("offer"),
		lookup("catalog_sources", "offer.source_id", "_id", "source"), unwind("source"),
		lookup("offer_publications", "offer._id", "offer_id", "publication"), unwind("publication"),
		// A public result uses an initial published decision or a held decision
		// with an approved review that still applies.
		lookup("catalog_reviews", "publication._id", "observation_id", "review"),
		{{Key: "$match", Value: bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: "publication.decision", Value: models.PublicationDecisionPublished}},
			bson.D{
				{Key: "review.status", Value: models.ReviewStatusApproved},
				{Key: "review.publication_effect", Value: bson.D{{Key: "$in", Value: bson.A{
					models.PublicationEffectCurrent, models.PublicationEffectHistoryOnly,
				}}}},
			},
		}}}}},
		lookup("price_observations", "publication._id", "_id", "observation"), unwind("observation"),
		{{Key: "$match", Value: bson.D{{Key: "$expr", Value: bson.D{{Key: "$eq", Value: bson.A{"$observation.offer_id", "$offer._id"}}}}}}},
	}
}

type pageCursor struct {
	Route   string    `json:"r"`
	Product string    `json:"p,omitempty"`
	Title   string    `json:"t,omitempty"`
	ID      string    `json:"i"`
	Time    time.Time `json:"d"`
}

var observationID = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func encodeCursor(cursor pageCursor) *string {
	data, _ := json.Marshal(cursor)
	encoded := base64.RawURLEncoding.EncodeToString(data)
	return &encoded
}

func decodeCursor(value, route, product string) (pageCursor, error) {
	var cursor pageCursor
	data, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil || json.Unmarshal(data, &cursor) != nil || cursor.Route != route || cursor.Product != product || cursor.ID == "" {
		return pageCursor{}, ErrInvalidInput
	}
	if route == "products" || route == "operator_products" {
		if _, err := bson.ObjectIDFromHex(cursor.ID); err != nil || cursor.Title == "" {
			return pageCursor{}, ErrInvalidInput
		}
	} else if route == "operator_offers" {
		if _, err := bson.ObjectIDFromHex(cursor.ID); err != nil {
			return pageCursor{}, ErrInvalidInput
		}
	} else if route == "operator_sources" {
		if strings.TrimSpace(cursor.ID) == "" {
			return pageCursor{}, ErrInvalidInput
		}
	} else if cursor.Time.IsZero() || !observationID.MatchString(cursor.ID) {
		return pageCursor{}, ErrInvalidInput
	}
	return cursor, nil
}

func (s *PublicStore) ListProducts(ctx context.Context, cursor string, limit int) (ProductPage, error) {
	page := ProductPage{Items: []Product{}}
	if limit < 1 || limit > 100 {
		return page, ErrInvalidInput
	}
	match := bson.D{}
	if cursor != "" {
		last, err := decodeCursor(cursor, "products", "")
		if err != nil {
			return page, err
		}
		id, _ := bson.ObjectIDFromHex(last.ID)
		match = bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: "title_normalized", Value: bson.D{{Key: "$gt", Value: last.Title}}}},
			bson.D{{Key: "title_normalized", Value: last.Title}, {Key: "_id", Value: bson.D{{Key: "$gt", Value: id}}}},
		}}}
	}
	pipeline := publishedPipeline(match)
	pipeline = append(pipeline,
		// Prefer a published offer that carries an image when several link to the
		// same product.
		bson.D{{Key: "$set", Value: bson.D{{Key: "_has_image", Value: bson.D{{Key: "$cond", Value: bson.A{
			bson.D{{Key: "$ne", Value: bson.A{"$offer.image", nil}}}, 0, 1}}}}}}},
		bson.D{{Key: "$sort", Value: bson.D{{Key: "_id", Value: 1}, {Key: "_has_image", Value: 1}}}},
		bson.D{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$_id"}, {Key: "product", Value: bson.D{{Key: "$first", Value: "$$ROOT"}}}}}},
		bson.D{{Key: "$replaceRoot", Value: bson.D{{Key: "newRoot", Value: "$product"}}}},
		bson.D{{Key: "$sort", Value: bson.D{{Key: "title_normalized", Value: 1}, {Key: "_id", Value: 1}}}},
		bson.D{{Key: "$limit", Value: int64(limit + 1)}},
		bson.D{{Key: "$project", Value: bson.D{{Key: "title_normalized", Value: 1}, {Key: "brand", Value: 1}, {Key: "model", Value: 1}, {Key: "variant", Value: 1}, {Key: "packaging", Value: 1}, {Key: "offer.image", Value: 1}}}},
	)
	rows, err := s.products.Aggregate(ctx, pipeline)
	if err != nil {
		return page, err
	}
	defer func() { _ = rows.Close(ctx) }()
	var docs []productListRow
	if err := rows.All(ctx, &docs); err != nil {
		return page, err
	}
	if len(docs) > limit {
		docs = docs[:limit]
		last := docs[len(docs)-1]
		page.NextCursor = encodeCursor(pageCursor{Route: "products", Title: last.Title, ID: last.ID.Hex()})
	}
	for _, doc := range docs {
		page.Items = append(page.Items, publicProduct(doc.ProductRecord, doc.Offer.Image))
	}
	return page, nil
}

func (s *PublicStore) readRows(ctx context.Context, pipeline mongo.Pipeline) ([]publishedRow, error) {
	pipeline = append(pipeline, bson.D{{Key: "$project", Value: bson.D{
		{Key: "title_normalized", Value: 1},
		{Key: "brand", Value: 1},
		{Key: "model", Value: 1},
		{Key: "variant", Value: 1},
		{Key: "packaging", Value: 1},
		{Key: "offer._id", Value: 1},
		{Key: "offer.normalized_url", Value: 1},
		{Key: "offer.image", Value: 1},
		{Key: "source.store_name", Value: 1},
		{Key: "observation._id", Value: 1},
		{Key: "observation.collected_at", Value: 1},
		{Key: "observation.availability", Value: 1},
		{Key: "observation.price_cents", Value: 1},
		{Key: "observation.payment_condition", Value: 1},
	}}})
	rows, err := s.products.Aggregate(ctx, pipeline)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close(ctx) }()
	var result []publishedRow
	if err := rows.All(ctx, &result); err != nil {
		return nil, err
	}
	return result, nil
}

func (s *PublicStore) History(ctx context.Context, product, cursor string, limit int) (HistoryPage, error) {
	page := HistoryPage{Items: []HistoryEntry{}}
	id, err := bson.ObjectIDFromHex(product)
	if err != nil || limit < 1 || limit > 100 {
		return page, ErrInvalidInput
	}
	product = id.Hex()
	pipeline := publishedPipeline(bson.D{{Key: "_id", Value: id}})
	if cursor != "" {
		last, err := decodeCursor(cursor, "history", product)
		if err != nil {
			return page, err
		}
		pipeline = append(pipeline, bson.D{{Key: "$match", Value: bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: "observation.collected_at", Value: bson.D{{Key: "$lt", Value: last.Time}}}},
			bson.D{{Key: "observation.collected_at", Value: last.Time}, {Key: "observation._id", Value: bson.D{{Key: "$lt", Value: last.ID}}}},
		}}}}})
	}
	pipeline = append(pipeline, bson.D{{Key: "$sort", Value: bson.D{{Key: "observation.collected_at", Value: -1}, {Key: "observation._id", Value: -1}}}}, bson.D{{Key: "$limit", Value: int64(limit + 1)}})
	rows, err := s.readRows(ctx, pipeline)
	if err != nil {
		return page, err
	}
	if len(rows) == 0 {
		if cursor == "" {
			return page, ErrNotFound
		}
		exists := append(publishedPipeline(bson.D{{Key: "_id", Value: id}}), bson.D{{Key: "$limit", Value: 1}})
		found, err := s.readRows(ctx, exists)
		if err != nil {
			return page, err
		}
		if len(found) == 0 {
			return page, ErrNotFound
		}
	}
	if len(rows) > limit {
		rows = rows[:limit]
		last := rows[len(rows)-1]
		page.NextCursor = encodeCursor(pageCursor{Route: "history", Product: product, Time: last.Observation.CollectedAt.UTC(), ID: last.Observation.ID})
	}
	for _, row := range rows {
		page.Items = append(page.Items, HistoryEntry{ObservationID: row.Observation.ID, OfferID: row.Offer.ID.Hex(), Store: row.Source.Name, CollectedAt: row.Observation.CollectedAt.UTC(), Availability: row.Observation.Availability, Price: row.price()})
	}
	return page, nil
}

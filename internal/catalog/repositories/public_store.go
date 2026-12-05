package repositories

import (
	"context"
	"math"
	"sync"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/assemblers"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/requests"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// noPriceSortValue places a product without an eligible price after every
// product that has one in best-price order. Every real price is below it.
const noPriceSortValue = int64(math.MaxInt64)

type PublicStore struct {
	products *mongo.Collection
	offerMu  sync.Mutex
}

func NewPublicStore(db *mongo.Database) *PublicStore {
	return &PublicStore{products: db.Collection("product_identities")}
}

func publicProduct(p productDocument, image *models.OfferImage) Product {
	return assemblers.DisplayProductRecord(p, assemblers.ProductImage(image))
}

// catalogProductRow is one summarized catalog list item. The offer fields carry
// the summary that the comparison rules produce.
type catalogProductRow struct {
	models.ProductRecord `bson:",inline"`
	Offer                struct {
		Image *models.OfferImage `bson:"image"`
	} `bson:"offer"`
	OfferCount         int    `bson:"offer_count"`
	EligibleOfferCount int    `bson:"eligible_count"`
	BestPriceCents     *int64 `bson:"best_price_cents"`
	BestPayment        string `bson:"best_payment_condition"`
	SortPrice          int64  `bson:"sort_price"`
}

type publishedRow struct {
	Product productDocument `bson:",inline"`
	Offer   struct {
		ID       bson.ObjectID      `bson:"_id"`
		SourceID string             `bson:"source_id"`
		URL      string             `bson:"normalized_url"`
		Image    *models.OfferImage `bson:"image"`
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
	Publication struct {
		Decision string `bson:"decision"`
	} `bson:"publication"`
	CurrentApproved     bool `bson:"current_approved"`
	HistoryOnlyApproved bool `bson:"history_only_approved"`
}

func (r publishedRow) price() *Price {
	if r.Observation.PriceCents == nil {
		return nil
	}
	return &Price{AmountCents: *r.Observation.PriceCents, Currency: "BRL", PaymentCondition: r.Observation.PaymentCondition}
}

func lookupStage(from, local, foreign, as string) bson.D {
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

func unwindStage(path string) bson.D { return bson.D{{Key: "$unwind", Value: "$" + path}} }

// anyApproval reports whether an observation has an approved review with the
// given publication effect.
func anyApproval(effect string) bson.D {
	return bson.D{{Key: "$anyElementTrue", Value: bson.D{{Key: "$map", Value: bson.D{
		{Key: "input", Value: "$review"},
		{Key: "as", Value: "r"},
		{Key: "in", Value: bson.D{{Key: "$and", Value: bson.A{
			bson.D{{Key: "$eq", Value: bson.A{"$$r.status", models.ReviewStatusApproved}}},
			bson.D{{Key: "$eq", Value: bson.A{"$$r.publication_effect", effect}}},
		}}}},
	}}}}}
}

// Note: These joins read publication history on each request.
// A future worker will rebuild one product read model after each observation and publication.
// See specs/003-catalog-comparison/research.md for the query analysis.
// publishedPipeline keeps only records with an approved link and saved decision.
func publishedPipeline(match bson.D) mongo.Pipeline {
	return mongo.Pipeline{
		{{Key: "$match", Value: match}},
		lookupStage("catalog_offers", "_id", "link.product_id", "offer"), unwindStage("offer"),
		lookupStage("catalog_sources", "offer.source_id", "_id", "source"), unwindStage("source"),
		lookupStage("offer_publications", "offer._id", "offer_id", "publication"), unwindStage("publication"),
		// A public result uses an initial published decision or a held decision
		// with an approved review that still applies.
		lookupStage("catalog_reviews", "publication._id", "observation_id", "review"),
		{{Key: "$match", Value: bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: "publication.decision", Value: models.PublicationDecisionPublished}},
			bson.D{
				{Key: "review.status", Value: models.ReviewStatusApproved},
				{Key: "review.publication_effect", Value: bson.D{{Key: "$in", Value: bson.A{
					models.PublicationEffectCurrent, models.PublicationEffectHistoryOnly,
				}}}},
			},
		}}}}},
		// Keep the approval effects so the current-price rule can prefer a
		// current approval and drop a history-only observation.
		{{Key: "$addFields", Value: bson.D{
			{Key: "current_approved", Value: anyApproval(models.PublicationEffectCurrent)},
			{Key: "history_only_approved", Value: anyApproval(models.PublicationEffectHistoryOnly)},
		}}},
		lookupStage("price_observations", "publication._id", "_id", "observation"), unwindStage("observation"),
		{{Key: "$match", Value: bson.D{{Key: "$expr", Value: bson.D{{Key: "$eq", Value: bson.A{"$observation.offer_id", "$offer._id"}}}}}}},
	}
}

// currentSourceExpression is the aggregation form of CurrentSource. It is true
// when the observation can supply a current price.
func currentSourceExpression() bson.D {
	return bson.D{{Key: "$or", Value: bson.A{
		"$current_approved",
		bson.D{{Key: "$and", Value: bson.A{
			bson.D{{Key: "$eq", Value: bson.A{"$publication.decision", models.PublicationDecisionPublished}}},
			bson.D{{Key: "$not", Value: bson.A{"$history_only_approved"}}},
		}}},
	}}}
}

// eligibleExpression is the aggregation form of CurrentPriceEvaluation.Eligible.
func eligibleExpression(asOf time.Time) bson.D {
	window := int64(CurrentPriceWindow / time.Millisecond)
	pricePresent := bson.D{{Key: "$gte", Value: bson.A{
		bson.D{{Key: "$ifNull", Value: bson.A{"$observation.price_cents", int64(-1)}}},
		int64(1),
	}}}
	freshWindow := bson.D{{Key: "$lt", Value: bson.A{
		asOf,
		bson.D{{Key: "$add", Value: bson.A{"$observation.collected_at", window}}},
	}}}
	return bson.D{{Key: "$and", Value: bson.A{
		currentSourceExpression(),
		bson.D{{Key: "$eq", Value: bson.A{"$observation.availability", availabilityAvailable}}},
		pricePresent,
		bson.D{{Key: "$lte", Value: bson.A{"$observation.collected_at", asOf}}},
		freshWindow,
	}}}
}

// matchedExpression reports whether the public offer satisfies the store and
// availability filters on the same offer.
func matchedExpression(store, availability string) bson.D {
	conditions := bson.A{}
	if store != "" {
		conditions = append(conditions, bson.D{{Key: "$eq", Value: bson.A{"$offer.source_id", store}}})
	}
	if availability != "" {
		conditions = append(conditions, bson.D{{Key: "$eq", Value: bson.A{"$observation.availability", availability}}})
	}
	if len(conditions) == 0 {
		return bson.D{{Key: "$literal", Value: true}}
	}
	return bson.D{{Key: "$and", Value: conditions}}
}

// catalogFilters returns the canonical filter identity for a catalog cursor.
func catalogFilters(query catalog.CatalogQuery) string {
	return requests.CanonicalFilters(map[string]string{
		"q":            catalog.FoldText(query.Q),
		"brand":        catalog.FoldText(query.Brand),
		"store":        query.Store,
		"availability": query.Availability,
	})
}

// productMatch builds the product-level predicate for a catalog query.
func productMatch(query catalog.CatalogQuery) bson.D {
	foldedQ := catalog.FoldText(query.Q)
	foldedBrand := catalog.FoldText(query.Brand)
	if foldedQ == "" && foldedBrand == "" {
		return bson.D{}
	}
	conditions := bson.A{}
	if foldedQ != "" {
		pattern := catalog.LiteralPattern(foldedQ)
		conditions = append(conditions, bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: "search.title", Value: bson.D{{Key: "$regex", Value: pattern}}}},
			bson.D{{Key: "search.brand", Value: bson.D{{Key: "$regex", Value: pattern}}}},
			bson.D{{Key: "search.model", Value: bson.D{{Key: "$regex", Value: pattern}}}},
			bson.D{{Key: "gtin", Value: query.Q}},
		}}})
	}
	if foldedBrand != "" {
		conditions = append(conditions, bson.D{{Key: "search.brand", Value: bson.D{{Key: "$regex", Value: catalog.LiteralPattern(foldedBrand)}}}})
	}
	return bson.D{{Key: "$and", Value: conditions}}
}

// productContinuation returns the page predicate after a catalog cursor.
func productContinuation(sort string, last requests.CursorPosition) bson.D {
	id, _ := bson.ObjectIDFromHex(last.ID)
	if sort == "best_price" {
		price := int64(0)
		if last.Price != nil {
			price = *last.Price
		}
		return bson.D{{Key: "$match", Value: bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: "sort_price", Value: bson.D{{Key: "$gt", Value: price}}}},
			bson.D{{Key: "sort_price", Value: price}, {Key: "title_normalized", Value: bson.D{{Key: "$gt", Value: last.Title}}}},
			bson.D{{Key: "sort_price", Value: price}, {Key: "title_normalized", Value: last.Title}, {Key: "_id", Value: bson.D{{Key: "$gt", Value: id}}}},
		}}}}}
	}
	return bson.D{{Key: "$match", Value: bson.D{{Key: "$or", Value: bson.A{
		bson.D{{Key: "title_normalized", Value: bson.D{{Key: "$gt", Value: last.Title}}}},
		bson.D{{Key: "title_normalized", Value: last.Title}, {Key: "_id", Value: bson.D{{Key: "$gt", Value: id}}}},
	}}}}}
}

func (s *PublicStore) ListProducts(ctx context.Context, query catalog.CatalogQuery) (ProductPage, error) {
	page := ProductPage{Items: []CatalogProduct{}}
	if query.Limit < 1 || query.Limit > 100 {
		return page, ErrInvalidInput
	}
	filters := catalogFilters(query)
	route := "products"
	if filters != "" || query.Sort != "" {
		route = "catalog_products"
	}
	asOf := time.Now().UTC()
	var last requests.CursorPosition
	if query.Cursor != "" {
		position, err := requests.DecodeCursor(query.Cursor, requests.CursorScope{Route: route, Filters: filters, Sort: query.Sort})
		if err != nil {
			return page, err
		}
		last = position
		if !position.AsOf.IsZero() {
			asOf = position.AsOf
		}
	}

	pipeline := publishedPipeline(productMatch(query))
	pipeline = append(pipeline,
		// One row per offer: its latest visible observation.
		bson.D{{Key: "$sort", Value: bson.D{
			{Key: "_id", Value: 1}, {Key: "offer._id", Value: 1},
			{Key: "observation.collected_at", Value: -1}, {Key: "observation._id", Value: -1},
		}}},
		bson.D{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: bson.D{{Key: "product", Value: "$_id"}, {Key: "offer", Value: "$offer._id"}}},
			{Key: "latest", Value: bson.D{{Key: "$first", Value: "$$ROOT"}}},
		}}},
		bson.D{{Key: "$replaceRoot", Value: bson.D{{Key: "newRoot", Value: "$latest"}}}},
		bson.D{{Key: "$addFields", Value: bson.D{
			{Key: "eligible", Value: eligibleExpression(asOf)},
			{Key: "matched", Value: matchedExpression(query.Store, query.Availability)},
			{Key: "has_image", Value: bson.D{{Key: "$cond", Value: bson.A{
				bson.D{{Key: "$ne", Value: bson.A{"$offer.image", nil}}}, 0, 1,
			}}}},
		}}},
		// Prefer an offer that carries an image, then the lowest offer ID.
		bson.D{{Key: "$sort", Value: bson.D{{Key: "_id", Value: 1}, {Key: "has_image", Value: 1}, {Key: "offer._id", Value: 1}}}},
		bson.D{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: "$_id"},
			{Key: "row", Value: bson.D{{Key: "$first", Value: "$$ROOT"}}},
			{Key: "offer_count", Value: bson.D{{Key: "$sum", Value: 1}}},
			{Key: "eligible_count", Value: bson.D{{Key: "$sum", Value: bson.D{{Key: "$cond", Value: bson.A{"$eligible", 1, 0}}}}}},
			{Key: "matched", Value: bson.D{{Key: "$max", Value: bson.D{{Key: "$cond", Value: bson.A{"$matched", 1, 0}}}}}},
			{Key: "offers", Value: bson.D{{Key: "$push", Value: bson.D{
				{Key: "price", Value: "$observation.price_cents"},
				{Key: "payment", Value: "$observation.payment_condition"},
				{Key: "offer_id", Value: "$offer._id"},
				{Key: "eligible", Value: "$eligible"},
			}}}},
		}}},
		// The best price is the lowest eligible price; a tie uses the lowest offer ID.
		bson.D{{Key: "$addFields", Value: bson.D{
			{Key: "best", Value: bson.D{{Key: "$first", Value: bson.D{{Key: "$sortArray", Value: bson.D{
				{Key: "input", Value: bson.D{{Key: "$filter", Value: bson.D{{Key: "input", Value: "$offers"}, {Key: "as", Value: "o"}, {Key: "cond", Value: "$$o.eligible"}}}}},
				{Key: "sortBy", Value: bson.D{{Key: "price", Value: 1}, {Key: "offer_id", Value: 1}}},
			}}}}}},
		}}},
		bson.D{{Key: "$replaceRoot", Value: bson.D{{Key: "newRoot", Value: bson.D{{Key: "$mergeObjects", Value: bson.A{"$row", bson.D{
			{Key: "offer_count", Value: "$offer_count"},
			{Key: "eligible_count", Value: "$eligible_count"},
			{Key: "matched", Value: "$matched"},
			{Key: "best_price_cents", Value: "$best.price"},
			{Key: "best_payment_condition", Value: "$best.payment"},
			{Key: "sort_price", Value: bson.D{{Key: "$ifNull", Value: bson.A{"$best.price", noPriceSortValue}}}},
		}}}}}}}},
	)
	if query.Store != "" || query.Availability != "" {
		pipeline = append(pipeline, bson.D{{Key: "$match", Value: bson.D{{Key: "matched", Value: 1}}}})
	}
	if query.Cursor != "" {
		pipeline = append(pipeline, productContinuation(query.Sort, last))
	}
	if query.Sort == "best_price" {
		pipeline = append(pipeline, bson.D{{Key: "$sort", Value: bson.D{{Key: "sort_price", Value: 1}, {Key: "title_normalized", Value: 1}, {Key: "_id", Value: 1}}}})
	} else {
		pipeline = append(pipeline, bson.D{{Key: "$sort", Value: bson.D{{Key: "title_normalized", Value: 1}, {Key: "_id", Value: 1}}}})
	}
	pipeline = append(pipeline,
		bson.D{{Key: "$limit", Value: int64(query.Limit + 1)}},
		bson.D{{Key: "$project", Value: bson.D{
			{Key: "title_normalized", Value: 1}, {Key: "brand", Value: 1}, {Key: "model", Value: 1},
			{Key: "variant", Value: 1}, {Key: "packaging", Value: 1},
			{Key: "display_title", Value: 1}, {Key: "display_variant", Value: 1}, {Key: "display_packaging", Value: 1},
			{Key: "offer.image", Value: 1},
			{Key: "offer_count", Value: 1}, {Key: "eligible_count", Value: 1},
			{Key: "best_price_cents", Value: 1}, {Key: "best_payment_condition", Value: 1},
			{Key: "sort_price", Value: 1},
		}}},
	)
	rows, err := s.products.Aggregate(ctx, pipeline)
	if err != nil {
		return page, err
	}
	defer func() { _ = rows.Close(ctx) }()
	var docs []catalogProductRow
	if err := rows.All(ctx, &docs); err != nil {
		return page, err
	}
	if len(docs) > query.Limit {
		docs = docs[:query.Limit]
		cursor := requests.CursorPosition{Title: docs[len(docs)-1].Title, ID: docs[len(docs)-1].ID.Hex(), AsOf: asOf}
		if query.Sort == "best_price" {
			price := docs[len(docs)-1].SortPrice
			cursor.Price = &price
		}
		page.NextCursor = requests.EncodeCursor(requests.CursorScope{Route: route, Filters: filters, Sort: query.Sort, AsOf: asOf}, cursor)
	}
	for _, doc := range docs {
		var best *Price
		if doc.BestPriceCents != nil {
			best = &Price{AmountCents: *doc.BestPriceCents, Currency: "BRL", PaymentCondition: doc.BestPayment}
		}
		page.Items = append(page.Items, CatalogProduct{
			Product:            publicProduct(doc.ProductRecord, doc.Offer.Image),
			BestPrice:          best,
			EligibleOfferCount: doc.EligibleOfferCount,
			OfferCount:         doc.OfferCount,
		})
	}
	return page, nil
}

// ListStores returns the stores that have public offer history.
func (s *PublicStore) ListStores(ctx context.Context, query catalog.StoreQuery) (StorePage, error) {
	page := StorePage{Items: []StoreSummary{}}
	if query.Limit < 1 || query.Limit > 100 {
		return page, ErrInvalidInput
	}
	var last requests.CursorPosition
	if query.Cursor != "" {
		position, err := requests.DecodeCursor(query.Cursor, requests.CursorScope{Route: "catalog_stores"})
		if err != nil {
			return page, err
		}
		last = position
	}
	pipeline := mongo.Pipeline{
		{{Key: "$match", Value: bson.D{{Key: "link.product_id", Value: bson.D{{Key: "$exists", Value: true}}}}}},
		lookupStage("offer_publications", "_id", "offer_id", "publication"), unwindStage("publication"),
		lookupStage("catalog_reviews", "publication._id", "observation_id", "review"),
		{{Key: "$match", Value: bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: "publication.decision", Value: models.PublicationDecisionPublished}},
			bson.D{
				{Key: "review.status", Value: models.ReviewStatusApproved},
				{Key: "review.publication_effect", Value: bson.D{{Key: "$in", Value: bson.A{
					models.PublicationEffectCurrent, models.PublicationEffectHistoryOnly,
				}}}},
			},
		}}}}},
		bson.D{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$source_id"}}}},
		lookupStage("catalog_sources", "_id", "_id", "source"), unwindStage("source"),
		bson.D{{Key: "$replaceRoot", Value: bson.D{{Key: "newRoot", Value: "$source"}}}},
	}
	if query.Cursor != "" {
		pipeline = append(pipeline, bson.D{{Key: "$match", Value: bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: "store_name", Value: bson.D{{Key: "$gt", Value: last.Title}}}},
			bson.D{{Key: "store_name", Value: last.Title}, {Key: "_id", Value: bson.D{{Key: "$gt", Value: last.ID}}}},
		}}}}})
	}
	pipeline = append(pipeline,
		bson.D{{Key: "$sort", Value: bson.D{{Key: "store_name", Value: 1}, {Key: "_id", Value: 1}}}},
		bson.D{{Key: "$limit", Value: int64(query.Limit + 1)}},
		bson.D{{Key: "$project", Value: bson.D{{Key: "_id", Value: 1}, {Key: "store_name", Value: 1}}}},
	)
	rows, err := s.products.Database().Collection("catalog_offers").Aggregate(ctx, pipeline)
	if err != nil {
		return page, err
	}
	defer func() { _ = rows.Close(ctx) }()
	var docs []struct {
		ID   string `bson:"_id"`
		Name string `bson:"store_name"`
	}
	if err := rows.All(ctx, &docs); err != nil {
		return page, err
	}
	if len(docs) > query.Limit {
		docs = docs[:query.Limit]
		page.NextCursor = requests.EncodeCursor(requests.CursorScope{Route: "catalog_stores"}, requests.CursorPosition{Title: docs[len(docs)-1].Name, ID: docs[len(docs)-1].ID})
	}
	for _, doc := range docs {
		page.Items = append(page.Items, StoreSummary{ID: doc.ID, Name: doc.Name})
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
		{Key: "display_title", Value: 1},
		{Key: "display_variant", Value: 1},
		{Key: "display_packaging", Value: 1},
		{Key: "offer._id", Value: 1},
		{Key: "offer.source_id", Value: 1},
		{Key: "offer.normalized_url", Value: 1},
		{Key: "offer.image", Value: 1},
		{Key: "source.store_name", Value: 1},
		{Key: "observation._id", Value: 1},
		{Key: "observation.collected_at", Value: 1},
		{Key: "observation.availability", Value: 1},
		{Key: "observation.price_cents", Value: 1},
		{Key: "observation.payment_condition", Value: 1},
		{Key: "publication.decision", Value: 1},
		{Key: "current_approved", Value: 1},
		{Key: "history_only_approved", Value: 1},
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

// History returns published history for one product. The filters apply to each
// historical observation. From is inclusive and To is exclusive.
func (s *PublicStore) History(ctx context.Context, product string, query catalog.HistoryQuery) (HistoryPage, error) {
	page := HistoryPage{Items: []HistoryEntry{}}
	id, err := bson.ObjectIDFromHex(product)
	if err != nil || query.Limit < 1 || query.Limit > 100 {
		return page, ErrInvalidInput
	}
	product = id.Hex()
	filters := requests.CanonicalFilters(map[string]string{
		"offerId":      query.OfferID,
		"store":        query.Store,
		"availability": query.Availability,
		"from":         formatQueryTime(query.From),
		"to":           formatQueryTime(query.To),
	})
	pipeline := publishedPipeline(bson.D{{Key: "_id", Value: id}})
	if query.OfferID != "" {
		offer, _ := bson.ObjectIDFromHex(query.OfferID)
		pipeline = append(pipeline, bson.D{{Key: "$match", Value: bson.D{{Key: "offer._id", Value: offer}}}})
	}
	if query.Store != "" {
		pipeline = append(pipeline, bson.D{{Key: "$match", Value: bson.D{{Key: "offer.source_id", Value: query.Store}}}})
	}
	if query.Availability != "" {
		pipeline = append(pipeline, bson.D{{Key: "$match", Value: bson.D{{Key: "observation.availability", Value: query.Availability}}}})
	}
	if query.From != nil {
		pipeline = append(pipeline, bson.D{{Key: "$match", Value: bson.D{{Key: "observation.collected_at", Value: bson.D{{Key: "$gte", Value: *query.From}}}}}})
	}
	if query.To != nil {
		pipeline = append(pipeline, bson.D{{Key: "$match", Value: bson.D{{Key: "observation.collected_at", Value: bson.D{{Key: "$lt", Value: *query.To}}}}}})
	}
	if query.Cursor != "" {
		last, err := requests.DecodeCursor(query.Cursor, requests.CursorScope{Route: "history", Product: product, Filters: filters})
		if err != nil {
			return page, err
		}
		pipeline = append(pipeline, bson.D{{Key: "$match", Value: bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: "observation.collected_at", Value: bson.D{{Key: "$lt", Value: last.Time}}}},
			bson.D{{Key: "observation.collected_at", Value: last.Time}, {Key: "observation._id", Value: bson.D{{Key: "$lt", Value: last.ID}}}},
		}}}}})
	}
	pipeline = append(pipeline, bson.D{{Key: "$sort", Value: bson.D{{Key: "observation.collected_at", Value: -1}, {Key: "observation._id", Value: -1}}}}, bson.D{{Key: "$limit", Value: int64(query.Limit + 1)}})
	rows, err := s.readRows(ctx, pipeline)
	if err != nil {
		return page, err
	}
	if len(rows) == 0 {
		// Distinguish a product without public history from a filtered read
		// that simply has no match.
		exists := append(publishedPipeline(bson.D{{Key: "_id", Value: id}}), bson.D{{Key: "$limit", Value: 1}})
		found, err := s.readRows(ctx, exists)
		if err != nil {
			return page, err
		}
		if len(found) == 0 {
			return page, ErrNotFound
		}
	}
	if len(rows) > query.Limit {
		rows = rows[:query.Limit]
		last := rows[len(rows)-1]
		page.NextCursor = requests.EncodeCursor(requests.CursorScope{Route: "history", Product: product, Filters: filters}, requests.CursorPosition{Time: last.Observation.CollectedAt.UTC(), ID: last.Observation.ID})
	}
	for _, row := range rows {
		page.Items = append(page.Items, HistoryEntry{ObservationID: row.Observation.ID, OfferID: row.Offer.ID.Hex(), StoreID: row.Offer.SourceID, Store: row.Source.Name, CollectedAt: row.Observation.CollectedAt.UTC(), Availability: row.Observation.Availability, Price: row.price()})
	}
	return page, nil
}

func formatQueryTime(value *time.Time) string {
	if value == nil {
		return ""
	}
	return value.UTC().Format(time.RFC3339)
}

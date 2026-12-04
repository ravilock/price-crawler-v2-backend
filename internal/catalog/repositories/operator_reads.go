package repositories

import (
	"context"
	"regexp"
	"strings"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/requests"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// operatorFreshness values. An offer without a visible current observation is
// neither.
const (
	operatorFreshnessCurrent = "current"
	operatorFreshnessExpired = "expired"
	operatorFreshnessNone    = "none"
)

// latestSavedObservationStages attaches the latest saved observation of an
// offer as `latest_saved`, regardless of publication. The operator search uses
// it, so an unpublished record stays searchable.
func latestSavedObservationStages() bson.D {
	return bson.D{{Key: "$lookup", Value: bson.M{
		"from": "price_observations",
		"let":  bson.M{"offer": "$_id"},
		"pipeline": bson.A{
			bson.M{"$match": bson.M{"$expr": bson.M{"$eq": bson.A{"$offer_id", "$$offer"}}}},
			bson.M{"$sort": bson.M{"collected_at": -1, "_id": -1}},
			bson.M{"$limit": 1},
		},
		"as": "latest_saved",
	}}}
}

// latestVisibleObservationStages attaches the latest visible current
// observation of an offer as `latest_public`. It applies the shared
// CurrentSource rule: a completed current approval always qualifies; a saved
// published decision qualifies unless an approved history-only review limits
// the same observation to history.
func latestVisibleObservationStages() bson.D {
	return bson.D{{Key: "$lookup", Value: bson.M{
		"from": "offer_publications",
		"let":  bson.M{"offer": "$_id"},
		"pipeline": bson.A{
			bson.M{"$match": bson.M{"$expr": bson.M{"$eq": bson.A{"$offer_id", "$$offer"}}}},
			bson.M{"$lookup": bson.M{"from": "catalog_reviews", "localField": "_id", "foreignField": "observation_id", "as": "review"}},
			bson.M{"$match": bson.M{"$or": bson.A{
				bson.M{"review": bson.M{"$elemMatch": bson.M{"status": models.ReviewStatusApproved, "publication_effect": models.PublicationEffectCurrent}}},
				bson.M{
					"decision": models.PublicationDecisionPublished,
					"review":   bson.M{"$not": bson.M{"$elemMatch": bson.M{"status": models.ReviewStatusApproved, "publication_effect": models.PublicationEffectHistoryOnly}}},
				},
			}}},
			bson.M{"$sort": bson.M{"collected_at": -1, "_id": -1}},
			bson.M{"$limit": 1},
			bson.M{"$lookup": bson.M{"from": "price_observations", "localField": "_id", "foreignField": "_id", "as": "observation"}},
			bson.M{"$unwind": "$observation"},
			bson.M{"$project": bson.M{"collected_at": "$observation.collected_at"}},
		},
		"as": "latest_public",
	}}}
}

// operatorFreshnessExpression classifies an offer by the collection age of its
// latest visible observation. The dashboard counts and the offer list use the
// same rule, so their results agree.
func operatorFreshnessExpression(asOf time.Time) bson.D {
	window := int64(CurrentPriceWindow / time.Millisecond)
	return bson.D{{Key: "$cond", Value: bson.A{
		bson.D{{Key: "$ne", Value: bson.A{
			bson.D{{Key: "$ifNull", Value: bson.A{"$latest_public_obs", nil}}},
			nil,
		}}},
		bson.D{{Key: "$cond", Value: bson.A{
			bson.D{{Key: "$and", Value: bson.A{
				bson.D{{Key: "$lte", Value: bson.A{"$latest_public_obs.collected_at", asOf}}},
				bson.D{{Key: "$lt", Value: bson.A{asOf, bson.D{{Key: "$add", Value: bson.A{"$latest_public_obs.collected_at", window}}}}}},
			}}},
			operatorFreshnessCurrent,
			operatorFreshnessExpired,
		}}},
		operatorFreshnessNone,
	}}}
}

func operatorOfferFilters(query catalog.OperatorOfferQuery) (bson.M, error) {
	match := bson.M{}
	switch query.Status {
	case "":
	case "paused":
		match["paused"] = true
	case "active":
		match["active"] = true
		match["paused"] = bson.M{"$ne": true}
	case "inactive":
		match["active"] = false
		match["paused"] = bson.M{"$ne": true}
	default:
		return nil, catalog.ErrInvalidInput
	}
	if query.Freshness != "" && query.Freshness != operatorFreshnessCurrent && query.Freshness != operatorFreshnessExpired {
		return nil, catalog.ErrInvalidInput
	}
	return match, nil
}

// ListOffers returns one page of offers with the operator filters.
func (s *PublicStore) ListOffers(ctx context.Context, query catalog.OperatorOfferQuery) (OfferPage, error) {
	page := OfferPage{Items: []OperatorOffer{}}
	if query.Limit < 1 || query.Limit > 100 {
		return page, ErrInvalidInput
	}
	match, err := operatorOfferFilters(query)
	if err != nil {
		return page, err
	}
	filters := requests.CanonicalFilters(map[string]string{
		"q": catalog.FoldText(query.Q), "domain": query.Domain, "status": query.Status, "freshness": query.Freshness,
	})
	route := "operator_offers"
	asOf := time.Now().UTC()
	var last requests.CursorPosition
	if query.Cursor != "" {
		position, err := requests.DecodeCursor(query.Cursor, requests.CursorScope{Route: route, Filters: filters})
		if err != nil {
			return page, err
		}
		last = position
		if !position.AsOf.IsZero() {
			asOf = position.AsOf
		}
	}
	var lastID bson.ObjectID
	if last.ID != "" {
		lastID, _ = bson.ObjectIDFromHex(last.ID)
	}
	pipeline := mongo.Pipeline{
		{{Key: "$match", Value: match}},
		latestSavedObservationStages(),
		{{Key: "$addFields", Value: bson.M{"latest_obs": bson.M{"$first": "$latest_saved"}}}},
	}
	if query.Freshness != "" {
		pipeline = append(pipeline,
			latestVisibleObservationStages(),
			bson.D{{Key: "$addFields", Value: bson.M{"latest_public_obs": bson.M{"$first": "$latest_public"}}}},
			bson.D{{Key: "$addFields", Value: bson.M{"offer_freshness": operatorFreshnessExpression(asOf)}}},
			bson.D{{Key: "$match", Value: bson.M{"offer_freshness": query.Freshness}}},
		)
	}
	if query.Domain != "" {
		pipeline = append(pipeline,
			bson.D{{Key: "$lookup", Value: bson.M{"from": "catalog_sources", "localField": "source_id", "foreignField": "_id", "as": "offer_source"}}},
			bson.D{{Key: "$match", Value: bson.M{"offer_source.host": strings.ToLower(strings.TrimSpace(query.Domain))}}},
		)
	}
	if strings.TrimSpace(query.Q) != "" {
		pattern := catalog.LiteralPattern(catalog.FoldText(query.Q))
		urlPattern := regexp.QuoteMeta(strings.TrimSpace(query.Q))
		pipeline = append(pipeline,
			bson.D{{Key: "$lookup", Value: bson.M{"from": "product_identities", "localField": "link.product_id", "foreignField": "_id", "as": "offer_product"}}},
			bson.D{{Key: "$match", Value: bson.D{{Key: "$or", Value: bson.A{
				bson.D{{Key: "latest_obs.identity_evidence.title_search", Value: bson.M{"$regex": pattern}}},
				bson.D{{Key: "offer_product.search.title", Value: bson.M{"$regex": pattern}}},
				bson.D{{Key: "normalized_url", Value: bson.M{"$regex": urlPattern, "$options": "i"}}},
			}}}}},
		)
	}
	if query.Cursor != "" {
		pipeline = append(pipeline, bson.D{{Key: "$match", Value: bson.M{"_id": bson.M{"$gt": lastID}}}})
	}
	pipeline = append(pipeline,
		bson.D{{Key: "$sort", Value: bson.D{{Key: "_id", Value: 1}}}},
		bson.D{{Key: "$limit", Value: int64(query.Limit + 1)}},
		bson.D{{Key: "$unset", Value: bson.A{"latest_saved", "latest_obs", "latest_public", "latest_public_obs", "offer_freshness", "offer_source", "offer_product"}}},
	)
	rows, err := s.products.Database().Collection("catalog_offers").Aggregate(ctx, pipeline)
	if err != nil {
		return page, err
	}
	defer func() { _ = rows.Close(ctx) }()
	var docs []offerDocument
	if err := rows.All(ctx, &docs); err != nil {
		return page, err
	}
	if len(docs) > query.Limit {
		docs = docs[:query.Limit]
		page.NextCursor = requests.EncodeCursor(requests.CursorScope{Route: route, Filters: filters, AsOf: asOf},
			requests.CursorPosition{ID: docs[len(docs)-1].ID.Hex()})
	}
	for _, doc := range docs {
		page.Items = append(page.Items, OperatorOfferFromRecord(doc))
	}
	return page, nil
}

// DashboardCounts returns the four operations counts at asOf. Domain filters
// offers, failed collections, and pending reviews by source host.
func (s *PublicStore) DashboardCounts(ctx context.Context, domain string, asOf time.Time) (catalog.DashboardCounts, error) {
	counts := catalog.DashboardCounts{}
	domain = strings.ToLower(strings.TrimSpace(domain))
	fresh, expired, err := s.offerFreshnessCounts(ctx, domain, asOf)
	if err != nil {
		return counts, err
	}
	counts.FreshOffers, counts.ExpiredOffers = fresh, expired
	failed, err := s.failedCollectionCount(ctx, domain)
	if err != nil {
		return counts, err
	}
	counts.FailedCollections = failed
	pending, err := s.pendingReviewCount(ctx, domain)
	if err != nil {
		return counts, err
	}
	counts.PendingReviews = pending
	return counts, nil
}

func (s *PublicStore) offerFreshnessCounts(ctx context.Context, domain string, asOf time.Time) (int64, int64, error) {
	pipeline := mongo.Pipeline{
		latestVisibleObservationStages(),
		{{Key: "$addFields", Value: bson.M{"latest_public_obs": bson.M{"$first": "$latest_public"}}}},
		{{Key: "$addFields", Value: bson.M{"offer_freshness": operatorFreshnessExpression(asOf)}}},
	}
	if domain != "" {
		pipeline = append(pipeline,
			bson.D{{Key: "$lookup", Value: bson.M{"from": "catalog_sources", "localField": "source_id", "foreignField": "_id", "as": "offer_source"}}},
			bson.D{{Key: "$match", Value: bson.M{"offer_source.host": domain}}},
		)
	}
	pipeline = append(pipeline,
		bson.D{{Key: "$match", Value: bson.M{"offer_freshness": bson.M{"$ne": operatorFreshnessNone}}}},
		bson.D{{Key: "$group", Value: bson.M{"_id": "$offer_freshness", "count": bson.M{"$sum": int64(1)}}}},
	)
	rows, err := s.products.Database().Collection("catalog_offers").Aggregate(ctx, pipeline)
	if err != nil {
		return 0, 0, err
	}
	defer func() { _ = rows.Close(ctx) }()
	var grouped []struct {
		ID    string `bson:"_id"`
		Count int64  `bson:"count"`
	}
	if err := rows.All(ctx, &grouped); err != nil {
		return 0, 0, err
	}
	var fresh, expired int64
	for _, entry := range grouped {
		switch entry.ID {
		case operatorFreshnessCurrent:
			fresh = entry.Count
		case operatorFreshnessExpired:
			expired = entry.Count
		}
	}
	return fresh, expired, nil
}

func (s *PublicStore) failedCollectionCount(ctx context.Context, domain string) (int64, error) {
	terminal := bson.A{models.JobOutcomePublished, models.JobOutcomeHeld, models.JobOutcomeIdentityReview, models.JobOutcomeCompleted}
	pipeline := mongo.Pipeline{
		{{Key: "$match", Value: bson.M{
			"operation": models.JobOperationOfferCollection,
			"open":      false,
			"outcome":   bson.M{"$nin": terminal},
		}}},
	}
	if domain != "" {
		pipeline = append(pipeline,
			bson.D{{Key: "$lookup", Value: bson.M{"from": "catalog_offers", "let": bson.M{"target": "$target"},
				"pipeline": bson.A{
					bson.M{"$match": bson.M{"$expr": bson.M{"$eq": bson.A{bson.M{"$toString": "$_id"}, "$$target"}}}},
					bson.M{"$project": bson.M{"source_id": 1}},
				}, "as": "job_offer"}}},
			bson.D{{Key: "$addFields", Value: bson.M{"job_source": bson.M{"$first": "$job_offer.source_id"}}}},
			bson.D{{Key: "$lookup", Value: bson.M{"from": "catalog_sources", "localField": "job_source", "foreignField": "_id", "as": "job_source_doc"}}},
			bson.D{{Key: "$match", Value: bson.M{"job_source_doc.host": domain}}},
		)
	}
	pipeline = append(pipeline, bson.D{{Key: "$count", Value: "count"}})
	return s.countPipeline(ctx, "catalog_jobs", pipeline)
}

func (s *PublicStore) pendingReviewCount(ctx context.Context, domain string) (int64, error) {
	pipeline := mongo.Pipeline{
		{{Key: "$match", Value: bson.M{"status": models.ReviewStatusPending}}},
	}
	if domain != "" {
		pipeline = append(pipeline,
			bson.D{{Key: "$lookup", Value: bson.M{"from": "catalog_offers", "localField": "offer_id", "foreignField": "_id", "as": "review_offer"}}},
			bson.D{{Key: "$addFields", Value: bson.M{"review_source": bson.M{"$first": "$review_offer.source_id"}}}},
			bson.D{{Key: "$lookup", Value: bson.M{"from": "catalog_sources", "localField": "review_source", "foreignField": "_id", "as": "review_source_doc"}}},
			bson.D{{Key: "$match", Value: bson.M{"review_source_doc.host": domain}}},
		)
	}
	pipeline = append(pipeline, bson.D{{Key: "$count", Value: "count"}})
	return s.countPipeline(ctx, "catalog_reviews", pipeline)
}

func (s *PublicStore) countPipeline(ctx context.Context, collection string, pipeline mongo.Pipeline) (int64, error) {
	rows, err := s.products.Database().Collection(collection).Aggregate(ctx, pipeline)
	if err != nil {
		return 0, err
	}
	defer func() { _ = rows.Close(ctx) }()
	var counted []struct {
		Count int64 `bson:"count"`
	}
	if err := rows.All(ctx, &counted); err != nil {
		return 0, err
	}
	if len(counted) == 0 {
		return 0, nil
	}
	return counted[0].Count, nil
}

//go:build integration

package integration

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	catalogrepositories "github.com/ravilock/price-crawler-v2-backend/internal/catalog/repositories"
	catalogservices "github.com/ravilock/price-crawler-v2-backend/internal/catalog/services"
	"github.com/ravilock/price-crawler-v2-backend/internal/httpapi"
	"github.com/ravilock/price-crawler-v2-backend/internal/identity"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// reviewStack seeds one source with products and offers for the review tests.
type reviewStack struct {
	db        *mongo.Database
	service   *catalogservices.ReviewService
	store     *catalogrepositories.PublicStore
	reviews   *catalogrepositories.Reviews
	sourceID  string
	actor     bson.ObjectID
	products  []bson.ObjectID
	offers    []bson.ObjectID
	reviewIDs []string
}

func newReviewStack(t *testing.T, sourceID string) *reviewStack {
	t.Helper()
	db := catalogAdmin(t)
	stack := &reviewStack{db: db, sourceID: sourceID, actor: bson.NewObjectID()}
	t.Cleanup(func() { stack.cleanup() })
	stack.cleanup()
	_, err := db.Collection("catalog_sources").InsertOne(t.Context(), bson.M{
		"_id": sourceID, "scope": "test", "host": sourceID + ".test", "store_name": "Review",
		"category": "test", "allowed_paths": bson.A{"/"}, "allowed_query_parameters": bson.A{},
		"sample_urls": bson.A{"https://review.test/1"}, "data_use": "test", "retention_days": int32(30),
		"block_policy": "stop", "active": true, "minimum_interval_seconds": int32(10),
		"active_offer_limit": int32(100), "redirect_hosts": bson.A{}, "adapter_version": "test",
		"approval_id": "review-approval",
	})
	require.NoError(t, err)
	stack.store = catalogrepositories.NewPublicStore(db)
	stack.reviews = catalogrepositories.NewReviews(db)
	stack.service = catalogservices.NewReviewService(stack.reviews, stack.store)
	return stack
}

func (s *reviewStack) now() time.Time { return time.Now().UTC().Truncate(time.Millisecond) }

func (s *reviewStack) cleanup() {
	ctx := context.Background()
	if len(s.offers) != 0 {
		_, _ = s.db.Collection("catalog_reviews").DeleteMany(ctx, bson.M{"offer_id": bson.M{"$in": s.offers}})
		_, _ = s.db.Collection("offer_publications").DeleteMany(ctx, bson.M{"offer_id": bson.M{"$in": s.offers}})
		_, _ = s.db.Collection("price_observations").DeleteMany(ctx, bson.M{"offer_id": bson.M{"$in": s.offers}})
		_, _ = s.db.Collection("catalog_offers").DeleteMany(ctx, bson.M{"_id": bson.M{"$in": s.offers}})
	}
	if len(s.reviewIDs) != 0 {
		_, _ = s.db.Collection("catalog_review_audit").DeleteMany(ctx, bson.M{"entity.id": bson.M{"$in": s.reviewIDs}})
	}
	if len(s.products) != 0 {
		_, _ = s.db.Collection("product_identities").DeleteMany(ctx, bson.M{"_id": bson.M{"$in": s.products}})
	}
	_, _ = s.db.Collection("catalog_sources").DeleteMany(ctx, bson.M{"_id": s.sourceID})
}

func (s *reviewStack) insertProduct(t *testing.T, variant, packageName string, units int32, gtin string) bson.ObjectID {
	t.Helper()
	id := bson.NewObjectID()
	now := time.Now().UTC()
	_, err := s.db.Collection("product_identities").InsertOne(t.Context(), bson.M{
		"_id": id, "title_normalized": "review " + id.Hex(), "brand": "Example", "model": "A1", "gtin": gtin,
		"variant": bson.M{"description": variant}, "packaging": bson.M{"description": packageName, "unit_count": units},
		"created_at": now, "updated_at": now,
	})
	require.NoError(t, err)
	s.products = append(s.products, id)
	return id
}

func (s *reviewStack) insertOffer(t *testing.T, link *bson.ObjectID) bson.ObjectID {
	t.Helper()
	id := bson.NewObjectID()
	now := time.Now().UTC()
	document := bson.M{"_id": id, "source_id": s.sourceID, "normalized_url": "https://review.test/" + id.Hex(), "active": true, "created_at": now, "updated_at": now}
	if link != nil {
		document["link"] = bson.M{"product_id": *link, "evidence_method": "gtin", "evidence_reference": "private-evidence", "actor_id": s.actor, "verified_at": now, "gtin": "00012345600012"}
	}
	_, err := s.db.Collection("catalog_offers").InsertOne(t.Context(), document)
	require.NoError(t, err)
	s.offers = append(s.offers, id)
	return id
}

func (s *reviewStack) insertObservation(t *testing.T, id string, offer bson.ObjectID, when time.Time, availability string, price int64) {
	t.Helper()
	_, err := s.db.Collection("price_observations").InsertOne(t.Context(), bson.M{
		"_id": id, "offer_id": offer, "collected_at": when.UTC(), "adapter_version": "test",
		"identity_evidence": bson.M{"variant": "blue", "packaging": "single", "unit_count": int32(1)},
		"stock_evidence":    bson.M{"signals": bson.A{availability}}, "availability": availability,
		"price_cents": price, "payment_condition": "pix",
	})
	require.NoError(t, err)
}

func (s *reviewStack) insertPublication(t *testing.T, id string, offer bson.ObjectID, when time.Time, decision string) {
	t.Helper()
	_, err := s.db.Collection("offer_publications").InsertOne(t.Context(), bson.M{
		"_id": id, "offer_id": offer, "collected_at": when.UTC(), "decided_at": time.Now().UTC(),
		"decision": decision, "reason": "private-reason",
	})
	require.NoError(t, err)
}

func (s *reviewStack) ensure(t *testing.T, offer bson.ObjectID, observationID, kind, reason string, when time.Time, productID *bson.ObjectID) string {
	t.Helper()
	require.NoError(t, s.service.EnsureReview(t.Context(), offer, observationID, kind, reason, when, productID))
	record, err := s.reviews.FindReviewByObservation(t.Context(), observationID, kind)
	require.NoError(t, err)
	s.reviewIDs = append(s.reviewIDs, record.ID)
	return record.ID
}

func (s *reviewStack) compare(t *testing.T, product bson.ObjectID) catalog.Comparison {
	t.Helper()
	result, err := catalogservices.NewPublic(s.store).Compare(t.Context(), product.Hex(), time.Now().UTC())
	require.NoError(t, err)
	return result
}

func (s *reviewStack) offerIDs(comparison catalog.Comparison) []string {
	ids := make([]string, 0, len(comparison.Offers))
	for _, offer := range comparison.Offers {
		ids = append(ids, offer.ID)
	}
	return ids
}

func TestReviewIdentityApprovalAndPrivacy(t *testing.T) {
	t.Parallel()
	stack := newReviewStack(t, "review-identity")
	product := stack.insertProduct(t, "blue", "single", 1, "00012345600012")
	offer := stack.insertOffer(t, nil)
	observationID := "30000000-0000-4000-8000-000000000001"
	stack.insertObservation(t, observationID, offer, stack.now(), "available", 10000)

	reviewID := stack.ensure(t, offer, observationID, catalog.ReviewKindIdentity, "insufficient identity", stack.now(), nil)
	pending, err := stack.service.GetReview(t.Context(), reviewID)
	require.NoError(t, err)
	require.Equal(t, catalog.ReviewStatusPending, pending.Status)
	require.Equal(t, offer.Hex(), pending.OfferID)
	require.NotNil(t, pending.CollectedAt)

	approved, err := stack.service.DecideReview(t.Context(), stack.actor, reviewID, catalog.ReviewDecisionInput{
		Decision: catalog.ReviewDecisionApprove, Reason: "verified against the store listing",
		ProductID: product.Hex(), EvidenceMethod: "gtin", EvidenceReference: "listing 1",
		ObservedGTIN: "00012345600012", ObservedVariant: catalog.Variant{Description: "blue"},
		ObservedPackaging: catalog.Packaging{Description: "single", UnitCount: 1},
	})
	require.NoError(t, err)
	require.Equal(t, catalog.ReviewStatusApproved, approved.Status)
	require.Equal(t, "current", approved.PublicationEffect)
	require.Equal(t, product.Hex(), approved.ProductID)

	link, err := stack.store.FindOfferLink(t.Context(), offer)
	require.NoError(t, err)
	require.NotNil(t, link)
	require.Equal(t, "blue", link.Variant)

	comparison := stack.compare(t, product)
	require.Contains(t, stack.offerIDs(comparison), offer.Hex())
	for _, summary := range comparison.Offers {
		if summary.ID == offer.Hex() {
			require.True(t, summary.Eligible)
			require.NotNil(t, summary.Price)
		}
	}

	// A repeated identical decision is idempotent; a different one conflicts.
	repeated, err := stack.service.DecideReview(t.Context(), stack.actor, reviewID, catalog.ReviewDecisionInput{
		Decision: catalog.ReviewDecisionApprove, Reason: "verified again",
		ProductID: product.Hex(), EvidenceMethod: "gtin", EvidenceReference: "listing 1",
		ObservedGTIN: "00012345600012", ObservedVariant: catalog.Variant{Description: "blue"},
		ObservedPackaging: catalog.Packaging{Description: "single", UnitCount: 1},
	})
	require.NoError(t, err)
	require.Equal(t, catalog.ReviewStatusApproved, repeated.Status)
	_, err = stack.service.DecideReview(t.Context(), stack.actor, reviewID, catalog.ReviewDecisionInput{
		Decision: catalog.ReviewDecisionReject, Reason: "changed my mind",
	})
	require.ErrorIs(t, err, catalog.ErrReviewConflict)
}

func TestReviewIdentityConflictsAndInsufficientEvidence(t *testing.T) {
	t.Parallel()
	stack := newReviewStack(t, "review-identity-conflict")
	product := stack.insertProduct(t, "blue", "single", 1, "00012345600012")
	offer := stack.insertOffer(t, nil)
	observationID := "30000000-0000-4000-8000-000000000002"
	stack.insertObservation(t, observationID, offer, stack.now(), "available", 10000)
	reviewID := stack.ensure(t, offer, observationID, catalog.ReviewKindIdentity, "review", stack.now(), nil)

	for _, input := range []catalog.ReviewDecisionInput{
		{Decision: "approve", Reason: "variant conflict", ProductID: product.Hex(), EvidenceMethod: "gtin",
			EvidenceReference: "listing", ObservedGTIN: "00012345600012", ObservedVariant: catalog.Variant{Description: "red"},
			ObservedPackaging: catalog.Packaging{Description: "single", UnitCount: 1}},
		{Decision: "approve", Reason: "package conflict", ProductID: product.Hex(), EvidenceMethod: "gtin",
			EvidenceReference: "listing", ObservedGTIN: "00012345600012", ObservedVariant: catalog.Variant{Description: "blue"},
			ObservedPackaging: catalog.Packaging{Description: "pair", UnitCount: 2}},
		{Decision: "approve", Reason: "identifier conflict", ProductID: product.Hex(), EvidenceMethod: "gtin",
			EvidenceReference: "listing", ObservedGTIN: "4006381333931", ObservedVariant: catalog.Variant{Description: "blue"},
			ObservedPackaging: catalog.Packaging{Description: "single", UnitCount: 1}},
	} {
		_, err := stack.service.DecideReview(t.Context(), stack.actor, reviewID, input)
		require.ErrorIs(t, err, catalog.ErrIdentityMismatch)
	}
	_, err := stack.service.DecideReview(t.Context(), stack.actor, reviewID, catalog.ReviewDecisionInput{
		Decision: "approve", Reason: "insufficient evidence", ProductID: product.Hex(), EvidenceMethod: "gtin",
		EvidenceReference: "listing", ObservedGTIN: "00012345600012",
	})
	var invalid *catalog.OfferValidationError
	require.ErrorAs(t, err, &invalid)
	_, err = stack.service.DecideReview(t.Context(), stack.actor, reviewID, catalog.ReviewDecisionInput{Decision: "approve", Reason: " "})
	require.ErrorIs(t, err, catalog.ErrInvalidInput)
}

func TestReviewIdentityApprovalHoldsAnomaly(t *testing.T) {
	t.Parallel()
	stack := newReviewStack(t, "review-identity-anomaly")
	product := stack.insertProduct(t, "blue", "single", 1, "00012345600012")
	offer := stack.insertOffer(t, nil)
	now := stack.now()
	// Five prior published prices make the candidate price anomalous.
	for index := 0; index < 5; index++ {
		id := "30000000-0000-4000-8000-00000000010" + string(rune('0'+index))
		when := now.Add(-time.Duration(index+1) * time.Hour)
		stack.insertObservation(t, id, offer, when, "available", 10000)
		stack.insertPublication(t, id, offer, when, "published")
	}
	candidate := "30000000-0000-4000-8000-000000000120"
	stack.insertObservation(t, candidate, offer, now.Add(-time.Minute), "available", 1000)
	reviewID := stack.ensure(t, offer, candidate, catalog.ReviewKindIdentity, "insufficient identity", now, nil)

	approved, err := stack.service.DecideReview(t.Context(), stack.actor, reviewID, catalog.ReviewDecisionInput{
		Decision: catalog.ReviewDecisionApprove, Reason: "verified identity",
		ProductID: product.Hex(), EvidenceMethod: "gtin", EvidenceReference: "listing",
		ObservedGTIN: "00012345600012", ObservedVariant: catalog.Variant{Description: "blue"},
		ObservedPackaging: catalog.Packaging{Description: "single", UnitCount: 1},
	})
	require.NoError(t, err)
	require.Equal(t, catalog.ReviewStatusApproved, approved.Status)
	require.Equal(t, "none", approved.PublicationEffect)

	// The link is approved, but the suspect price waits for an anomaly review.
	link, err := stack.store.FindOfferLink(t.Context(), offer)
	require.NoError(t, err)
	require.NotNil(t, link)
	var held struct {
		Decision string `bson:"decision"`
	}
	require.NoError(t, stack.db.Collection("offer_publications").FindOne(t.Context(), bson.M{"_id": candidate}).Decode(&held))
	require.Equal(t, "held", held.Decision)
	anomaly, err := stack.reviews.FindReviewByObservation(t.Context(), candidate, catalog.ReviewKindAnomaly)
	require.NoError(t, err)
	require.Equal(t, catalog.ReviewStatusPending, anomaly.Status)
	stack.reviewIDs = append(stack.reviewIDs, anomaly.ID)
}

func TestReviewAnomalyApprovalAndRejection(t *testing.T) {
	t.Parallel()
	stack := newReviewStack(t, "review-anomaly")
	product := stack.insertProduct(t, "blue", "single", 1, "00012345600012")
	heldOffer := stack.insertOffer(t, &product)
	heldObservation := "30000000-0000-4000-8000-000000000003"
	stack.insertObservation(t, heldObservation, heldOffer, stack.now(), "available", 1000)
	stack.insertPublication(t, heldObservation, heldOffer, stack.now(), "held")
	heldReview := stack.ensure(t, heldOffer, heldObservation, catalog.ReviewKindAnomaly, "price_drop", stack.now(), &product)

	// Before a decision the held observation stays private.
	_, err := catalogservices.NewPublic(stack.store).Compare(t.Context(), product.Hex(), time.Now().UTC())
	require.ErrorIs(t, err, catalog.ErrNotFound)

	approved, err := stack.service.DecideReview(t.Context(), stack.actor, heldReview, catalog.ReviewDecisionInput{
		Decision: catalog.ReviewDecisionApprove, Reason: "confirmed the promotion",
	})
	require.NoError(t, err)
	require.Equal(t, "current", approved.PublicationEffect)
	require.Contains(t, stack.offerIDs(stack.compare(t, product)), heldOffer.Hex())

	rejectedOffer := stack.insertOffer(t, &product)
	rejectedObservation := "30000000-0000-4000-8000-000000000004"
	stack.insertObservation(t, rejectedObservation, rejectedOffer, stack.now(), "available", 500)
	stack.insertPublication(t, rejectedObservation, rejectedOffer, stack.now(), "held")
	rejectedReview := stack.ensure(t, rejectedOffer, rejectedObservation, catalog.ReviewKindAnomaly, "price_drop", stack.now(), &product)
	rejected, err := stack.service.DecideReview(t.Context(), stack.actor, rejectedReview, catalog.ReviewDecisionInput{
		Decision: catalog.ReviewDecisionReject, Reason: "the price is not credible",
	})
	require.NoError(t, err)
	require.Equal(t, catalog.ReviewStatusRejected, rejected.Status)
	require.Equal(t, "none", rejected.PublicationEffect)
	require.NotContains(t, stack.offerIDs(stack.compare(t, product)), rejectedOffer.Hex())
}

func TestReviewExpiryAndOlderApproval(t *testing.T) {
	t.Parallel()
	stack := newReviewStack(t, "review-expiry")
	product := stack.insertProduct(t, "blue", "single", 1, "00012345600012")
	offer := stack.insertOffer(t, &product)
	newer := stack.now().Add(-time.Hour)
	older := stack.now().Add(-2 * time.Hour)
	newerObservation := "30000000-0000-4000-8000-000000000005"
	olderObservation := "30000000-0000-4000-8000-000000000006"
	stack.insertObservation(t, newerObservation, offer, newer, "available", 20000)
	stack.insertPublication(t, newerObservation, offer, newer, "published")
	stack.insertObservation(t, olderObservation, offer, older, "available", 1000)
	stack.insertPublication(t, olderObservation, offer, older, "held")
	olderReview := stack.ensure(t, offer, olderObservation, catalog.ReviewKindAnomaly, "price_drop", older, &product)
	approved, err := stack.service.DecideReview(t.Context(), stack.actor, olderReview, catalog.ReviewDecisionInput{
		Decision: catalog.ReviewDecisionApprove, Reason: "older result is valid",
	})
	require.NoError(t, err)
	require.Equal(t, "history_only", approved.PublicationEffect)
	// The newer publication stays first; the older approval does not replace it.
	comparison := stack.compare(t, product)
	require.Contains(t, stack.offerIDs(comparison), offer.Hex())
	for _, summary := range comparison.Offers {
		if summary.ID == offer.Hex() {
			require.EqualValues(t, 20000, summary.Price.AmountCents)
		}
	}

	expiredOffer := stack.insertOffer(t, &product)
	expiredObservation := "30000000-0000-4000-8000-000000000007"
	expiredAt := stack.now().Add(-25 * time.Hour)
	stack.insertObservation(t, expiredObservation, expiredOffer, expiredAt, "available", 3000)
	stack.insertPublication(t, expiredObservation, expiredOffer, expiredAt, "held")
	expiredReview := stack.ensure(t, expiredOffer, expiredObservation, catalog.ReviewKindAnomaly, "price_drop", expiredAt, &product)
	expired, err := stack.service.DecideReview(t.Context(), stack.actor, expiredReview, catalog.ReviewDecisionInput{
		Decision: catalog.ReviewDecisionApprove, Reason: "approved but expired",
	})
	require.NoError(t, err)
	require.Equal(t, "none", expired.PublicationEffect)
	require.NotContains(t, stack.offerIDs(stack.compare(t, product)), expiredOffer.Hex())
}

func TestReviewLowestPriceTies(t *testing.T) {
	t.Parallel()
	stack := newReviewStack(t, "review-ties")
	product := stack.insertProduct(t, "blue", "single", 1, "00012345600012")
	first := stack.insertOffer(t, &product)
	second := stack.insertOffer(t, &product)
	now := stack.now()
	for index, offer := range []bson.ObjectID{first, second} {
		observationID := "30000000-0000-4000-8000-00000000001" + string(rune('0'+index))
		when := now.Add(-time.Duration(index) * time.Minute)
		stack.insertObservation(t, observationID, offer, when, "available", 10000)
		stack.insertPublication(t, observationID, offer, when, "published")
	}
	comparison := stack.compare(t, product)
	require.ElementsMatch(t, []string{first.Hex(), second.Hex()}, comparison.BestOfferIDs)
}

func TestReviewObservationPreview(t *testing.T) {
	t.Parallel()
	stack := newReviewStack(t, "review-preview")
	product := stack.insertProduct(t, "blue", "single", 1, "00012345600012")
	offer := stack.insertOffer(t, &product)
	collected := stack.now()
	observationID := "30000000-0000-4000-8000-000000000030"
	_, err := stack.db.Collection("price_observations").InsertOne(t.Context(), bson.M{
		"_id": observationID, "offer_id": offer, "collected_at": collected, "adapter_version": "test",
		"identity_evidence": bson.M{
			"title": "Filamento PLA", "brand": "Marca", "model": "PLA-1KG", "gtin": "00012345600012",
			"variant": "blue", "packaging": "single", "unit_count": int32(1),
		},
		"stock_evidence": bson.M{"signals": bson.A{"available"}}, "availability": "available",
		"price_cents": int64(7990), "payment_condition": "pix",
	})
	require.NoError(t, err)
	reviewID := stack.ensure(t, offer, observationID, catalog.ReviewKindIdentity, "review", collected, nil)

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	verify := func(_ context.Context, token string) (identity.Claims, error) {
		roles := []string{"end_user"}
		if token == "manager" {
			roles = []string{"manager"}
		}
		return identity.Claims{Subject: token, Name: token, Email: token + "@example.com", Roles: roles}, nil
	}
	server := httpapi.New(nil, logger)
	httpapi.RegisterOperatorReviews(server, stack.service, verify, collectionProfile{ID: stack.actor}, logger)
	path := "/api/v1/operations/catalog/reviews/" + reviewID

	request := httptest.NewRequest(http.MethodGet, path, nil)
	request.Header.Set("Authorization", "Bearer manager")
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	body := recorder.Body.String()
	require.Equal(t, "no-store", recorder.Header().Get("Cache-Control"))
	require.Contains(t, body, `"observationPreview"`)
	require.Contains(t, body, `"title":"Filamento PLA"`)
	require.Contains(t, body, `"brand":"Marca"`)
	require.Contains(t, body, `"model":"PLA-1KG"`)
	require.Contains(t, body, `"gtin":"00012345600012"`)
	require.Contains(t, body, `"amountCents":7990`)
	require.Contains(t, body, `"paymentCondition":"pix"`)
	require.Contains(t, body, `"availability":"available"`)
	require.Contains(t, body, `"storeName":"Review"`)
	require.Contains(t, body, `"offerUrl":"https://review.test/`)
	require.Contains(t, body, `"observedTitle":"Filamento PLA"`)
	require.NotContains(t, body, "private-")
	require.NotContains(t, body, "evidence")

	// An incomplete review with no saved observation stays accessible.
	_, err = stack.db.Collection("price_observations").DeleteOne(t.Context(), bson.M{"_id": observationID})
	require.NoError(t, err)
	missing := httptest.NewRequest(http.MethodGet, path, nil)
	missing.Header.Set("Authorization", "Bearer manager")
	missingResponse := httptest.NewRecorder()
	server.ServeHTTP(missingResponse, missing)
	require.Equal(t, http.StatusOK, missingResponse.Code, missingResponse.Body.String())
	require.NotContains(t, missingResponse.Body.String(), "observationPreview")
}

func TestReviewListContextAndPagination(t *testing.T) {
	t.Parallel()
	stack := newReviewStack(t, "review-list-context")
	first := stack.insertOffer(t, nil)
	second := stack.insertOffer(t, nil)
	now := stack.now()
	obs1 := "30000000-0000-4000-8000-000000000041"
	obs2 := "30000000-0000-4000-8000-000000000042"
	stack.insertObservation(t, obs1, first, now, "available", 10000)
	stack.insertObservation(t, obs2, second, now, "available", 10000)
	_, err := stack.db.Collection("price_observations").UpdateOne(t.Context(), bson.M{"_id": obs1}, bson.M{"$set": bson.M{"identity_evidence.title": "Item observado"}})
	require.NoError(t, err)
	stack.ensure(t, first, obs1, catalog.ReviewKindIdentity, "review", now, nil)
	stack.ensure(t, second, obs2, catalog.ReviewKindAnomaly, "review", now, nil)

	page, err := stack.service.ListReviews(t.Context(), "", "pending", stack.sourceID+".test", "", 1)
	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	require.NotNil(t, page.NextCursor)
	next, err := stack.service.ListReviews(t.Context(), "", "pending", stack.sourceID+".test", *page.NextCursor, 1)
	require.NoError(t, err)
	require.Len(t, next.Items, 1)
	require.Nil(t, next.NextCursor)
	require.NotEqual(t, page.Items[0].ID, next.Items[0].ID)
	items := append(page.Items, next.Items...)
	for _, item := range items {
		require.Equal(t, "Review", item.StoreName)
		require.Equal(t, "https://review.test/"+item.OfferID, item.OfferURL)
		if item.Kind == catalog.ReviewKindIdentity {
			require.Equal(t, "Item observado", item.ObservedTitle)
		}
	}

	_, err = stack.db.Collection("catalog_offers").DeleteOne(t.Context(), bson.M{"_id": first})
	require.NoError(t, err)
	list, err := stack.service.ListReviews(t.Context(), "identity", "pending", "", "", 100)
	require.NoError(t, err)
	var found bool
	for _, item := range list.Items {
		if item.OfferID == first.Hex() {
			found = true
			require.Empty(t, item.OfferURL)
			require.Empty(t, item.StoreName)
			require.Equal(t, "Item observado", item.ObservedTitle)
		}
	}
	require.True(t, found)
}

func TestReviewHTTPContractAndRoles(t *testing.T) {
	t.Parallel()
	stack := newReviewStack(t, "review-http")
	product := stack.insertProduct(t, "blue", "single", 1, "00012345600012")
	offer := stack.insertOffer(t, nil)
	observationID := "30000000-0000-4000-8000-000000000020"
	stack.insertObservation(t, observationID, offer, stack.now(), "available", 10000)
	reviewID := stack.ensure(t, offer, observationID, catalog.ReviewKindIdentity, "review", stack.now(), nil)

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	verify := func(_ context.Context, token string) (identity.Claims, error) {
		roles := []string{"end_user"}
		if token == "manager" {
			roles = []string{"manager"}
		}
		return identity.Claims{Subject: token, Name: token, Email: token + "@example.com", Roles: roles}, nil
	}
	server := httpapi.New(nil, logger)
	httpapi.RegisterOperatorReviews(server, stack.service, verify, collectionProfile{ID: stack.actor}, logger)

	reviewPath := "/api/v1/operations/catalog/reviews/" + reviewID
	unauthenticated := httptest.NewRequest(http.MethodGet, reviewPath, nil)
	unauthenticatedResponse := httptest.NewRecorder()
	server.ServeHTTP(unauthenticatedResponse, unauthenticated)
	require.Equal(t, http.StatusUnauthorized, unauthenticatedResponse.Code)

	denied := httptest.NewRequest(http.MethodGet, reviewPath, nil)
	denied.Header.Set("Authorization", "Bearer end-user")
	deniedResponse := httptest.NewRecorder()
	server.ServeHTTP(deniedResponse, denied)
	require.Equal(t, http.StatusForbidden, deniedResponse.Code)

	read := httptest.NewRequest(http.MethodGet, reviewPath, nil)
	read.Header.Set("Authorization", "Bearer manager")
	readResponse := httptest.NewRecorder()
	server.ServeHTTP(readResponse, read)
	require.Equal(t, http.StatusOK, readResponse.Code, readResponse.Body.String())
	require.Equal(t, "no-store", readResponse.Header().Get("Cache-Control"))
	require.NotContains(t, readResponse.Body.String(), "private-")

	list := httptest.NewRequest(http.MethodGet, "/api/v1/operations/catalog/reviews?kind=identity&limit=5", nil)
	list.Header.Set("Authorization", "Bearer manager")
	listResponse := httptest.NewRecorder()
	server.ServeHTTP(listResponse, list)
	require.Equal(t, http.StatusOK, listResponse.Code, listResponse.Body.String())

	invalidKind := httptest.NewRequest(http.MethodGet, "/api/v1/operations/catalog/reviews?kind=price", nil)
	invalidKind.Header.Set("Authorization", "Bearer manager")
	invalidKindResponse := httptest.NewRecorder()
	server.ServeHTTP(invalidKindResponse, invalidKind)
	require.Equal(t, http.StatusBadRequest, invalidKindResponse.Code)

	missing := httptest.NewRequest(http.MethodGet, "/api/v1/operations/catalog/reviews/30000000-0000-4000-8000-0000000000ff", nil)
	missing.Header.Set("Authorization", "Bearer manager")
	missingResponse := httptest.NewRecorder()
	server.ServeHTTP(missingResponse, missing)
	require.Equal(t, http.StatusNotFound, missingResponse.Code)

	decisionBody := `{"decision":"approve","reason":"verified","productId":"` + product.Hex() + `","evidenceMethod":"gtin","evidenceReference":"listing","observedGtin":"00012345600012","observedVariant":{"description":"blue"},"observedPackaging":{"description":"single","unitCount":1}}`
	decision := httptest.NewRequest(http.MethodPut, reviewPath+"/decision", strings.NewReader(decisionBody))
	decision.Header.Set("Authorization", "Bearer manager")
	decision.Header.Set("Content-Type", "application/json")
	decisionResponse := httptest.NewRecorder()
	server.ServeHTTP(decisionResponse, decision)
	require.Equal(t, http.StatusOK, decisionResponse.Code, decisionResponse.Body.String())

	blank := httptest.NewRequest(http.MethodPut, reviewPath+"/decision", strings.NewReader(`{"decision":"approve","reason":"  "}`))
	blank.Header.Set("Authorization", "Bearer manager")
	blank.Header.Set("Content-Type", "application/json")
	blankResponse := httptest.NewRecorder()
	server.ServeHTTP(blankResponse, blank)
	require.Equal(t, http.StatusBadRequest, blankResponse.Code)
}

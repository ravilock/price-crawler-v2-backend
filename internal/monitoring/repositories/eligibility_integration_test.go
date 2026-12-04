//go:build integration

package repositories

import (
	"context"
	"crypto/rand"
	"testing"
	"time"

	monitoringmodels "github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// TestEligiblePricesPrefersNewestObservation proves that the query selects the
// newest observation before it tests availability. A newer unavailable
// observation hides every older price of that offer.
func TestEligiblePricesPrefersNewestObservation(t *testing.T) {
	t.Parallel()
	db, _ := monitoringTestDatabases(t)
	store := NewStore(db)
	productID := bson.NewObjectID()
	offerID := bson.NewObjectID()
	now := time.Now().UTC().Truncate(time.Millisecond)
	t.Cleanup(func() { cleanupEligibility(db, offerID) })

	seedOffer(t, db, offerID, productID, now)
	seedPublished(t, db, testUUID(t), offerID, now.Add(-2*time.Hour), now.Add(-2*time.Hour), "available", 10000)
	seedPublished(t, db, testUUID(t), offerID, now.Add(-time.Hour), now.Add(-time.Hour), "unavailable", 5000)

	point := monitoringmodels.EventPoint{EffectiveAt: now, CollectedAt: now, ObservationID: "event"}
	set, err := store.EligiblePrices(t.Context(), productID, point)
	require.NoError(t, err)
	require.True(t, set.Empty(), "newest unavailable observation must hide the older price")
}

// TestEligiblePricesKeepsNewestAvailableObservation proves the happy path.
func TestEligiblePricesKeepsNewestAvailableObservation(t *testing.T) {
	t.Parallel()
	db, _ := monitoringTestDatabases(t)
	store := NewStore(db)
	productID := bson.NewObjectID()
	offerID := bson.NewObjectID()
	now := time.Now().UTC().Truncate(time.Millisecond)
	t.Cleanup(func() { cleanupEligibility(db, offerID) })

	seedOffer(t, db, offerID, productID, now)
	seedPublished(t, db, testUUID(t), offerID, now.Add(-2*time.Hour), now.Add(-2*time.Hour), "available", 12000)
	seedPublished(t, db, testUUID(t), offerID, now.Add(-time.Hour), now.Add(-time.Hour), "available", 10000)

	point := monitoringmodels.EventPoint{EffectiveAt: now, CollectedAt: now, ObservationID: "event"}
	set, err := store.EligiblePrices(t.Context(), productID, point)
	require.NoError(t, err)
	require.Equal(t, int64(10000), set.BestPriceCents)
	require.Equal(t, offerID, set.TiedOfferIDs[0])
}

// TestEligiblePricesCreationIncludesEqualEffectiveTime proves that a creation
// point includes an observation whose effective time equals created_at.
func TestEligiblePricesCreationIncludesEqualEffectiveTime(t *testing.T) {
	t.Parallel()
	db, _ := monitoringTestDatabases(t)
	store := NewStore(db)
	productID := bson.NewObjectID()
	offerID := bson.NewObjectID()
	created := time.Now().UTC().Truncate(time.Millisecond)
	t.Cleanup(func() { cleanupEligibility(db, offerID) })

	seedOffer(t, db, offerID, productID, created)
	seedPublished(t, db, testUUID(t), offerID, created, created, "available", 10000)

	// A creation point carries an empty observation ID.
	point := monitoringmodels.EventPoint{EffectiveAt: created, CollectedAt: created}
	set, err := store.EligiblePrices(t.Context(), productID, point)
	require.NoError(t, err)
	require.Equal(t, int64(10000), set.BestPriceCents)
}

// TestEligiblePricesExcludesHistoryOnly proves that history-only approvals never
// enter the eligible set.
func TestEligiblePricesExcludesHistoryOnly(t *testing.T) {
	t.Parallel()
	db, _ := monitoringTestDatabases(t)
	store := NewStore(db)
	productID := bson.NewObjectID()
	offerID := bson.NewObjectID()
	now := time.Now().UTC().Truncate(time.Millisecond)
	obsID := testUUID(t)
	t.Cleanup(func() { cleanupEligibility(db, offerID) })

	seedOffer(t, db, offerID, productID, now)
	seedHeld(t, db, obsID, offerID, now.Add(-time.Hour), now.Add(-time.Hour))
	seedReview(t, db, obsID, offerID, "approved", "history_only", now.Add(-time.Hour))
	seedObservation(t, db, obsID, offerID, now.Add(-time.Hour), "available", 8000)

	point := monitoringmodels.EventPoint{EffectiveAt: now, CollectedAt: now, ObservationID: "event"}
	set, err := store.EligiblePrices(t.Context(), productID, point)
	require.NoError(t, err)
	require.True(t, set.Empty(), "history_only approval must not create a price")
}

func TestEligiblePricesExcludesRepairedHistoryOnly(t *testing.T) {
	t.Parallel()
	db, _ := monitoringTestDatabases(t)
	productID, offerID := bson.NewObjectID(), bson.NewObjectID()
	now := time.Now().UTC().Truncate(time.Millisecond)
	obsID := testUUID(t)
	t.Cleanup(func() { cleanupEligibility(db, offerID) })
	seedOffer(t, db, offerID, productID, now)
	seedPublished(t, db, obsID, offerID, now.Add(-time.Hour), now.Add(-time.Minute), "available", 100)
	seedReview(t, db, obsID, offerID, "approved", "history_only", now.Add(-time.Minute))
	set, err := NewStore(db).EligiblePrices(t.Context(), productID, monitoringmodels.EventPoint{EffectiveAt: now, CollectedAt: now})
	require.NoError(t, err)
	require.True(t, set.Empty())
}

func TestEligiblePricesUsesPublishingApprovalTime(t *testing.T) {
	t.Parallel()
	db, _ := monitoringTestDatabases(t)
	productID, offerID := bson.NewObjectID(), bson.NewObjectID()
	now := time.Now().UTC().Truncate(time.Millisecond)
	obsID := testUUID(t)
	t.Cleanup(func() { cleanupEligibility(db, offerID) })
	seedOffer(t, db, offerID, productID, now)
	seedPublished(t, db, obsID, offerID, now.Add(-3*time.Hour), now.Add(-3*time.Hour), "available", 100)
	seedReview(t, db, obsID, offerID, "approved", "current", now.Add(-time.Hour))
	store := NewStore(db)
	before := now.Add(-2 * time.Hour)
	set, err := store.EligiblePrices(t.Context(), productID, monitoringmodels.EventPoint{EffectiveAt: before, CollectedAt: before})
	require.NoError(t, err)
	require.True(t, set.Empty())
	set, err = store.EligiblePrices(t.Context(), productID, monitoringmodels.EventPoint{EffectiveAt: now, CollectedAt: now})
	require.NoError(t, err)
	require.Equal(t, int64(100), set.BestPriceCents)
}

// TestEligiblePricesExcludesExpiredObservation proves the strict 24-hour cutoff.
func TestEligiblePricesExcludesExpiredObservation(t *testing.T) {
	t.Parallel()
	db, _ := monitoringTestDatabases(t)
	store := NewStore(db)
	productID := bson.NewObjectID()
	offerID := bson.NewObjectID()
	now := time.Now().UTC().Truncate(time.Millisecond)
	collected := now.Add(-25 * time.Hour)
	t.Cleanup(func() { cleanupEligibility(db, offerID) })

	seedOffer(t, db, offerID, productID, now)
	seedPublished(t, db, testUUID(t), offerID, collected, collected, "available", 10000)

	point := monitoringmodels.EventPoint{EffectiveAt: now, CollectedAt: now, ObservationID: "event"}
	set, err := store.EligiblePrices(t.Context(), productID, point)
	require.NoError(t, err)
	require.True(t, set.Empty(), "an observation older than 24h must not be eligible")
}

// TestEligiblePricesCreationSeesApprovalWithoutPublication proves a rule
// created before the reconciler repairs a publication row still sees a current
// approval. A creation point has an empty observation ID.
func TestEligiblePricesCreationSeesApprovalWithoutPublication(t *testing.T) {
	t.Parallel()
	db, _ := monitoringTestDatabases(t)
	productID, offerID := bson.NewObjectID(), bson.NewObjectID()
	created := time.Now().UTC().Truncate(time.Millisecond)
	obsID := testUUID(t)
	t.Cleanup(func() { cleanupEligibility(db, offerID) })
	seedOffer(t, db, offerID, productID, created)
	// No offer_publications row: the reconciler has not repaired it yet.
	seedReview(t, db, obsID, offerID, "approved", "current", created.Add(-time.Hour))
	seedObservation(t, db, obsID, offerID, created.Add(-time.Hour), "available", 100)

	set, err := NewStore(db).EligiblePrices(t.Context(), productID,
		monitoringmodels.EventPoint{EffectiveAt: created, CollectedAt: created})
	require.NoError(t, err)
	require.Equal(t, int64(100), set.BestPriceCents)
	require.Equal(t, offerID, set.TiedOfferIDs[0])
}

// TestEligiblePricesExcludesHistoryOnlyWithoutPublication proves a history-only
// approval without a publication row never enters the eligible set.
func TestEligiblePricesExcludesHistoryOnlyWithoutPublication(t *testing.T) {
	t.Parallel()
	db, _ := monitoringTestDatabases(t)
	productID, offerID := bson.NewObjectID(), bson.NewObjectID()
	now := time.Now().UTC().Truncate(time.Millisecond)
	obsID := testUUID(t)
	t.Cleanup(func() { cleanupEligibility(db, offerID) })
	seedOffer(t, db, offerID, productID, now)
	seedReview(t, db, obsID, offerID, "approved", "history_only", now.Add(-time.Hour))
	seedObservation(t, db, obsID, offerID, now.Add(-time.Hour), "available", 100)

	set, err := NewStore(db).EligiblePrices(t.Context(), productID,
		monitoringmodels.EventPoint{EffectiveAt: now, CollectedAt: now, ObservationID: "event"})
	require.NoError(t, err)
	require.True(t, set.Empty())
}

// seedOffer writes one linked catalog offer that satisfies the strict schema.
func seedOffer(t *testing.T, db *mongo.Database, offerID, productID bson.ObjectID, now time.Time) {
	t.Helper()
	_, err := db.Collection("catalog_offers").InsertOne(t.Context(), bson.M{
		"_id": offerID, "source_id": "eligibility-test", "normalized_url": "https://example.test/" + offerID.Hex(),
		"active": true, "created_at": now, "updated_at": now,
		"link": bson.M{
			"product_id": productID, "evidence_method": "brand_model", "evidence_reference": "eligibility-test",
			"actor_id": bson.NewObjectID(), "verified_at": now, "brand": "Test", "model": offerID.Hex(),
		},
	})
	require.NoError(t, err)
}

func seedPublished(t *testing.T, db *mongo.Database, obsID string, offerID bson.ObjectID, collectedAt, decidedAt time.Time, availability string, price int64) {
	t.Helper()
	seedPublication(t, db, obsID, offerID, collectedAt, decidedAt, "published")
	seedObservation(t, db, obsID, offerID, collectedAt, availability, price)
}

func seedHeld(t *testing.T, db *mongo.Database, obsID string, offerID bson.ObjectID, collectedAt, decidedAt time.Time) {
	t.Helper()
	seedPublication(t, db, obsID, offerID, collectedAt, decidedAt, "held")
}

func seedPublication(t *testing.T, db *mongo.Database, obsID string, offerID bson.ObjectID, collectedAt, decidedAt time.Time, decision string) {
	t.Helper()
	_, err := db.Collection("offer_publications").InsertOne(t.Context(), bson.M{
		"_id": obsID, "offer_id": offerID, "collected_at": collectedAt, "decided_at": decidedAt,
		"decision": decision, "reason": "eligibility-test",
	})
	require.NoError(t, err)
}

func seedReview(t *testing.T, db *mongo.Database, obsID string, offerID bson.ObjectID, status, effect string, decidedAt time.Time) {
	t.Helper()
	_, err := db.Collection("catalog_reviews").InsertOne(t.Context(), bson.M{
		"_id": testUUID(t), "kind": "anomaly", "offer_id": offerID, "observation_id": obsID,
		"status": status, "publication_effect": effect, "reason": "eligibility-test",
		"actor": "eligibility-test", "created_at": decidedAt, "decided_at": decidedAt,
	})
	require.NoError(t, err)
}

// seedIdentityReview writes one approved identity review. The strict schema
// requires the product and evidence fields for an approved identity record.
func seedIdentityReview(t *testing.T, db *mongo.Database, obsID string, offerID, productID bson.ObjectID, effect string, decidedAt time.Time) {
	t.Helper()
	_, err := db.Collection("catalog_reviews").InsertOne(t.Context(), bson.M{
		"_id": testUUID(t), "kind": "identity", "offer_id": offerID, "observation_id": obsID,
		"product_id": productID, "status": "approved", "publication_effect": effect,
		"reason": "eligibility-test", "actor": "eligibility-test", "created_at": decidedAt,
		"decided_at": decidedAt, "evidence_method": "brand_model", "evidence_reference": "eligibility-test",
	})
	require.NoError(t, err)
}

func seedObservation(t *testing.T, db *mongo.Database, obsID string, offerID bson.ObjectID, collectedAt time.Time, availability string, price int64) {
	t.Helper()
	_, err := db.Collection("price_observations").InsertOne(t.Context(), bson.M{
		"_id": obsID, "offer_id": offerID, "collected_at": collectedAt, "adapter_version": "test",
		"identity_evidence": bson.M{}, "stock_evidence": bson.M{}, "availability": availability,
		"price_cents": price, "payment_condition": "cash",
	})
	require.NoError(t, err)
}

func cleanupEligibility(db *mongo.Database, offerID bson.ObjectID) {
	ctx := context.Background()
	_, _ = db.Collection("catalog_offers").DeleteOne(ctx, bson.M{"_id": offerID})
	_, _ = db.Collection("offer_publications").DeleteMany(ctx, bson.M{"offer_id": offerID})
	_, _ = db.Collection("price_observations").DeleteMany(ctx, bson.M{"offer_id": offerID})
	_, _ = db.Collection("catalog_reviews").DeleteMany(ctx, bson.M{"offer_id": offerID})
}

// testUUID returns one lowercase version-4 UUID string that satisfies the
// strict observation, publication, and review ID patterns.
func testUUID(t *testing.T) string {
	t.Helper()
	var value [16]byte
	_, err := rand.Read(value[:])
	require.NoError(t, err)
	value[6] = (value[6] & 0x0f) | 0x40
	value[8] = (value[8] & 0x3f) | 0x80
	const digits = "0123456789abcdef"
	out := make([]byte, 0, 36)
	for index, byteValue := range value {
		if index == 4 || index == 6 || index == 8 || index == 10 {
			out = append(out, '-')
		}
		out = append(out, digits[byteValue>>4], digits[byteValue&0x0f])
	}
	return string(out)
}

// TestEligiblePricesPrefersCurrentApprovalAfterHistoryOnly proves a current
// publishing approval stays eligible when a history-only approval also exists.
// The unique observation index allows one review per kind, so the history-only
// record is an identity review and the current record is an anomaly review.
func TestEligiblePricesPrefersCurrentApprovalAfterHistoryOnly(t *testing.T) {
	t.Parallel()
	db, _ := monitoringTestDatabases(t)
	productID, offerID := bson.NewObjectID(), bson.NewObjectID()
	now := time.Now().UTC().Truncate(time.Millisecond)
	obsID := testUUID(t)
	t.Cleanup(func() { cleanupEligibility(db, offerID) })
	seedOffer(t, db, offerID, productID, now)
	seedPublished(t, db, obsID, offerID, now.Add(-2*time.Hour), now.Add(-2*time.Hour), "available", 100)
	seedIdentityReview(t, db, obsID, offerID, productID, "history_only", now.Add(-2*time.Hour))
	seedReview(t, db, obsID, offerID, "approved", "current", now.Add(-time.Hour))
	set, err := NewStore(db).EligiblePrices(t.Context(), productID, monitoringmodels.EventPoint{EffectiveAt: now, CollectedAt: now})
	require.NoError(t, err)
	require.Equal(t, int64(100), set.BestPriceCents)
}

//go:build integration

package repositories

import (
	"context"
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
	db, _ := monitoringTestDatabases(t)
	store := NewStore(db)
	productID := bson.NewObjectID()
	offerID := bson.NewObjectID()
	now := time.Now().UTC().Truncate(time.Millisecond)
	t.Cleanup(func() { cleanupEligibility(db, offerID) })

	seedOffer(t, db, offerID, productID, now)
	seedPublished(t, db, "obs-old-"+offerID.Hex(), offerID, now.Add(-2*time.Hour), now.Add(-2*time.Hour), "available", 10000)
	seedPublished(t, db, "obs-new-"+offerID.Hex(), offerID, now.Add(-time.Hour), now.Add(-time.Hour), "unavailable", 5000)

	point := monitoringmodels.EventPoint{EffectiveAt: now, CollectedAt: now, ObservationID: "event"}
	set, err := store.EligiblePrices(t.Context(), productID, point)
	require.NoError(t, err)
	require.True(t, set.Empty(), "newest unavailable observation must hide the older price")
}

// TestEligiblePricesKeepsNewestAvailableObservation proves the happy path.
func TestEligiblePricesKeepsNewestAvailableObservation(t *testing.T) {
	db, _ := monitoringTestDatabases(t)
	store := NewStore(db)
	productID := bson.NewObjectID()
	offerID := bson.NewObjectID()
	now := time.Now().UTC().Truncate(time.Millisecond)
	t.Cleanup(func() { cleanupEligibility(db, offerID) })

	seedOffer(t, db, offerID, productID, now)
	seedPublished(t, db, "obs-old-"+offerID.Hex(), offerID, now.Add(-2*time.Hour), now.Add(-2*time.Hour), "available", 12000)
	seedPublished(t, db, "obs-new-"+offerID.Hex(), offerID, now.Add(-time.Hour), now.Add(-time.Hour), "available", 10000)

	point := monitoringmodels.EventPoint{EffectiveAt: now, CollectedAt: now, ObservationID: "event"}
	set, err := store.EligiblePrices(t.Context(), productID, point)
	require.NoError(t, err)
	require.Equal(t, int64(10000), set.BestPriceCents)
	require.Equal(t, offerID, set.TiedOfferIDs[0])
}

// TestEligiblePricesCreationIncludesEqualEffectiveTime proves that a creation
// point includes an observation whose effective time equals created_at.
func TestEligiblePricesCreationIncludesEqualEffectiveTime(t *testing.T) {
	db, _ := monitoringTestDatabases(t)
	store := NewStore(db)
	productID := bson.NewObjectID()
	offerID := bson.NewObjectID()
	created := time.Now().UTC().Truncate(time.Millisecond)
	t.Cleanup(func() { cleanupEligibility(db, offerID) })

	seedOffer(t, db, offerID, productID, created)
	seedPublished(t, db, "obs-equal-"+offerID.Hex(), offerID, created, created, "available", 10000)

	// A creation point carries an empty observation ID.
	point := monitoringmodels.EventPoint{EffectiveAt: created, CollectedAt: created}
	set, err := store.EligiblePrices(t.Context(), productID, point)
	require.NoError(t, err)
	require.Equal(t, int64(10000), set.BestPriceCents)
}

// TestEligiblePricesExcludesHistoryOnly proves that history-only approvals never
// enter the eligible set.
func TestEligiblePricesExcludesHistoryOnly(t *testing.T) {
	db, _ := monitoringTestDatabases(t)
	store := NewStore(db)
	productID := bson.NewObjectID()
	offerID := bson.NewObjectID()
	now := time.Now().UTC().Truncate(time.Millisecond)
	obsID := "obs-history-" + offerID.Hex()
	t.Cleanup(func() { cleanupEligibility(db, offerID) })

	seedOffer(t, db, offerID, productID, now)
	seedHeld(t, db, obsID, offerID, now.Add(-time.Hour), now.Add(-time.Hour))
	seedReview(t, db, obsID, "approved", "history_only", now.Add(-time.Hour))
	seedObservation(t, db, obsID, offerID, now.Add(-time.Hour), "available", 8000)

	point := monitoringmodels.EventPoint{EffectiveAt: now, CollectedAt: now, ObservationID: "event"}
	set, err := store.EligiblePrices(t.Context(), productID, point)
	require.NoError(t, err)
	require.True(t, set.Empty(), "history_only approval must not create a price")
}

// TestEligiblePricesExcludesExpiredObservation proves the strict 24-hour cutoff.
func TestEligiblePricesExcludesExpiredObservation(t *testing.T) {
	db, _ := monitoringTestDatabases(t)
	store := NewStore(db)
	productID := bson.NewObjectID()
	offerID := bson.NewObjectID()
	now := time.Now().UTC().Truncate(time.Millisecond)
	collected := now.Add(-25 * time.Hour)
	t.Cleanup(func() { cleanupEligibility(db, offerID) })

	seedOffer(t, db, offerID, productID, now)
	seedPublished(t, db, "obs-expired-"+offerID.Hex(), offerID, collected, collected, "available", 10000)

	point := monitoringmodels.EventPoint{EffectiveAt: now, CollectedAt: now, ObservationID: "event"}
	set, err := store.EligiblePrices(t.Context(), productID, point)
	require.NoError(t, err)
	require.True(t, set.Empty(), "an observation older than 24h must not be eligible")
}

func seedOffer(t *testing.T, db *mongo.Database, offerID, productID bson.ObjectID, now time.Time) {
	t.Helper()
	_, err := db.Collection("catalog_offers").InsertOne(t.Context(), bson.M{
		"_id": offerID, "source_id": "eligibility-test", "normalized_url": "https://example.test/" + offerID.Hex(),
		"active": true, "link": bson.M{"product_id": productID}, "created_at": now, "updated_at": now,
	})
	require.NoError(t, err)
}

func seedPublished(t *testing.T, db *mongo.Database, obsID string, offerID bson.ObjectID, collectedAt, decidedAt time.Time, availability string, price int64) {
	t.Helper()
	_, err := db.Collection("offer_publications").InsertOne(t.Context(), bson.M{
		"_id": obsID, "offer_id": offerID, "collected_at": collectedAt, "decided_at": decidedAt, "decision": "published",
	})
	require.NoError(t, err)
	seedObservation(t, db, obsID, offerID, collectedAt, availability, price)
}

func seedHeld(t *testing.T, db *mongo.Database, obsID string, offerID bson.ObjectID, collectedAt, decidedAt time.Time) {
	t.Helper()
	_, err := db.Collection("offer_publications").InsertOne(t.Context(), bson.M{
		"_id": obsID, "offer_id": offerID, "collected_at": collectedAt, "decided_at": decidedAt, "decision": "held",
	})
	require.NoError(t, err)
}

func seedReview(t *testing.T, db *mongo.Database, obsID, status, effect string, decidedAt time.Time) {
	t.Helper()
	_, err := db.Collection("catalog_reviews").InsertOne(t.Context(), bson.M{
		"_id": bson.NewObjectID(), "observation_id": obsID, "status": status, "publication_effect": effect, "decided_at": decidedAt,
	})
	require.NoError(t, err)
}

func seedObservation(t *testing.T, db *mongo.Database, obsID string, offerID bson.ObjectID, collectedAt time.Time, availability string, price int64) {
	t.Helper()
	_, err := db.Collection("price_observations").InsertOne(t.Context(), bson.M{
		"_id": obsID, "offer_id": offerID, "collected_at": collectedAt, "availability": availability, "price_cents": price,
	})
	require.NoError(t, err)
}

func cleanupEligibility(db *mongo.Database, offerID bson.ObjectID) {
	ctx := context.Background()
	_, _ = db.Collection("catalog_offers").DeleteOne(ctx, bson.M{"_id": offerID})
	_, _ = db.Collection("offer_publications").DeleteMany(ctx, bson.M{"offer_id": offerID})
	_, _ = db.Collection("price_observations").DeleteMany(ctx, bson.M{"offer_id": offerID})
	_, _ = db.Collection("catalog_reviews").DeleteMany(ctx, bson.M{"observation_id": bson.M{"$regex": "^obs-.*" + offerID.Hex() + "$"}})
}

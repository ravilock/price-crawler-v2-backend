//go:build integration

package services

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/repositories"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// TestRetainedLifecycleRecovery runs the production recovery and worker code on
// the retained Sprint 5 database that db-lifecycle.sh prepares. It uses the
// upgraded application role through RETAINED_MONGO_URI and skips when unset.
// Both scan orders must create one event and one visible notification for the
// current approval, and a history-only approval must create no event (T094).
func TestRetainedLifecycleRecovery(t *testing.T) {
	uri := os.Getenv("RETAINED_MONGO_URI")
	if uri == "" {
		t.Skip("RETAINED_MONGO_URI is not set; run this test through db-lifecycle.sh")
	}
	client, err := mongo.Connect(options.Client().ApplyURI(uri).SetServerSelectionTimeout(5 * time.Second))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
	db := client.Database("price_crawler")

	product := retainedObjectID(t, "660000000000000000000099")
	approvalObservation := "88888888-8888-4888-8888-888888888888"
	publicationObservation := "66666666-6666-4666-8666-666666666666"
	decided := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	later := time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC)
	owner := bson.NewObjectID()

	// A history-only approval must never enter the event scan.
	historyOffer, historyObservation := bson.NewObjectID(), pipelineUUID(t)
	insertHistoryOnlyApproval(t, db, historyOffer, historyObservation, product, owner)
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = db.Collection("catalog_reviews").DeleteMany(bg, bson.M{"offer_id": historyOffer})
	})

	for _, scan := range []struct {
		name     string
		target   string
		expected time.Time
	}{
		{"approval repair first", approvalObservation, decided},
		{"publication scan first", publicationObservation, later},
	} {
		t.Run(scan.name, func(t *testing.T) {
			// Complete every event for the product, then arm only the target.
			resetAlertState(t, db, product, scan.target)
			deleteNotifications(t, db, product)
			ruleID, monitoringID := insertRetainedRule(t, db, product, owner, decided)
			t.Cleanup(func() {
				bg := context.Background()
				_, _ = db.Collection("alert_rules").DeleteMany(bg, bson.M{"_id": ruleID})
				_, _ = db.Collection("monitorings").DeleteMany(bg, bson.M{"_id": monitoringID})
			})

			recorder := recoveryEventRecorder{events: repositories.NewPublicationEventRepository(db), productID: product}
			reconciler := NewAlertReconciler(db, recorder)
			require.NoError(t, reconciler.ReconcileProduct(t.Context(), product))
			require.NoError(t, reconciler.ReconcileProduct(t.Context(), product))

			// The repaired or retained publication must use the decision time.
			var publication struct {
				Decision string `bson:"decision"`
			}
			require.NoError(t, db.Collection("offer_publications").FindOne(t.Context(), bson.M{"_id": scan.target}).Decode(&publication))
			require.Equal(t, "published", publication.Decision)

			var event models.PublicationEvent
			require.NoError(t, db.Collection("alert_publication_events").FindOne(t.Context(), bson.M{"_id": scan.target}).Decode(&event))
			require.Equal(t, scan.expected, event.VisibleAt)
			t.Logf("retained %s: visible_at=%s effective_at=%s publication=%s", scan.name, event.VisibleAt, event.EffectiveAt, publication.Decision)

			worker := NewAlertWorker(db, reconciler)
			require.NoError(t, worker.HandlePublication(t.Context(), scan.target))
			require.NoError(t, worker.HandlePublication(t.Context(), scan.target))

			eventCount, err := db.Collection("alert_publication_events").CountDocuments(t.Context(), bson.M{"_id": scan.target})
			require.NoError(t, err)
			require.EqualValues(t, 1, eventCount, "one canonical event per retained publication")

			count, err := db.Collection("alert_notifications").CountDocuments(t.Context(), bson.M{
				"rule_id": ruleID, "event_key": scan.target, "status": models.NotificationStatusVisible,
			})
			require.NoError(t, err)
			require.EqualValues(t, 1, count, "one visible notification per retained publication")
		})
	}

	t.Run("history only approval", func(t *testing.T) {
		resetAlertState(t, db, product, "")
		recorder := recoveryEventRecorder{events: repositories.NewPublicationEventRepository(db), productID: product}
		reconciler := NewAlertReconciler(db, recorder)
		require.NoError(t, reconciler.ReconcileProduct(t.Context(), product))
		count, err := db.Collection("alert_publication_events").CountDocuments(t.Context(), bson.M{"_id": historyObservation})
		require.NoError(t, err)
		require.Zero(t, count, "a history-only approval must create no event")
	})
}

// resetAlertState completes every event for the product, then arms only target.
// The application role can update events but not remove them (T094).
func resetAlertState(t *testing.T, db *mongo.Database, product bson.ObjectID, target string) {
	t.Helper()
	_, err := db.Collection("alert_publication_events").UpdateMany(t.Context(), bson.M{"product_id": product}, bson.M{"$set": bson.M{
		"status": models.PublicationEventStatusCompleted, "dispatch_state": models.PublicationDispatchSent,
	}})
	require.NoError(t, err)
	if target == "" {
		return
	}
	_, err = db.Collection("alert_publication_events").UpdateOne(t.Context(), bson.M{"_id": target},
		bson.M{"$set": bson.M{"status": models.PublicationEventStatusPending, "dispatch_state": models.PublicationDispatchPending},
			"$unset": bson.M{"claim_token": "", "lease_expires_at": "", "completed_at": ""}})
	require.NoError(t, err)
}

func deleteNotifications(t *testing.T, db *mongo.Database, product bson.ObjectID) {
	t.Helper()
	_, err := db.Collection("alert_notifications").DeleteMany(t.Context(), bson.M{"product_id": product})
	require.NoError(t, err)
}

// insertRetainedRule saves one active target rule and monitoring for the
// retained product. The period starts before the retained observations, so the
// recovery scan evaluates them.
func insertRetainedRule(t *testing.T, db *mongo.Database, product, owner bson.ObjectID, observed time.Time) (bson.ObjectID, bson.ObjectID) {
	t.Helper()
	monitoringID, ruleID := bson.NewObjectID(), bson.NewObjectID()
	period := observed.Add(-48 * time.Hour)
	target := int64(1000)
	_, err := db.Collection("monitorings").InsertOne(t.Context(), models.Record{
		ID: monitoringID, OwnerID: owner, ProductID: product, Active: true,
		PeriodStartedAt: &period, CreatedAt: period, UpdatedAt: period,
	})
	require.NoError(t, err)
	_, err = db.Collection("alert_rules").InsertOne(t.Context(), models.Rule{
		ID: ruleID, MonitoringID: monitoringID, OwnerID: owner, ProductID: product,
		Type: models.RuleTypeTargetPrice, TargetPriceCents: &target, Armed: true,
		MonitoringActive: true, PeriodStartedAt: period, CreatedAt: period, UpdatedAt: period,
	})
	require.NoError(t, err)
	return ruleID, monitoringID
}

// insertHistoryOnlyApproval saves a linked offer, a priced observation, and an
// approved history-only identity review for the retained product.
func insertHistoryOnlyApproval(t *testing.T, db *mongo.Database, offerID bson.ObjectID, observationID string, product, owner bson.ObjectID) {
	t.Helper()
	observed := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	_, err := db.Collection("catalog_offers").InsertOne(t.Context(), bson.M{
		"_id": offerID, "source_id": "upgrade-source", "normalized_url": "https://upgrade.test/history-" + offerID.Hex(),
		"active": true, "created_at": observed, "updated_at": observed,
		"link": bson.M{"product_id": product, "evidence_method": "gtin", "evidence_reference": "history",
			"actor_id": owner, "verified_at": observed, "gtin": "00012345600014"},
	})
	require.NoError(t, err)
	_, err = db.Collection("price_observations").InsertOne(t.Context(), bson.M{
		"_id": observationID, "offer_id": offerID, "collected_at": observed, "adapter_version": "test",
		"identity_evidence": bson.M{}, "stock_evidence": bson.M{}, "availability": "available",
		"price_cents": int64(1000), "payment_condition": "cash",
	})
	require.NoError(t, err)
	_, err = db.Collection("catalog_reviews").InsertOne(t.Context(), bson.M{
		"_id": pipelineUUID(t), "kind": "identity", "offer_id": offerID, "observation_id": observationID,
		"product_id": product, "status": "approved", "publication_effect": "history_only",
		"reason": "history only", "actor": owner.Hex(), "collected_at": observed, "created_at": observed,
		"decided_at": observed, "evidence_method": "gtin", "evidence_reference": "history",
		"observed": bson.M{"gtin": "00012345600014"},
	})
	require.NoError(t, err)
}

func retainedObjectID(t *testing.T, hex string) bson.ObjectID {
	t.Helper()
	id, err := bson.ObjectIDFromHex(hex)
	require.NoError(t, err)
	return id
}

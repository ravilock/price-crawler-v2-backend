//go:build integration

package services

import (
	"context"
	"crypto/rand"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	catalogmodels "github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/repositories"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestMonitoringPublicationPipeline(t *testing.T) {
	t.Run("recorder and worker", testPipelineRecorderAndWorker)
	app, admin := pipelineDatabases(t)
	ctx := t.Context()
	store := repositories.NewStore(app)
	evaluator := NewEvaluator(nil)
	delivery := NewDeliveryChannel(store)
	now := time.Now().UTC().Truncate(time.Millisecond).Add(-time.Hour)
	owner, product, monitoringID, offer := bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID()
	tiedOffer := bson.NewObjectID()
	t.Cleanup(func() {
		_, _ = admin.Collection("alert_publication_events").DeleteMany(context.Background(), bson.M{"product_id": product})
		for _, name := range []string{"alert_notifications", "alert_rules", "monitorings"} {
			_, _ = admin.Collection(name).DeleteMany(context.Background(), bson.M{"product_id": product})
		}
		for _, name := range []string{"offer_publications", "price_observations", "catalog_reviews"} {
			_, _ = admin.Collection(name).DeleteMany(context.Background(), bson.M{"offer_id": bson.M{"$in": bson.A{offer, tiedOffer}}})
		}
		_, _ = admin.Collection("catalog_offers").DeleteMany(context.Background(), bson.M{"_id": bson.M{"$in": bson.A{offer, tiedOffer}}})
	})
	_, err := admin.Collection("catalog_offers").InsertOne(ctx, bson.M{"_id": offer, "source_id": "pipeline-test", "normalized_url": "https://example.test/" + offer.Hex(), "active": true, "created_at": now, "updated_at": now, "link": bson.M{"product_id": product, "evidence_method": "brand_model", "evidence_reference": "pipeline-test", "actor_id": owner, "verified_at": now, "brand": "Test", "model": offer.Hex()}})
	require.NoError(t, err)
	_, err = admin.Collection("monitorings").InsertOne(ctx, models.Record{ID: monitoringID, OwnerID: owner, ProductID: product, Active: true, PeriodStartedAt: &now, CreatedAt: now, UpdatedAt: now})
	require.NoError(t, err)
	target := int64(90)
	rules := []models.Rule{
		{ID: bson.NewObjectID(), MonitoringID: monitoringID, OwnerID: owner, ProductID: product, Type: models.RuleTypeTargetPrice, TargetPriceCents: &target, Armed: true, MonitoringActive: true, PeriodStartedAt: now, CreatedAt: now, UpdatedAt: now},
		{ID: bson.NewObjectID(), MonitoringID: monitoringID, OwnerID: owner, ProductID: product, Type: models.RuleTypeAnyDrop, Armed: true, MonitoringActive: true, PeriodStartedAt: now, CreatedAt: now, UpdatedAt: now},
	}
	for _, rule := range rules {
		require.NoError(t, store.InsertRule(ctx, rule))
	}
	publish := func(at time.Time, price int64, decision, effect string) models.EventPoint {
		t.Helper()
		id := pipelineUUID(t)
		_, err := admin.Collection("price_observations").InsertOne(ctx, bson.M{"_id": id, "offer_id": offer, "collected_at": at, "adapter_version": "test", "identity_evidence": bson.M{}, "stock_evidence": bson.M{}, "availability": "available", "price_cents": price, "payment_condition": "cash"})
		require.NoError(t, err)
		_, err = admin.Collection("offer_publications").InsertOne(ctx, bson.M{"_id": id, "offer_id": offer, "collected_at": at, "decided_at": at, "decision": decision, "reason": "pipeline-test"})
		require.NoError(t, err)
		if effect != "" {
			_, err = admin.Collection("catalog_reviews").InsertOne(ctx, bson.M{"_id": pipelineUUID(t), "kind": "anomaly", "offer_id": offer, "observation_id": id, "status": "approved", "publication_effect": effect, "reason": "pipeline-test", "actor": "pipeline-test", "created_at": at, "decided_at": at})
			require.NoError(t, err)
		}
		return models.EventPoint{EffectiveAt: at, CollectedAt: at, ObservationID: id, OfferID: offer}
	}
	evaluate := func(point models.EventPoint) {
		t.Helper()
		set, err := store.EligiblePrices(ctx, product, point)
		require.NoError(t, err)
		for _, rule := range rules {
			current, err := store.GetRule(ctx, owner, monitoringID, rule.ID)
			require.NoError(t, err)
			if !EventIsNewer(current, point) {
				continue
			}
			result := evaluator.Evaluate(current, point, set, point.ObservationID, point.OfferID)
			require.NoError(t, delivery.Deliver(ctx, current, point, result))
		}
	}
	first := publish(now.Add(time.Minute), 100, "published", "")
	evaluate(first)
	_, err = admin.Collection("catalog_offers").InsertOne(ctx, bson.M{"_id": tiedOffer, "source_id": "pipeline-test", "normalized_url": "https://example.test/" + tiedOffer.Hex(), "active": true, "created_at": now, "updated_at": now, "link": bson.M{"product_id": product, "evidence_method": "brand_model", "evidence_reference": "pipeline-test", "actor_id": owner, "verified_at": now, "brand": "Test", "model": tiedOffer.Hex()}})
	require.NoError(t, err)
	publishTied := func(at time.Time, availability string, price int64) models.EventPoint {
		t.Helper()
		id := pipelineUUID(t)
		_, err := admin.Collection("price_observations").InsertOne(ctx, bson.M{"_id": id, "offer_id": tiedOffer, "collected_at": at, "adapter_version": "test", "identity_evidence": bson.M{}, "stock_evidence": bson.M{}, "availability": availability, "price_cents": price, "payment_condition": "cash"})
		require.NoError(t, err)
		_, err = admin.Collection("offer_publications").InsertOne(ctx, bson.M{"_id": id, "offer_id": tiedOffer, "collected_at": at, "decided_at": at, "decision": "published", "reason": "pipeline-test"})
		require.NoError(t, err)
		return models.EventPoint{EffectiveAt: at, CollectedAt: at, ObservationID: id, OfferID: tiedOffer}
	}
	publishTied(now.Add(90*time.Second), "available", 80)
	second := publish(now.Add(2*time.Minute), 80, "published", "")
	evaluate(second)
	evaluate(second)
	// A queued retry must not repeat either rule's notification.
	event := models.PublicationEvent{ID: second.ObservationID, OfferID: offer, ProductID: product, CollectedAt: second.CollectedAt, VisibleAt: second.EffectiveAt, EffectiveAt: second.EffectiveAt}
	require.NoError(t, repositories.NewPublicationEventRepository(app).Upsert(ctx, event, now))
	worker := NewAlertWorker(app, NewAlertReconciler(app))
	require.NoError(t, worker.HandlePublication(ctx, event.ID))
	require.NoError(t, worker.HandlePublication(ctx, event.ID))
	var completed models.PublicationEvent
	require.NoError(t, app.Collection("alert_publication_events").FindOne(ctx, bson.M{"_id": event.ID}).Decode(&completed))
	require.Equal(t, models.PublicationEventStatusCompleted, completed.Status)
	count, err := app.Collection("alert_notifications").CountDocuments(ctx, bson.M{"product_id": product, "status": "visible"})
	require.NoError(t, err)
	require.EqualValues(t, 2, count, "one publication must notify each satisfied rule once")
	var tied models.Notification
	require.NoError(t, app.Collection("alert_notifications").FindOne(ctx, bson.M{"rule_id": rules[0].ID, "event_key": second.ObservationID}).Decode(&tied))
	require.ElementsMatch(t, []bson.ObjectID{offer, tiedOffer}, tied.TiedOfferIDs)
	require.Equal(t, offer, tied.CauseOfferID)
	publishTied(now.Add(150*time.Second), "unavailable", 80)
	third := publish(now.Add(3*time.Minute), 120, "published", "")
	evaluate(third)
	current, err := store.GetRule(ctx, owner, monitoringID, rules[0].ID)
	require.NoError(t, err)
	require.True(t, current.Armed, "a higher price must re-arm the target rule")
	// A repaired history-only approval can retain a published decision.
	publish(now.Add(4*time.Minute), 10, "published", "history_only")
	held := publish(now.Add(270*time.Second), 70, "held", "")
	_, err = admin.Collection("catalog_reviews").InsertOne(ctx, bson.M{
		"_id": pipelineUUID(t), "kind": "identity", "offer_id": offer, "observation_id": held.ObservationID,
		"product_id": product, "status": "approved", "publication_effect": "none", "reason": "pipeline-test",
		"actor": "pipeline-test", "created_at": held.CollectedAt, "decided_at": now.Add(280 * time.Second),
		"evidence_method": "brand_model", "evidence_reference": "pipeline-test",
	})
	require.NoError(t, err)
	later := publishTied(now.Add(5*time.Minute), "available", 100)
	evaluate(later)
	count, err = app.Collection("alert_notifications").CountDocuments(ctx, bson.M{"product_id": product, "status": "visible"})
	require.NoError(t, err)
	require.EqualValues(t, 2, count, "a history-only price must not satisfy either rule")
	_, err = admin.Collection("catalog_reviews").InsertOne(ctx, bson.M{
		"_id": pipelineUUID(t), "kind": "anomaly", "offer_id": offer, "observation_id": held.ObservationID,
		"status": "approved", "publication_effect": "current", "reason": "pipeline-test", "actor": "pipeline-test",
		"created_at": held.CollectedAt, "decided_at": now.Add(6 * time.Minute),
	})
	require.NoError(t, err)
	approved := held
	approved.EffectiveAt = now.Add(6 * time.Minute)
	evaluate(approved)
	count, err = app.Collection("alert_notifications").CountDocuments(ctx, bson.M{"product_id": product, "status": "visible"})
	require.NoError(t, err)
	require.EqualValues(t, 3, count, "a current approval must notify the re-armed target rule")
}

// pipelinePublisher captures the messages that the worker receives.
type pipelinePublisher struct{ ids []string }

func (p *pipelinePublisher) Publish(_ context.Context, key, id string) error {
	if key != "publication.alert" {
		return fmt.Errorf("unexpected routing key: %s", key)
	}
	p.ids = append(p.ids, id)
	return nil
}

func testPipelineRecorderAndWorker(t *testing.T) {
	app, admin := pipelineDatabases(t)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Millisecond).Add(-time.Hour)
	owner, product, monitoringID, offer := bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID()
	t.Cleanup(func() {
		ctx := context.Background()
		for _, name := range []string{"alert_publication_events", "alert_notifications", "alert_rules", "monitorings"} {
			_, _ = admin.Collection(name).DeleteMany(ctx, bson.M{"product_id": product})
		}
		for _, name := range []string{"offer_publications", "price_observations", "catalog_reviews"} {
			_, _ = admin.Collection(name).DeleteMany(ctx, bson.M{"offer_id": offer})
		}
		_, _ = admin.Collection("catalog_offers").DeleteOne(ctx, bson.M{"_id": offer})
	})
	_, err := admin.Collection("catalog_offers").InsertOne(ctx, bson.M{"_id": offer, "source_id": "pipeline-test", "normalized_url": "https://example.test/" + offer.Hex(), "active": true, "created_at": now, "updated_at": now, "link": bson.M{"product_id": product, "evidence_method": "brand_model", "evidence_reference": "pipeline-test", "actor_id": owner, "verified_at": now, "brand": "Test", "model": offer.Hex()}})
	require.NoError(t, err)
	_, err = admin.Collection("monitorings").InsertOne(ctx, models.Record{ID: monitoringID, OwnerID: owner, ProductID: product, Active: true, PeriodStartedAt: &now, CreatedAt: now, UpdatedAt: now})
	require.NoError(t, err)
	target := int64(90)
	store := repositories.NewStore(app)
	for _, ruleType := range []models.RuleType{models.RuleTypeTargetPrice, models.RuleTypeAnyDrop} {
		rule := models.Rule{ID: bson.NewObjectID(), MonitoringID: monitoringID, OwnerID: owner, ProductID: product, Type: ruleType, Armed: true, MonitoringActive: true, PeriodStartedAt: now, CreatedAt: now, UpdatedAt: now}
		if ruleType == models.RuleTypeTargetPrice {
			rule.TargetPriceCents = &target
		}
		require.NoError(t, store.InsertRule(ctx, rule))
	}
	publisher := &pipelinePublisher{}
	recorder := NewPublicationEventRecorder(app, publisher)
	worker := NewAlertWorker(app, NewAlertReconciler(app, recorder))
	publish := func(at time.Time, price int64, decision string) catalogmodels.PublicationDecision {
		t.Helper()
		id := pipelineUUID(t)
		_, err := admin.Collection("price_observations").InsertOne(ctx, bson.M{"_id": id, "offer_id": offer, "collected_at": at, "adapter_version": "test", "identity_evidence": bson.M{}, "stock_evidence": bson.M{}, "availability": "available", "price_cents": price, "payment_condition": "cash"})
		require.NoError(t, err)
		record := catalogmodels.PublicationDecision{ID: id, OfferID: offer, CollectedAt: at, DecidedAt: at, Decision: decision, Reason: "pipeline-test"}
		_, err = admin.Collection("offer_publications").InsertOne(ctx, record)
		require.NoError(t, err)
		return record
	}
	deliver := func(decision catalogmodels.PublicationDecision) {
		t.Helper()
		before := len(publisher.ids)
		require.NoError(t, recorder.RecordPublication(ctx, decision))
		require.Contains(t, publisher.ids[before:], decision.ID)
		require.NoError(t, worker.HandlePublication(ctx, decision.ID))
	}
	first := publish(now.Add(time.Minute), 100, "published")
	deliver(first)
	second := publish(now.Add(2*time.Minute), 80, "published")
	third := publish(now.Add(3*time.Minute), 120, "published")
	// Reconciliation must restore the missing 80 event before it claims 120.
	before := len(publisher.ids)
	deliver(third)
	require.Contains(t, publisher.ids[before:], second.ID)
	require.NoError(t, worker.HandlePublication(ctx, second.ID))
	count, err := app.Collection("alert_notifications").CountDocuments(ctx, bson.M{"product_id": product, "event_key": second.ID, "status": "visible"})
	require.NoError(t, err)
	require.EqualValues(t, 2, count)
	held := publish(now.Add(4*time.Minute), 70, "held")
	approvedAt := now.Add(5 * time.Minute)
	_, err = admin.Collection("catalog_reviews").InsertOne(ctx, bson.M{"_id": pipelineUUID(t), "kind": "anomaly", "offer_id": offer, "observation_id": held.ID, "collected_at": held.CollectedAt, "status": "approved", "publication_effect": "current", "reason": "pipeline-test", "actor": "pipeline-test", "created_at": held.CollectedAt, "decided_at": approvedAt})
	require.NoError(t, err)
	held.DecidedAt = approvedAt
	held.Decision = "published"
	deliver(held)
	count, err = app.Collection("alert_notifications").CountDocuments(ctx, bson.M{"product_id": product, "event_key": held.ID, "status": "visible"})
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	var event models.PublicationEvent
	require.NoError(t, app.Collection("alert_publication_events").FindOne(ctx, bson.M{"_id": held.ID}).Decode(&event))
	require.Equal(t, approvedAt, event.VisibleAt)
	require.Equal(t, models.PublicationEventStatusCompleted, event.Status)
}

func pipelineUUID(t *testing.T) string {
	t.Helper()
	var b [16]byte
	_, err := rand.Read(b[:])
	require.NoError(t, err)
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func pipelineDatabases(t *testing.T) (*mongo.Database, *mongo.Database) {
	t.Helper()
	require.True(t, strings.HasPrefix(os.Getenv("COMPOSE_PROJECT_NAME"), "price-crawler-integration-"))
	uri, err := url.Parse(os.Getenv("INTEGRATION_TEST_MONGO_URI"))
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1", uri.Hostname())
	app, err := mongo.Connect(options.Client().ApplyURI(uri.String()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = app.Disconnect(context.Background()) })
	password, err := os.ReadFile(filepath.Join(os.Getenv("INTEGRATION_TEST_STACK_DIR"), ".secrets", "mongo-root-password"))
	require.NoError(t, err)
	admin, err := mongo.Connect(options.Client().ApplyURI("mongodb://" + uri.Host).SetAuth(options.Credential{AuthSource: "admin", Username: "local_admin", Password: strings.TrimSpace(string(password))}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Disconnect(context.Background()) })
	return app.Database("price_crawler"), admin.Database("price_crawler")
}

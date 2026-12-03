//go:build integration

package services

import (
	"context"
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

func TestMonitoringRecovery(t *testing.T) {
	db, admin := recoveryDatabases(t)
	for _, publicationExists := range []bool{false, true} {
		name := "approval repair before publication scan"
		if publicationExists {
			name = "publication already exists before approval repair"
		}
		t.Run(name, func(t *testing.T) {
			f := newRecoveryFixture(t, db, admin)
			floor := f.now.Add(-27 * time.Hour)
			collected := floor.Add(time.Hour)
			decided := collected.Add(time.Hour)
			f.monitoring.PeriodStartedAt = &floor
			f.monitoring.CreatedAt = floor
			f.rule.PeriodStartedAt = floor
			f.rule.CreatedAt = floor
			f.insert(t)
			offerID := f.notification.CauseOfferID
			observationID := pipelineUUID(t)
			t.Cleanup(func() {
				ctx := context.Background()
				_, _ = admin.Collection("catalog_offers").DeleteOne(ctx, bson.M{"_id": offerID})
				_, _ = admin.Collection("price_observations").DeleteOne(ctx, bson.M{"_id": observationID})
				_, _ = admin.Collection("offer_publications").DeleteOne(ctx, bson.M{"_id": observationID})
				_, _ = admin.Collection("catalog_reviews").DeleteMany(ctx, bson.M{"observation_id": observationID})
				_, _ = admin.Collection("alert_publication_events").DeleteOne(ctx, bson.M{"_id": observationID})
			})
			_, err := admin.Collection("catalog_offers").InsertOne(t.Context(), bson.M{"_id": offerID, "source_id": "recovery-test", "normalized_url": "https://example.test/" + offerID.Hex(), "active": true, "created_at": floor, "updated_at": floor, "link": bson.M{"product_id": f.rule.ProductID, "evidence_method": "brand_model", "evidence_reference": "recovery", "actor_id": f.rule.OwnerID, "verified_at": floor, "brand": "Test", "model": offerID.Hex()}})
			require.NoError(t, err)
			_, err = admin.Collection("price_observations").InsertOne(t.Context(), bson.M{"_id": observationID, "offer_id": offerID, "collected_at": collected, "adapter_version": "test", "identity_evidence": bson.M{}, "stock_evidence": bson.M{}, "availability": "available", "price_cents": int64(80), "payment_condition": "cash"})
			require.NoError(t, err)
			_, err = admin.Collection("catalog_reviews").InsertOne(t.Context(), bson.M{"_id": pipelineUUID(t), "kind": "identity", "offer_id": offerID, "observation_id": observationID, "product_id": f.rule.ProductID, "status": "approved", "publication_effect": "none", "reason": "recovery", "actor": "recovery", "created_at": collected, "collected_at": collected, "decided_at": collected.Add(time.Minute), "evidence_method": "brand_model", "evidence_reference": "recovery"})
			require.NoError(t, err)
			_, err = admin.Collection("catalog_reviews").InsertOne(t.Context(), bson.M{"_id": pipelineUUID(t), "kind": "anomaly", "offer_id": offerID, "observation_id": observationID, "status": "approved", "publication_effect": "current", "reason": "recovery", "actor": "recovery", "created_at": collected, "collected_at": collected, "decided_at": decided})
			require.NoError(t, err)
			if publicationExists {
				_, err = admin.Collection("offer_publications").InsertOne(t.Context(), bson.M{"_id": observationID, "offer_id": offerID, "collected_at": collected, "decided_at": decided, "decision": "published", "reason": "approved"})
				require.NoError(t, err)
			}
			recorder := recoveryEventRecorder{events: repositories.NewPublicationEventRepository(db), productID: f.rule.ProductID}
			reconciler := NewAlertReconciler(db, recorder)
			require.NoError(t, reconciler.ReconcileProduct(t.Context(), f.rule.ProductID))
			require.NoError(t, reconciler.ReconcileProduct(t.Context(), f.rule.ProductID))
			var event models.PublicationEvent
			require.NoError(t, db.Collection("alert_publication_events").FindOne(t.Context(), bson.M{"_id": observationID}).Decode(&event))
			require.Equal(t, decided, event.VisibleAt)
			worker := NewAlertWorker(db, reconciler)
			require.NoError(t, worker.HandlePublication(t.Context(), observationID))
			require.NoError(t, worker.HandlePublication(t.Context(), observationID))
			count, err := db.Collection("alert_notifications").CountDocuments(t.Context(), bson.M{"rule_id": f.rule.ID, "event_key": observationID, "status": "visible"})
			require.NoError(t, err)
			require.EqualValues(t, 1, count)
		})
	}
	for _, commitWon := range []bool{false, true} {
		name := "rule deletion wins before commit"
		if commitWon {
			name = "notification commit wins before rule deletion"
		}
		t.Run(name, func(t *testing.T) {
			f := newRecoveryFixture(t, db, admin)
			f.rule.DeletedAt = &f.now
			f.rule.MonitoringActive = false
			f.rule.PendingNotification = &models.PendingNotification{
				EventKey: f.notification.EventKey, NotificationID: f.notification.ID,
				RuleCommitted: commitWon, OccurredAt: f.now, BestPriceCents: f.notification.BestPriceCents,
				TargetPriceCents: f.notification.TargetPriceCents, CauseOfferID: f.notification.CauseOfferID,
				TiedOfferIDs: f.notification.TiedOfferIDs,
			}
			if commitWon {
				f.monitoring.CommittedNotificationIDs = []bson.ObjectID{f.notification.ID}
			}
			f.insert(t)
			reconciler := NewAlertReconciler(db)
			require.NoError(t, reconciler.Reconcile(t.Context()))
			require.NoError(t, reconciler.Reconcile(t.Context()))
			require.Nil(t, f.readRule(t).PendingNotification)
			count, err := db.Collection("alert_notifications").CountDocuments(t.Context(), bson.M{"_id": f.notification.ID})
			require.NoError(t, err)
			if commitWon {
				require.EqualValues(t, 1, count)
				var notification models.Notification
				require.NoError(t, db.Collection("alert_notifications").FindOne(t.Context(), bson.M{"_id": f.notification.ID}).Decode(&notification))
				require.Equal(t, models.NotificationStatusVisible, notification.Status)
			} else {
				require.Zero(t, count)
			}
		})
	}
	t.Run("visible notification after deactivation", func(t *testing.T) {
		f := newRecoveryFixture(t, db, admin)
		f.monitoring.Active = false
		f.monitoring.LifecycleVersion = 1
		f.notification.Status = models.NotificationStatusVisible
		f.rule.PendingNotification = &models.PendingNotification{
			EventKey: f.notification.EventKey, NotificationID: f.notification.ID,
			RuleCommitted: true, OccurredAt: f.now, BestPriceCents: f.notification.BestPriceCents,
			TargetPriceCents: f.notification.TargetPriceCents, CauseOfferID: f.notification.CauseOfferID,
			TiedOfferIDs: f.notification.TiedOfferIDs,
		}
		f.insert(t)
		reconciler := NewAlertReconciler(db)
		require.NoError(t, reconciler.Reconcile(t.Context()))
		require.NoError(t, reconciler.Reconcile(t.Context()))
		require.Nil(t, f.readRule(t).PendingNotification)
		var saved models.Notification
		require.NoError(t, db.Collection("alert_notifications").FindOne(t.Context(), bson.M{"_id": f.notification.ID}).Decode(&saved))
		require.Equal(t, models.NotificationStatusVisible, saved.Status)
	})

	for _, firstStopped := range []bool{false, true} {
		name := "monitoring deletion before first rule"
		if firstStopped {
			name = "monitoring deletion after first rule"
		}
		t.Run(name, func(t *testing.T) {
			f := newRecoveryFixture(t, db, admin)
			f.monitoring.Active = false
			f.monitoring.Deleting = true
			f.monitoring.LifecycleVersion = 1
			f.notification.Status = models.NotificationStatusVisible
			if firstStopped {
				f.rule.DeletedAt = &f.now
				f.rule.MonitoringActive = false
				f.rule.PendingAudits = []models.PendingAudit{{EventKey: repositories.RuleDeleteAuditEventKey(f.rule.ID), Action: models.AuditActionRuleDelete, ActorID: f.rule.OwnerID, EntityID: f.rule.ID, EntityType: models.AuditEntityAlertRule, Time: f.now}}
			}
			f.insert(t)
			second := f.rule
			second.ID = bson.NewObjectID()
			second.DeletedAt = nil
			second.MonitoringActive = true
			second.PendingAudits = nil
			f.ruleIDs = append(f.ruleIDs, second.ID)
			_, err := admin.Collection("alert_rules").InsertOne(t.Context(), second)
			require.NoError(t, err)
			reconciler := NewAlertReconciler(db)
			require.NoError(t, reconciler.Reconcile(t.Context()))
			require.NoError(t, reconciler.Reconcile(t.Context()))
			count, err := db.Collection("monitorings").CountDocuments(t.Context(), bson.M{"_id": f.monitoring.ID})
			require.NoError(t, err)
			require.Zero(t, count)
			for _, id := range f.ruleIDs {
				var rule models.Rule
				require.NoError(t, db.Collection("alert_rules").FindOne(t.Context(), bson.M{"_id": id}).Decode(&rule))
				require.NotNil(t, rule.DeletedAt)
				count, err = db.Collection("monitoring_audit").CountDocuments(t.Context(), bson.M{"event_key": repositories.RuleDeleteAuditEventKey(id)})
				require.NoError(t, err)
				require.EqualValues(t, 1, count)
			}
			count, err = db.Collection("alert_notifications").CountDocuments(t.Context(), bson.M{"_id": f.notification.ID, "status": models.NotificationStatusVisible})
			require.NoError(t, err)
			require.EqualValues(t, 1, count)
		})
	}

	t.Run("consecutive audit entries", func(t *testing.T) {
		f := newRecoveryFixture(t, db, admin)
		f.rule.PendingAudits = []models.PendingAudit{
			{EventKey: repositories.RuleCreateAuditEventKey(f.rule.ID), Action: models.AuditActionRuleCreate, ActorID: f.rule.OwnerID, EntityID: f.rule.ID, EntityType: models.AuditEntityAlertRule, Time: f.now},
			{EventKey: repositories.RuleDeleteAuditEventKey(f.rule.ID), Action: models.AuditActionRuleDelete, ActorID: f.rule.OwnerID, EntityID: f.rule.ID, EntityType: models.AuditEntityAlertRule, Time: f.now.Add(time.Second)},
		}
		f.rule.DeletedAt = &f.now
		f.rule.MonitoringActive = false
		f.insert(t)
		require.NoError(t, repositories.NewStore(db).FlushRulePendingAudits(t.Context(), f.rule.ID))
		require.NoError(t, repositories.NewStore(db).FlushRulePendingAudits(t.Context(), f.rule.ID))
		require.Empty(t, f.readRule(t).PendingAudits)
		for _, entry := range f.rule.PendingAudits {
			count, err := db.Collection("monitoring_audit").CountDocuments(t.Context(), bson.M{"event_key": entry.EventKey})
			require.NoError(t, err)
			require.Equal(t, int64(1), count)
		}
	})
}

type recoveryEventRecorder struct {
	events    *repositories.PublicationEventRepository
	productID bson.ObjectID
}

func (r recoveryEventRecorder) RecordPublication(ctx context.Context, decision catalogmodels.PublicationDecision) error {
	effective := decision.CollectedAt
	if decision.DecidedAt.After(effective) {
		effective = decision.DecidedAt
	}
	event := models.PublicationEvent{ID: decision.ID, OfferID: decision.OfferID, ProductID: r.productID, CollectedAt: decision.CollectedAt, VisibleAt: decision.DecidedAt, EffectiveAt: effective}
	return r.events.Upsert(ctx, event, time.Now().UTC().Truncate(time.Millisecond))
}

type recoveryFixture struct {
	db, admin    *mongo.Database
	now          time.Time
	monitoring   models.Record
	rule         models.Rule
	notification models.Notification
	ruleIDs      []bson.ObjectID
}

func newRecoveryFixture(t *testing.T, db, admin *mongo.Database) *recoveryFixture {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Millisecond)
	owner, product, monitoringID, ruleID := bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID()
	offer, notificationID := bson.NewObjectID(), bson.NewObjectID()
	target := int64(100)
	f := &recoveryFixture{db: db, admin: admin, now: now, ruleIDs: []bson.ObjectID{ruleID}}
	f.monitoring = models.Record{ID: monitoringID, OwnerID: owner, ProductID: product, Active: true, PeriodStartedAt: &now, CreatedAt: now, UpdatedAt: now}
	f.rule = models.Rule{ID: ruleID, MonitoringID: monitoringID, OwnerID: owner, ProductID: product, Type: models.RuleTypeTargetPrice, TargetPriceCents: &target, Armed: true, MonitoringActive: true, PeriodStartedAt: now, CreatedAt: now, UpdatedAt: now}
	f.notification = models.Notification{ID: notificationID, RuleID: ruleID, MonitoringID: monitoringID, OwnerID: owner, ProductID: product, RuleType: models.RuleTypeTargetPrice, EventKey: "recovery:" + ruleID.Hex(), Status: models.NotificationStatusStaging, CauseOfferID: offer, TiedOfferIDs: []bson.ObjectID{offer}, BestPriceCents: 80, TargetPriceCents: &target, OccurredAt: now, CreatedAt: now}
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = admin.Collection("monitorings").DeleteMany(ctx, bson.M{"_id": monitoringID})
		_, _ = admin.Collection("alert_rules").DeleteMany(ctx, bson.M{"monitoring_id": monitoringID})
		_, _ = admin.Collection("alert_notifications").DeleteMany(ctx, bson.M{"monitoring_id": monitoringID})
		_, _ = admin.Collection("monitoring_audit").DeleteMany(ctx, bson.M{"entity_id": bson.M{"$in": f.ruleIDs}})
	})
	return f
}
func (f *recoveryFixture) insert(t *testing.T) {
	t.Helper()
	for _, item := range []struct {
		collection string
		record     any
	}{{"monitorings", f.monitoring}, {"alert_rules", f.rule}, {"alert_notifications", f.notification}} {
		_, err := f.admin.Collection(item.collection).InsertOne(t.Context(), item.record)
		require.NoError(t, err)
	}
}
func (f *recoveryFixture) readRule(t *testing.T) models.Rule {
	t.Helper()
	var rule models.Rule
	require.NoError(t, f.db.Collection("alert_rules").FindOne(t.Context(), bson.M{"_id": f.rule.ID}).Decode(&rule))
	return rule
}
func recoveryDatabases(t *testing.T) (*mongo.Database, *mongo.Database) {
	t.Helper()
	if uri := os.Getenv("MONITORING_TEST_MONGO_URI"); uri != "" {
		client, err := mongo.Connect(options.Client().ApplyURI(uri).SetServerSelectionTimeout(3 * time.Second))
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
		db := client.Database("price_crawler_monitoring_test")
		_, err = db.Collection("monitoring_audit").Indexes().CreateOne(t.Context(), mongo.IndexModel{Keys: bson.D{{Key: "event_key", Value: 1}}, Options: options.Index().SetUnique(true)})
		require.NoError(t, err)
		return db, db
	}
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

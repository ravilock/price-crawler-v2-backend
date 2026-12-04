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
		_, err = db.Collection("monitoring_audit").Indexes().CreateOne(t.Context(), mongo.IndexModel{Keys: bson.D{{Key: "event_key", Value: 1}}, Options: options.Index().SetName("uq_monitoring_audit_event_key").SetUnique(true)})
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

// TestGroupAuditRecovery proves the worker flushes interrupted group and item
// audits before it removes the tombstones, and stays idempotent on a retry.
func TestGroupAuditRecovery(t *testing.T) {
	db, admin := recoveryDatabases(t)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Millisecond)
	owner := bson.NewObjectID()
	deletedGroupID, liveGroupID := bson.NewObjectID(), bson.NewObjectID()
	itemID := bson.NewObjectID()
	t.Cleanup(func() {
		_, _ = admin.Collection("interest_groups").DeleteMany(context.Background(), bson.M{"owner_id": owner})
		_, _ = admin.Collection("interest_group_items").DeleteMany(context.Background(), bson.M{"owner_id": owner})
		_, _ = admin.Collection("monitoring_audit").DeleteMany(context.Background(), bson.M{"actor_id": owner})
	})
	deletedGroup := models.Group{ID: deletedGroupID, OwnerID: owner, Name: "deleted", DeletedAt: &now, CreatedAt: now, UpdatedAt: now, PendingAudits: []models.PendingAudit{
		{EventKey: "group_create:" + deletedGroupID.Hex(), Action: models.AuditActionGroupCreate, ActorID: owner, EntityID: deletedGroupID, EntityType: models.AuditEntityInterestGroup, Time: now},
		{EventKey: "group_delete:" + deletedGroupID.Hex(), Action: models.AuditActionGroupDelete, ActorID: owner, EntityID: deletedGroupID, EntityType: models.AuditEntityInterestGroup, Time: now},
	}}
	liveGroup := models.Group{ID: liveGroupID, OwnerID: owner, Name: "renamed", CreatedAt: now, UpdatedAt: now, PendingAudits: []models.PendingAudit{
		{EventKey: "group_rename:" + liveGroupID.Hex(), Action: models.AuditActionGroupRename, ActorID: owner, EntityID: liveGroupID, EntityType: models.AuditEntityInterestGroup, Time: now},
	}}
	item := models.GroupItem{ID: itemID, GroupID: deletedGroupID, OwnerID: owner, ProductID: bson.NewObjectID(), CreatedAt: now, PendingAudits: []models.PendingAudit{
		{EventKey: "group_item_add:" + itemID.Hex(), Action: models.AuditActionGroupItemAdd, ActorID: owner, EntityID: itemID, EntityType: models.AuditEntityInterestGroupItem, Time: now},
	}}
	for _, doc := range []any{deletedGroup, liveGroup} {
		_, err := admin.Collection("interest_groups").InsertOne(ctx, doc)
		require.NoError(t, err)
	}
	_, err := admin.Collection("interest_group_items").InsertOne(ctx, item)
	require.NoError(t, err)

	reconciler := NewAlertReconciler(db)
	require.NoError(t, reconciler.Reconcile(ctx))
	require.NoError(t, reconciler.Reconcile(ctx))

	count, err := admin.Collection("interest_groups").CountDocuments(ctx, bson.M{"_id": deletedGroupID})
	require.NoError(t, err)
	require.Zero(t, count, "a deleted group leaves no tombstone after audit recovery")
	count, err = admin.Collection("interest_group_items").CountDocuments(ctx, bson.M{"_id": itemID})
	require.NoError(t, err)
	require.Zero(t, count, "a deleted item leaves no tombstone after audit recovery")
	var live models.Group
	require.NoError(t, admin.Collection("interest_groups").FindOne(ctx, bson.M{"_id": liveGroupID}).Decode(&live))
	require.Empty(t, live.PendingAudits)

	for _, entry := range append(deletedGroup.PendingAudits, append(liveGroup.PendingAudits, item.PendingAudits...)...) {
		count, err = admin.Collection("monitoring_audit").CountDocuments(ctx, bson.M{"event_key": entry.EventKey})
		require.NoError(t, err)
		require.EqualValues(t, 1, count, "one audit entry per recovered change")
	}
}

// TestWorkerSynchronizesReactivationBeforeEvaluation proves the worker brings a
// stale rule to the active monitoring lifecycle before it completes an event.
func TestWorkerSynchronizesReactivationBeforeEvaluation(t *testing.T) {
	db, admin := recoveryDatabases(t)
	ctx := t.Context()
	f := newRecoveryFixture(t, db, admin)
	f.monitoring.Active = true
	f.monitoring.LifecycleVersion = 2
	f.monitoring.PeriodStartedAt = &f.now
	f.rule.LifecycleVersion = 1
	f.rule.MonitoringActive = false
	f.rule.Armed = false
	f.rule.InitialEvalPending = false
	_, err := admin.Collection("monitorings").InsertOne(ctx, f.monitoring)
	require.NoError(t, err)
	_, err = admin.Collection("alert_rules").InsertOne(ctx, f.rule)
	require.NoError(t, err)
	offerID, observationID := bson.NewObjectID(), pipelineUUID(t)
	t.Cleanup(func() {
		_, _ = admin.Collection("catalog_offers").DeleteOne(context.Background(), bson.M{"_id": offerID})
		_, _ = admin.Collection("price_observations").DeleteOne(context.Background(), bson.M{"_id": observationID})
		_, _ = admin.Collection("offer_publications").DeleteOne(context.Background(), bson.M{"_id": observationID})
		_, _ = admin.Collection("alert_publication_events").DeleteOne(context.Background(), bson.M{"_id": observationID})
	})
	insertRecoveryOffer(t, admin, offerID, f.rule.ProductID, f.rule.OwnerID, f.now)
	published := f.now.Add(time.Minute)
	insertRecoveryObservation(t, admin, observationID, offerID, published.Add(-time.Minute), 80)
	insertRecoveryPublication(t, admin, observationID, offerID, published.Add(-time.Minute), published, "published", "")
	event := models.PublicationEvent{ID: observationID, OfferID: offerID, ProductID: f.rule.ProductID, CollectedAt: published.Add(-time.Minute), VisibleAt: published, EffectiveAt: published}
	require.NoError(t, repositories.NewPublicationEventRepository(db).Upsert(ctx, event, f.now))
	worker := NewAlertWorker(db, NewAlertReconciler(db))
	require.NoError(t, worker.HandlePublication(ctx, observationID))
	count, err := admin.Collection("alert_notifications").CountDocuments(ctx, bson.M{"rule_id": f.rule.ID, "status": models.NotificationStatusVisible})
	require.NoError(t, err)
	require.EqualValues(t, 1, count, "a publication during reactivation must evaluate the synchronized rule")
}

// TestWorkerSkipsObservationExpiredAtEffectiveTime proves a direct publication
// and an approval that arrive after the 24-hour window start no evaluation.
func TestWorkerSkipsObservationExpiredAtEffectiveTime(t *testing.T) {
	for _, kind := range []string{"direct publication", "current approval"} {
		t.Run(kind, func(t *testing.T) {
			db, admin := recoveryDatabases(t)
			ctx := t.Context()
			f := newRecoveryFixture(t, db, admin)
			f.monitoring.PeriodStartedAt = &f.now
			f.rule.PeriodStartedAt = f.now
			_, err := admin.Collection("monitorings").InsertOne(ctx, f.monitoring)
			require.NoError(t, err)
			_, err = admin.Collection("alert_rules").InsertOne(ctx, f.rule)
			require.NoError(t, err)
			offerID, observationID := bson.NewObjectID(), pipelineUUID(t)
			t.Cleanup(func() {
				_, _ = admin.Collection("catalog_offers").DeleteOne(context.Background(), bson.M{"_id": offerID})
				_, _ = admin.Collection("price_observations").DeleteOne(context.Background(), bson.M{"_id": observationID})
				_, _ = admin.Collection("offer_publications").DeleteOne(context.Background(), bson.M{"_id": observationID})
				_, _ = admin.Collection("catalog_reviews").DeleteMany(context.Background(), bson.M{"observation_id": observationID})
				_, _ = admin.Collection("alert_publication_events").DeleteOne(context.Background(), bson.M{"_id": observationID})
			})
			insertRecoveryOffer(t, admin, offerID, f.rule.ProductID, f.rule.OwnerID, f.now)
			collected := f.now.Add(-25 * time.Hour)
			insertRecoveryObservation(t, admin, observationID, offerID, collected, 80)
			decision, effect := "published", ""
			if kind == "current approval" {
				decision, effect = "held", "current"
			}
			insertRecoveryPublication(t, admin, observationID, offerID, collected, f.now, decision, effect)
			event := models.PublicationEvent{ID: observationID, OfferID: offerID, ProductID: f.rule.ProductID, CollectedAt: collected, VisibleAt: f.now, EffectiveAt: f.now}
			require.NoError(t, repositories.NewPublicationEventRepository(db).Upsert(ctx, event, f.now))
			worker := NewAlertWorker(db, NewAlertReconciler(db))
			require.NoError(t, worker.HandlePublication(ctx, observationID))
			count, err := admin.Collection("alert_notifications").CountDocuments(ctx, bson.M{"rule_id": f.rule.ID})
			require.NoError(t, err)
			require.Zero(t, count, "an observation expired at its effective time must not notify")
			var completed models.PublicationEvent
			require.NoError(t, admin.Collection("alert_publication_events").FindOne(ctx, bson.M{"_id": observationID}).Decode(&completed))
			require.Equal(t, models.PublicationEventStatusCompleted, completed.Status)
		})
	}
}

// TestWorkerAppliesPublicationAfterReactivation proves a reactivation that
// happens after the worker reads the old rule state still applies the
// publication. The worker syncs the rule to the newer lifecycle and sends one
// notification (T088, FR-020, FR-021).
func TestWorkerAppliesPublicationAfterReactivation(t *testing.T) {
	db, admin := recoveryDatabases(t)
	ctx := t.Context()
	f := newRecoveryFixture(t, db, admin)
	floor := f.now.Add(-2 * time.Hour)
	f.monitoring.PeriodStartedAt = &floor
	f.monitoring.CreatedAt = floor
	f.rule.PeriodStartedAt = floor
	f.rule.CreatedAt = floor
	_, err := admin.Collection("monitorings").InsertOne(ctx, f.monitoring)
	require.NoError(t, err)
	_, err = admin.Collection("alert_rules").InsertOne(ctx, f.rule)
	require.NoError(t, err)
	offerID, observationID := bson.NewObjectID(), pipelineUUID(t)
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = admin.Collection("catalog_offers").DeleteOne(bg, bson.M{"_id": offerID})
		_, _ = admin.Collection("price_observations").DeleteOne(bg, bson.M{"_id": observationID})
		_, _ = admin.Collection("offer_publications").DeleteOne(bg, bson.M{"_id": observationID})
		_, _ = admin.Collection("alert_publication_events").DeleteOne(bg, bson.M{"_id": observationID})
	})
	insertRecoveryOffer(t, admin, offerID, f.rule.ProductID, f.rule.OwnerID, floor)
	collected, decided := f.now, f.now
	insertRecoveryObservation(t, admin, observationID, offerID, collected, 80)
	insertRecoveryPublication(t, admin, observationID, offerID, collected, decided, "published", "")

	recorder := recoveryEventRecorder{events: repositories.NewPublicationEventRepository(db), productID: f.rule.ProductID}
	reconciler := NewAlertReconciler(db, recorder)
	require.NoError(t, reconciler.ReconcileProduct(ctx, f.rule.ProductID))

	// Reactivate after reconciliation: the monitoring moves to a new period and
	// a newer lifecycle, while the rule keeps the stale version. The event is at
	// or after the new period, so the reactivated rule must evaluate it.
	reactivated := f.now.Add(-time.Minute)
	_, err = admin.Collection("monitorings").UpdateOne(ctx, bson.M{"_id": f.monitoring.ID}, bson.M{"$set": bson.M{
		"active": true, "period_started_at": reactivated, "lifecycle_version": int64(2), "updated_at": reactivated,
	}})
	require.NoError(t, err)

	worker := NewAlertWorker(db, reconciler)
	require.NoError(t, worker.HandlePublication(ctx, observationID))
	count, err := admin.Collection("alert_notifications").CountDocuments(ctx, bson.M{"rule_id": f.rule.ID, "event_key": observationID, "status": models.NotificationStatusVisible})
	require.NoError(t, err)
	require.EqualValues(t, 1, count, "a publication during reactivation must apply to the synchronized rule")
}

// TestRecoverVisibleCommitIDWithoutPendingRule proves the reconcile pass drops a
// saved commit ID once its notification is visible and the rule has no pending
// entry, and keeps the visible record (T089, FR-008, T062).
func TestRecoverVisibleCommitIDWithoutPendingRule(t *testing.T) {
	db, admin := recoveryDatabases(t)
	f := newRecoveryFixture(t, db, admin)
	f.notification.Status = models.NotificationStatusVisible
	f.rule.PendingNotification = nil
	f.monitoring.CommittedNotificationIDs = []bson.ObjectID{f.notification.ID}
	f.insert(t)

	reconciler := NewAlertReconciler(db)
	require.NoError(t, reconciler.Reconcile(t.Context()))
	require.NoError(t, reconciler.Reconcile(t.Context()))

	var record models.Record
	require.NoError(t, db.Collection("monitorings").FindOne(t.Context(), bson.M{"_id": f.monitoring.ID}).Decode(&record))
	require.Empty(t, record.CommittedNotificationIDs, "a visible notification leaves no saved commit ID")
	var saved models.Notification
	require.NoError(t, db.Collection("alert_notifications").FindOne(t.Context(), bson.M{"_id": f.notification.ID}).Decode(&saved))
	require.Equal(t, models.NotificationStatusVisible, saved.Status, "the visible notification must remain")
}

// TestPublicationRecoveryUsesLaterOfCollectionAndDecision proves the recovery
// limit uses the later of collection time and decision time. A decision before
// the rule period with a collection inside the period still recovers (T090).
func TestPublicationRecoveryUsesLaterOfCollectionAndDecision(t *testing.T) {
	for _, kind := range []string{"direct publication", "current approval"} {
		t.Run(kind, func(t *testing.T) {
			db, admin := recoveryDatabases(t)
			ctx := t.Context()
			f := newRecoveryFixture(t, db, admin)
			floor := f.now.Add(-time.Hour)
			collected := f.now.Add(-30 * time.Minute)
			decided := f.now.Add(-2 * time.Hour)
			f.monitoring.PeriodStartedAt = &floor
			f.monitoring.CreatedAt = floor
			f.rule.PeriodStartedAt = floor
			f.rule.CreatedAt = floor
			_, err := admin.Collection("monitorings").InsertOne(ctx, f.monitoring)
			require.NoError(t, err)
			_, err = admin.Collection("alert_rules").InsertOne(ctx, f.rule)
			require.NoError(t, err)
			offerID, observationID := bson.NewObjectID(), pipelineUUID(t)
			t.Cleanup(func() {
				bg := context.Background()
				_, _ = admin.Collection("catalog_offers").DeleteOne(bg, bson.M{"_id": offerID})
				_, _ = admin.Collection("price_observations").DeleteOne(bg, bson.M{"_id": observationID})
				_, _ = admin.Collection("offer_publications").DeleteOne(bg, bson.M{"_id": observationID})
				_, _ = admin.Collection("catalog_reviews").DeleteMany(bg, bson.M{"observation_id": observationID})
				_, _ = admin.Collection("alert_publication_events").DeleteOne(bg, bson.M{"_id": observationID})
			})
			insertRecoveryOffer(t, admin, offerID, f.rule.ProductID, f.rule.OwnerID, floor)
			insertRecoveryObservation(t, admin, observationID, offerID, collected, 80)
			decision, effect := "published", ""
			if kind == "current approval" {
				decision, effect = "held", "current"
			}
			insertRecoveryPublication(t, admin, observationID, offerID, collected, decided, decision, effect)

			recorder := recoveryEventRecorder{events: repositories.NewPublicationEventRepository(db), productID: f.rule.ProductID}
			reconciler := NewAlertReconciler(db, recorder)
			require.NoError(t, reconciler.ReconcileProduct(ctx, f.rule.ProductID))
			require.NoError(t, reconciler.ReconcileProduct(ctx, f.rule.ProductID))
			var event models.PublicationEvent
			require.NoError(t, db.Collection("alert_publication_events").FindOne(ctx, bson.M{"_id": observationID}).Decode(&event))
			require.Equal(t, collected, event.EffectiveAt, "effective time is the later of collection and decision")

			worker := NewAlertWorker(db, reconciler)
			require.NoError(t, worker.HandlePublication(ctx, observationID))
			require.NoError(t, worker.HandlePublication(ctx, observationID))
			count, err := admin.Collection("alert_notifications").CountDocuments(ctx, bson.M{"rule_id": f.rule.ID, "event_key": observationID, "status": models.NotificationStatusVisible})
			require.NoError(t, err)
			require.EqualValues(t, 1, count)
		})
	}
}

// TestRecoverIdentityApprovalLink proves recovery repairs the offer link and the
// publication for a current identity approval that stopped before it saved the
// link, then delivers one notification (T091, FR-019).
func TestRecoverIdentityApprovalLink(t *testing.T) {
	db, admin := recoveryDatabases(t)
	ctx := t.Context()
	f := newRecoveryFixture(t, db, admin)
	floor := f.now.Add(-2 * time.Hour)
	collected := f.now.Add(-time.Hour)
	decided := f.now.Add(-30 * time.Minute)
	f.monitoring.PeriodStartedAt = &floor
	f.monitoring.CreatedAt = floor
	f.rule.PeriodStartedAt = floor
	f.rule.CreatedAt = floor
	_, err := admin.Collection("monitorings").InsertOne(ctx, f.monitoring)
	require.NoError(t, err)
	_, err = admin.Collection("alert_rules").InsertOne(ctx, f.rule)
	require.NoError(t, err)
	offerID, observationID := bson.NewObjectID(), pipelineUUID(t)
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = admin.Collection("catalog_offers").DeleteOne(bg, bson.M{"_id": offerID})
		_, _ = admin.Collection("price_observations").DeleteOne(bg, bson.M{"_id": observationID})
		_, _ = admin.Collection("offer_publications").DeleteOne(bg, bson.M{"_id": observationID})
		_, _ = admin.Collection("catalog_reviews").DeleteMany(bg, bson.M{"observation_id": observationID})
		_, _ = admin.Collection("alert_publication_events").DeleteOne(bg, bson.M{"_id": observationID})
	})
	// The offer has no link yet because the service stopped before it saved it.
	_, err = admin.Collection("catalog_offers").InsertOne(ctx, bson.M{
		"_id": offerID, "source_id": "recovery-test", "normalized_url": "https://example.test/" + offerID.Hex(),
		"active": true, "created_at": floor, "updated_at": floor,
	})
	require.NoError(t, err)
	insertRecoveryObservation(t, admin, observationID, offerID, collected, 80)
	_, err = admin.Collection("catalog_reviews").InsertOne(ctx, bson.M{
		"_id": pipelineUUID(t), "kind": "identity", "offer_id": offerID, "observation_id": observationID,
		"product_id": f.rule.ProductID, "status": "approved", "publication_effect": "current",
		"reason": "recovery", "actor": f.rule.OwnerID.Hex(), "collected_at": collected, "created_at": collected,
		"decided_at": decided, "evidence_method": "brand_model", "evidence_reference": "recovery",
		"observed": bson.M{"brand": "Test", "model": "Model"},
	})
	require.NoError(t, err)

	recorder := recoveryEventRecorder{events: repositories.NewPublicationEventRepository(db), productID: f.rule.ProductID}
	reconciler := NewAlertReconciler(db, recorder)
	require.NoError(t, reconciler.ReconcileProduct(ctx, f.rule.ProductID))
	require.NoError(t, reconciler.ReconcileProduct(ctx, f.rule.ProductID))

	var offer struct {
		Link *struct {
			ProductID      bson.ObjectID `bson:"product_id"`
			EvidenceMethod string        `bson:"evidence_method"`
		} `bson:"link"`
	}
	require.NoError(t, admin.Collection("catalog_offers").FindOne(ctx, bson.M{"_id": offerID}).Decode(&offer))
	require.NotNil(t, offer.Link, "recovery must save the offer link")
	require.Equal(t, f.rule.ProductID, offer.Link.ProductID)
	require.Equal(t, "brand_model", offer.Link.EvidenceMethod)

	worker := NewAlertWorker(db, reconciler)
	require.NoError(t, worker.HandlePublication(ctx, observationID))
	require.NoError(t, worker.HandlePublication(ctx, observationID))
	count, err := admin.Collection("alert_notifications").CountDocuments(ctx, bson.M{"rule_id": f.rule.ID, "event_key": observationID, "status": models.NotificationStatusVisible})
	require.NoError(t, err)
	require.EqualValues(t, 1, count, "recovery must deliver one notification for the repaired approval")
}

func insertRecoveryOffer(t *testing.T, db *mongo.Database, offerID, productID, owner bson.ObjectID, now time.Time) {
	t.Helper()
	_, err := db.Collection("catalog_offers").InsertOne(t.Context(), bson.M{"_id": offerID, "source_id": "recovery-test", "normalized_url": "https://example.test/" + offerID.Hex(), "active": true, "created_at": now, "updated_at": now, "link": bson.M{"product_id": productID, "evidence_method": "brand_model", "evidence_reference": "recovery", "actor_id": owner, "verified_at": now, "brand": "Test", "model": offerID.Hex()}})
	require.NoError(t, err)
}

func insertRecoveryObservation(t *testing.T, db *mongo.Database, observationID string, offerID bson.ObjectID, collected time.Time, price int64) {
	t.Helper()
	_, err := db.Collection("price_observations").InsertOne(t.Context(), bson.M{"_id": observationID, "offer_id": offerID, "collected_at": collected, "adapter_version": "test", "identity_evidence": bson.M{}, "stock_evidence": bson.M{}, "availability": "available", "price_cents": price, "payment_condition": "cash"})
	require.NoError(t, err)
}

func insertRecoveryPublication(t *testing.T, db *mongo.Database, observationID string, offerID bson.ObjectID, collected, decided time.Time, decision, effect string) {
	t.Helper()
	_, err := db.Collection("offer_publications").InsertOne(t.Context(), bson.M{"_id": observationID, "offer_id": offerID, "collected_at": collected, "decided_at": decided, "decision": decision, "reason": "recovery"})
	require.NoError(t, err)
	if effect != "" {
		_, err = db.Collection("catalog_reviews").InsertOne(t.Context(), bson.M{"_id": pipelineUUID(t), "kind": "anomaly", "offer_id": offerID, "observation_id": observationID, "status": "approved", "publication_effect": effect, "reason": "recovery", "actor": "recovery", "created_at": collected, "collected_at": collected, "decided_at": decided})
		require.NoError(t, err)
	}
}

// TestMonitoringRetainedSprint5Recovery uses the upgraded application role on a
// Sprint 5-shaped database. Both scan orders must create one canonical event and
// one notification without changing the insert-only publication record.
func TestMonitoringRetainedSprint5Recovery(t *testing.T) {
	for _, publicationExists := range []bool{false, true} {
		name := "approval repair first"
		if publicationExists {
			name = "publication scan first"
		}
		t.Run(name, func(t *testing.T) {
			db, admin := recoveryDatabases(t)
			ctx := t.Context()
			now := time.Now().UTC().Truncate(time.Millisecond)
			owner, product := bson.NewObjectID(), bson.NewObjectID()
			monitoringID, ruleID := bson.NewObjectID(), bson.NewObjectID()
			offerID, observationID := bson.NewObjectID(), pipelineUUID(t)
			target := int64(100)
			t.Cleanup(func() {
				bg := context.Background()
				_, _ = admin.Collection("catalog_offers").DeleteOne(bg, bson.M{"_id": offerID})
				_, _ = admin.Collection("price_observations").DeleteOne(bg, bson.M{"_id": observationID})
				_, _ = admin.Collection("offer_publications").DeleteOne(bg, bson.M{"_id": observationID})
				_, _ = admin.Collection("catalog_reviews").DeleteMany(bg, bson.M{"observation_id": observationID})
				_, _ = admin.Collection("alert_publication_events").DeleteOne(bg, bson.M{"_id": observationID})
				_, _ = admin.Collection("alert_notifications").DeleteMany(bg, bson.M{"rule_id": ruleID})
				_, _ = admin.Collection("alert_rules").DeleteOne(bg, bson.M{"_id": ruleID})
				_, _ = admin.Collection("monitorings").DeleteOne(bg, bson.M{"_id": monitoringID})
			})
			// Sprint 5 stored no lifecycle fields. The additive Sprint 6 upgrade
			// must keep this record readable after the role upgrade.
			_, err := db.Collection("monitorings").InsertOne(ctx, bson.M{
				"_id": monitoringID, "owner_id": owner, "product_id": product,
				"active": true, "created_at": now, "updated_at": now,
			})
			require.NoError(t, err)
			collected, decided := now.Add(-time.Hour), now.Add(-30*time.Minute)
			floor := collected.Add(-time.Hour)
			_, err = db.Collection("alert_rules").InsertOne(ctx, models.Rule{
				ID: ruleID, MonitoringID: monitoringID, OwnerID: owner, ProductID: product,
				Type: models.RuleTypeTargetPrice, TargetPriceCents: &target, Armed: true,
				MonitoringActive: true, PeriodStartedAt: floor, CreatedAt: floor, UpdatedAt: now,
			})
			require.NoError(t, err)
			insertRecoveryOffer(t, db, offerID, product, owner, now)
			insertRecoveryObservation(t, db, observationID, offerID, collected, 80)
			_, err = db.Collection("catalog_reviews").InsertOne(ctx, bson.M{
				"_id": pipelineUUID(t), "kind": "anomaly", "offer_id": offerID,
				"observation_id": observationID, "status": "approved", "publication_effect": "current",
				"reason": "retained sprint 5", "actor": "retained", "created_at": collected,
				"collected_at": collected, "decided_at": decided,
			})
			require.NoError(t, err)
			if publicationExists {
				_, err = db.Collection("offer_publications").InsertOne(ctx, bson.M{
					"_id": observationID, "offer_id": offerID, "collected_at": collected,
					"decided_at": decided, "decision": "published", "reason": "approved",
				})
				require.NoError(t, err)
			}
			recorder := recoveryEventRecorder{events: repositories.NewPublicationEventRepository(db), productID: product}
			reconciler := NewAlertReconciler(db, recorder)
			require.NoError(t, reconciler.ReconcileProduct(ctx, product))
			require.NoError(t, reconciler.ReconcileProduct(ctx, product))
			count, err := db.Collection("offer_publications").CountDocuments(ctx, bson.M{"_id": observationID})
			require.NoError(t, err)
			require.EqualValues(t, 1, count, "offer_publications stays insert-only")
			var event models.PublicationEvent
			require.NoError(t, db.Collection("alert_publication_events").FindOne(ctx, bson.M{"_id": observationID}).Decode(&event))
			require.Equal(t, decided, event.VisibleAt)
			worker := NewAlertWorker(db, reconciler)
			require.NoError(t, worker.HandlePublication(ctx, observationID))
			require.NoError(t, worker.HandlePublication(ctx, observationID))
			count, err = db.Collection("alert_notifications").CountDocuments(ctx, bson.M{"rule_id": ruleID, "event_key": observationID, "status": models.NotificationStatusVisible})
			require.NoError(t, err)
			require.EqualValues(t, 1, count)
		})
	}
}

// TestOrphanedGroupItemRecovery proves the worker saves the pending audit of a
// live item whose group is gone, then removes the item.
func TestOrphanedGroupItemRecovery(t *testing.T) {
	db, admin := recoveryDatabases(t)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Millisecond)
	owner, missingGroupID, itemID := bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID()
	t.Cleanup(func() {
		_, _ = admin.Collection("interest_group_items").DeleteMany(context.Background(), bson.M{"owner_id": owner})
		_, _ = admin.Collection("monitoring_audit").DeleteMany(context.Background(), bson.M{"actor_id": owner})
	})
	item := models.GroupItem{ID: itemID, GroupID: missingGroupID, OwnerID: owner, ProductID: bson.NewObjectID(), CreatedAt: now, PendingAudits: []models.PendingAudit{
		{EventKey: "group_item_add:" + itemID.Hex(), Action: models.AuditActionGroupItemAdd, ActorID: owner, EntityID: itemID, EntityType: models.AuditEntityInterestGroupItem, Time: now},
	}}
	_, err := admin.Collection("interest_group_items").InsertOne(ctx, item)
	require.NoError(t, err)

	reconciler := NewAlertReconciler(db)
	require.NoError(t, reconciler.Reconcile(ctx))
	require.NoError(t, reconciler.Reconcile(ctx))

	count, err := admin.Collection("interest_group_items").CountDocuments(ctx, bson.M{"_id": itemID})
	require.NoError(t, err)
	require.Zero(t, count, "an item without a live group leaves no live record")
	count, err = admin.Collection("monitoring_audit").CountDocuments(ctx, bson.M{"event_key": item.PendingAudits[0].EventKey})
	require.NoError(t, err)
	require.EqualValues(t, 1, count, "the item add audit is preserved")
}

// TestStagingNotificationWithoutPendingRule proves the worker removes a staging
// record whose rule lost its pending entry, and keeps a committed one visible.
func TestStagingNotificationWithoutPendingRule(t *testing.T) {
	for _, committed := range []bool{false, true} {
		name := "staging record without a pending entry is removed"
		if committed {
			name = "committed staging record becomes visible"
		}
		t.Run(name, func(t *testing.T) {
			db, admin := recoveryDatabases(t)
			f := newRecoveryFixture(t, db, admin)
			if committed {
				f.monitoring.CommittedNotificationIDs = []bson.ObjectID{f.notification.ID}
			}
			f.insert(t)
			reconciler := NewAlertReconciler(db)
			require.NoError(t, reconciler.Reconcile(t.Context()))
			require.NoError(t, reconciler.Reconcile(t.Context()))
			count, err := db.Collection("alert_notifications").CountDocuments(t.Context(), bson.M{"_id": f.notification.ID})
			require.NoError(t, err)
			if !committed {
				require.Zero(t, count, "an uncommitted orphan staging record is removed")
				return
			}
			require.EqualValues(t, 1, count)
			var saved models.Notification
			require.NoError(t, db.Collection("alert_notifications").FindOne(t.Context(), bson.M{"_id": f.notification.ID}).Decode(&saved))
			require.Equal(t, models.NotificationStatusVisible, saved.Status)
			var record models.Record
			require.NoError(t, db.Collection("monitorings").FindOne(t.Context(), bson.M{"_id": f.monitoring.ID}).Decode(&record))
			require.Empty(t, record.CommittedNotificationIDs, "the commit ID is removed after visibility")
		})
	}
}

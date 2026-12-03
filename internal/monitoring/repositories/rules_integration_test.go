//go:build integration

package repositories

import (
	"context"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// TestApplyRuleEvaluationCommitsFirstEvaluation proves that a new rule, whose
// last_event_id field MongoDB omits, still matches the first evaluation fence.
func TestApplyRuleEvaluationCommitsFirstEvaluation(t *testing.T) {
	t.Parallel()
	db, _ := monitoringTestDatabases(t)
	store := NewStore(db)
	ruleID := bson.NewObjectID()
	now := time.Now().UTC().Truncate(time.Millisecond)
	t.Cleanup(func() { cleanupRule(db, ruleID) })

	seedRule(t, store, ruleID, now)
	stored := readRule(t, db, ruleID)
	require.Empty(t, stored.LastEventID)

	point := models.EventPoint{EffectiveAt: now, CollectedAt: now, ObservationID: "obs-1"}
	evaluation := models.RuleEvaluation{
		Armed: true, InitialEvalPending: false,
		LastEffectiveAt: point.EffectiveAt, LastCollectedAt: point.CollectedAt, LastEventID: point.ObservationID,
	}
	matched, err := store.ApplyRuleEvaluation(t.Context(), stored, evaluation)
	require.NoError(t, err)
	require.True(t, matched, "a new rule must complete its first evaluation")

	after := readRule(t, db, ruleID)
	require.Equal(t, "obs-1", after.LastEventID)
}

// TestSyncRuleLifecycleIgnoresOlderVersion proves that a delayed repair cannot
// overwrite a newer lifecycle state. A newer reactivation resets rule state.
func TestSyncRuleLifecycleIgnoresOlderVersion(t *testing.T) {
	t.Parallel()
	db, _ := monitoringTestDatabases(t)
	store := NewStore(db)
	ruleID := bson.NewObjectID()
	now := time.Now().UTC().Truncate(time.Millisecond)
	t.Cleanup(func() { cleanupRule(db, ruleID) })

	seedRuleVersion(t, store, ruleID, now, false, 2, false)

	require.NoError(t, store.SyncRuleLifecycle(t.Context(), ruleID, true, 1, &now, now))
	stale := readRule(t, db, ruleID)
	require.Equal(t, int64(2), stale.LifecycleVersion)
	require.False(t, stale.MonitoringActive)

	period := now.Add(time.Minute)
	require.NoError(t, store.SyncRuleLifecycle(t.Context(), ruleID, true, 3, &period, now))
	healed := readRule(t, db, ruleID)
	require.Equal(t, int64(3), healed.LifecycleVersion)
	require.True(t, healed.MonitoringActive)
	require.Equal(t, period, healed.PeriodStartedAt)
}

// TestRepairRuleLifecycleIgnoresOlderVersion proves that a delayed repair cannot
// overwrite a newer lifecycle state and clears only the matching pending entry.
func TestRepairRuleLifecycleIgnoresOlderVersion(t *testing.T) {
	t.Parallel()
	db, _ := monitoringTestDatabases(t)
	store := NewStore(db)
	ruleID := bson.NewObjectID()
	now := time.Now().UTC().Truncate(time.Millisecond)
	eventKey := "rule_create:" + ruleID.Hex()
	notificationID := bson.NewObjectID()
	t.Cleanup(func() { cleanupRule(db, ruleID) })

	rule := seedRuleVersion(t, store, ruleID, now, true, 3, true)
	rule.PendingNotification = validPendingNotification(eventKey, notificationID, 1, now)
	_, err := db.Collection("alert_rules").ReplaceOne(t.Context(), bson.M{"_id": ruleID}, rule)
	require.NoError(t, err)

	// An older repair must not overwrite the newer lifecycle state, but it must
	// still clear the matching pending notification so later evaluations proceed.
	require.NoError(t, store.RepairRuleLifecycle(t.Context(), ruleID, notificationID, eventKey, false, 1, nil, now))
	stale := readRule(t, db, ruleID)
	require.Equal(t, int64(3), stale.LifecycleVersion)
	require.True(t, stale.MonitoringActive)
	require.Nil(t, stale.PendingNotification)

	// A same-version repair also clears the pending entry.
	rule.PendingNotification = validPendingNotification(eventKey, notificationID, 3, now)
	_, err = db.Collection("alert_rules").ReplaceOne(t.Context(), bson.M{"_id": ruleID}, rule)
	require.NoError(t, err)
	require.NoError(t, store.RepairRuleLifecycle(t.Context(), ruleID, notificationID, eventKey, true, 3, &now, now))
	same := readRule(t, db, ruleID)
	require.Equal(t, int64(3), same.LifecycleVersion)
	require.True(t, same.MonitoringActive)
	require.Nil(t, same.PendingNotification)

	// A newer repair clears the matching pending notification too.
	rule.PendingNotification = validPendingNotification(eventKey, notificationID, 3, now)
	_, err = db.Collection("alert_rules").ReplaceOne(t.Context(), bson.M{"_id": ruleID}, rule)
	require.NoError(t, err)
	require.NoError(t, store.RepairRuleLifecycle(t.Context(), ruleID, notificationID, eventKey, false, 4, nil, now))
	repaired := readRule(t, db, ruleID)
	require.Equal(t, int64(4), repaired.LifecycleVersion)
	require.False(t, repaired.MonitoringActive)
	require.Nil(t, repaired.PendingNotification)
}

// TestAddCommittedNotificationTreatsAbsentVersionAsZero proves that an older
// monitoring record with no lifecycle_version field still accepts a commit
// proof at version 0.
func TestAddCommittedNotificationTreatsAbsentVersionAsZero(t *testing.T) {
	t.Parallel()
	db, _ := monitoringTestDatabases(t)
	store := NewStore(db)
	monitoringID := bson.NewObjectID()
	notificationID := bson.NewObjectID()
	t.Cleanup(func() { cleanupMonitoring(db, monitoringID) })

	_, err := db.Collection("monitorings").InsertOne(t.Context(), bson.M{
		"_id": monitoringID, "owner_id": bson.NewObjectID(), "product_id": bson.NewObjectID(),
		"active": true, "created_at": time.Now().UTC(), "updated_at": time.Now().UTC(),
	})
	require.NoError(t, err)

	added, err := store.AddCommittedNotification(t.Context(), monitoringID, 0, notificationID)
	require.NoError(t, err)
	require.True(t, added, "an absent lifecycle_version must behave as 0")

	var record struct {
		CommittedNotificationIDs []bson.ObjectID `bson:"committed_notification_ids"`
	}
	require.NoError(t, db.Collection("monitorings").FindOne(t.Context(), bson.M{"_id": monitoringID}).Decode(&record))
	require.Contains(t, record.CommittedNotificationIDs, notificationID)
}

// TestFlushRulePendingAuditsRecovers proves that a repeated flush after an
// interrupted attempt records one audit entry and clears the pending entry.
func TestFlushRulePendingAuditsRecovers(t *testing.T) {
	t.Parallel()
	db, _ := monitoringTestDatabases(t)
	store := NewStore(db)
	ruleID := bson.NewObjectID()
	now := time.Now().UTC().Truncate(time.Millisecond)
	eventKey := "rule_create:" + ruleID.Hex()
	t.Cleanup(func() {
		cleanupRule(db, ruleID)
		_, _ = db.Collection("monitoring_audit").DeleteMany(context.Background(), bson.M{"event_key": eventKey})
	})

	rule := seedRuleVersion(t, store, ruleID, now, true, 0, true)
	rule.PendingAudits = []models.PendingAudit{{
		EventKey: eventKey, Action: models.AuditActionRuleCreate, ActorID: rule.OwnerID,
		EntityID: ruleID, EntityType: models.AuditEntityAlertRule, Time: now,
	}}
	_, err := db.Collection("alert_rules").ReplaceOne(t.Context(), bson.M{"_id": ruleID}, rule)
	require.NoError(t, err)
	// Simulate an interrupt after the audit record was saved but before the pull.
	require.NoError(t, store.audits.Record(t.Context(), auditRecord(bson.NewObjectID(), eventKey, now)))

	require.NoError(t, store.FlushRulePendingAudits(t.Context(), ruleID))
	require.NoError(t, store.FlushRulePendingAudits(t.Context(), ruleID))

	count, err := db.Collection("monitoring_audit").CountDocuments(t.Context(), bson.M{"event_key": eventKey})
	require.NoError(t, err)
	require.Equal(t, int64(1), count)
	require.Empty(t, readRule(t, db, ruleID).PendingAudits)
}

// TestResetRulesReactivatedClampsPeriodToCreation proves that a reactivation
// cannot move a rule period before the rule's created_at.
func TestResetRulesReactivatedClampsPeriodToCreation(t *testing.T) {
	t.Parallel()
	db, _ := monitoringTestDatabases(t)
	store := NewStore(db)
	ruleID := bson.NewObjectID()
	now := time.Now().UTC().Truncate(time.Millisecond)
	t.Cleanup(func() { cleanupRule(db, ruleID) })

	rule := seedRule(t, store, ruleID, now)

	require.NoError(t, store.ResetRulesReactivated(t.Context(), rule.MonitoringID, 1, now.Add(-time.Minute), now))
	require.Equal(t, rule.CreatedAt, readRule(t, db, ruleID).PeriodStartedAt)
}

// TestSyncRuleLifecycleClampsPeriodToCreation proves that healing a rule cannot
// move its period before created_at, but a later reactivation still applies.
func TestSyncRuleLifecycleClampsPeriodToCreation(t *testing.T) {
	t.Parallel()
	db, _ := monitoringTestDatabases(t)
	store := NewStore(db)
	ruleID := bson.NewObjectID()
	now := time.Now().UTC().Truncate(time.Millisecond)
	t.Cleanup(func() { cleanupRule(db, ruleID) })

	seedRule(t, store, ruleID, now)

	earlier := now.Add(-time.Minute)
	require.NoError(t, store.SyncRuleLifecycle(t.Context(), ruleID, true, 1, &earlier, now))
	require.Equal(t, now, readRule(t, db, ruleID).PeriodStartedAt)

	later := now.Add(time.Minute)
	require.NoError(t, store.SyncRuleLifecycle(t.Context(), ruleID, true, 2, &later, now))
	require.Equal(t, later, readRule(t, db, ruleID).PeriodStartedAt)
}

func TestReactivationPreservesCreationEvaluation(t *testing.T) {
	t.Parallel()
	db, _ := monitoringTestDatabases(t)
	store := NewStore(db)
	now := time.Now().UTC().Truncate(time.Millisecond)
	for _, operation := range []string{"bulk", "heal", "repair"} {
		for _, tc := range []struct {
			name    string
			period  time.Time
			pending bool
		}{
			{name: "before creation", period: now.Add(-time.Millisecond), pending: true},
			{name: "at creation", period: now, pending: false},
			{name: "after creation", period: now.Add(time.Millisecond), pending: false},
		} {
			t.Run(operation+"/"+tc.name, func(t *testing.T) {
				ruleID := bson.NewObjectID()
				t.Cleanup(func() { cleanupRule(db, ruleID) })
				rule := seedRuleVersion(t, store, ruleID, now, false, 0, true)
				switch operation {
				case "bulk":
					require.NoError(t, store.ResetRulesReactivated(t.Context(), rule.MonitoringID, 1, tc.period, now))
				case "heal":
					require.NoError(t, store.SyncRuleLifecycle(t.Context(), ruleID, true, 1, &tc.period, now))
				case "repair":
					require.NoError(t, store.RepairRuleLifecycle(t.Context(), ruleID, bson.NewObjectID(), "event", true, 1, &tc.period, now))
				}
				stored := readRule(t, db, ruleID)
				require.Equal(t, tc.pending, stored.InitialEvalPending)
				require.False(t, stored.PeriodStartedAt.Before(now))
			})
		}
	}
}

func seedRule(t *testing.T, store *Store, ruleID bson.ObjectID, now time.Time) models.Rule {
	t.Helper()
	return seedRuleVersion(t, store, ruleID, now, true, 0, true)
}

func seedRuleVersion(t *testing.T, store *Store, ruleID bson.ObjectID, now time.Time, active bool, version int64, armed bool) models.Rule {
	t.Helper()
	target := int64(19990)
	rule := models.Rule{
		ID: ruleID, MonitoringID: bson.NewObjectID(), OwnerID: bson.NewObjectID(), ProductID: bson.NewObjectID(),
		Type: models.RuleTypeTargetPrice, TargetPriceCents: &target, Armed: armed,
		MonitoringActive: active, LifecycleVersion: version, InitialEvalPending: active,
		PeriodStartedAt: now, CreatedAt: now, UpdatedAt: now,
	}
	require.NoError(t, store.InsertRule(t.Context(), rule))
	return rule
}

// validPendingNotification builds a pending notification that satisfies the
// strict alert_rules.pending_notification schema.
func validPendingNotification(eventKey string, notificationID bson.ObjectID, version int64, now time.Time) *models.PendingNotification {
	return &models.PendingNotification{
		EventKey: eventKey, NotificationID: notificationID, StagedLifecycleVersion: version,
		OccurredAt: now, BestPriceCents: 10000, CauseOfferID: bson.NewObjectID(),
		TiedOfferIDs: []bson.ObjectID{bson.NewObjectID()},
	}
}

func readRule(t *testing.T, db *mongo.Database, ruleID bson.ObjectID) models.Rule {
	t.Helper()
	var rule models.Rule
	require.NoError(t, db.Collection("alert_rules").FindOne(t.Context(), bson.M{"_id": ruleID}).Decode(&rule))
	return rule
}

func cleanupRule(db *mongo.Database, ruleID bson.ObjectID) {
	_, _ = db.Collection("alert_rules").DeleteOne(context.Background(), bson.M{"_id": ruleID})
}

func cleanupMonitoring(db *mongo.Database, monitoringID bson.ObjectID) {
	_, _ = db.Collection("monitorings").DeleteOne(context.Background(), bson.M{"_id": monitoringID})
}

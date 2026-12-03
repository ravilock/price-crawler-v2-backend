//go:build integration

package repositories

import (
	"context"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// TestRuleLifecycleKeepsNewestVersion controls the order of two lifecycle
// requests. A delayed older request must not overwrite the newer rule state.
func TestRuleLifecycleKeepsNewestVersion(t *testing.T) {
	t.Parallel()
	app, admin := monitoringTestDatabases(t)
	store := NewStore(app)
	now := time.Now().UTC().Truncate(time.Millisecond)
	first, second, third := bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID()
	firstMonitoring, secondMonitoring, thirdMonitoring := bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID()
	monitorings := []bson.ObjectID{firstMonitoring, secondMonitoring, thirdMonitoring}
	t.Cleanup(func() {
		_, _ = admin.Collection("alert_rules").DeleteMany(context.Background(), bson.M{"monitoring_id": bson.M{"$in": monitorings}})
	})
	for _, rule := range []struct {
		id, monitoringID bson.ObjectID
	}{{first, firstMonitoring}, {second, secondMonitoring}, {third, thirdMonitoring}} {
		_, err := admin.Collection("alert_rules").InsertOne(t.Context(), newLifecycleRule(rule.id, rule.monitoringID, now))
		require.NoError(t, err)
	}

	// Reactivation reaches version 2, then the delayed deactivation at version 1 arrives.
	require.NoError(t, store.ResetRulesReactivated(t.Context(), firstMonitoring, 2, now.Add(2*time.Minute), now))
	require.NoError(t, store.SyncRulesDeactivated(t.Context(), firstMonitoring, 1, now.Add(time.Second)))
	requireRuleState(t, app, first, true, 2)

	// Deactivation reaches version 2, then the delayed reactivation at version 1 arrives.
	require.NoError(t, store.SyncRulesDeactivated(t.Context(), secondMonitoring, 2, now.Add(2*time.Second)))
	require.NoError(t, store.ResetRulesReactivated(t.Context(), secondMonitoring, 1, now, now.Add(3*time.Second)))
	requireRuleState(t, app, second, false, 2)

	// The control case applies in version order and must still update.
	require.NoError(t, store.SyncRulesDeactivated(t.Context(), thirdMonitoring, 1, now.Add(time.Second)))
	require.NoError(t, store.ResetRulesReactivated(t.Context(), thirdMonitoring, 2, now.Add(2*time.Minute), now.Add(2*time.Second)))
	requireRuleState(t, app, third, true, 2)
}

func newLifecycleRule(id, monitoringID bson.ObjectID, now time.Time) models.Rule {
	target := int64(19990)
	return models.Rule{
		ID: id, MonitoringID: monitoringID, OwnerID: bson.NewObjectID(), ProductID: bson.NewObjectID(),
		Type: models.RuleTypeTargetPrice, TargetPriceCents: &target, Armed: true,
		MonitoringActive: true, LifecycleVersion: 0, InitialEvalPending: false,
		PeriodStartedAt: now, CreatedAt: now, UpdatedAt: now,
	}
}

func requireRuleState(t *testing.T, db *mongo.Database, id bson.ObjectID, active bool, version int64) {
	t.Helper()
	var rule models.Rule
	require.NoError(t, db.Collection("alert_rules").FindOne(t.Context(), bson.M{"_id": id}).Decode(&rule))
	require.Equal(t, active, rule.MonitoringActive)
	require.Equal(t, version, rule.LifecycleVersion)
}

func TestAuditDuplicateIDDoesNotHideMissingEntry(t *testing.T) {
	t.Parallel()
	app, admin := monitoringTestDatabases(t)
	repository := NewAuditRepository(app)
	now := time.Now().UTC().Truncate(time.Millisecond)
	firstID := bson.NewObjectID()
	firstKey := "test:audit:" + bson.NewObjectID().Hex()
	secondKey := "test:audit:" + bson.NewObjectID().Hex()
	t.Cleanup(func() {
		_, _ = admin.Collection("monitoring_audit").DeleteMany(context.Background(), bson.M{"event_key": bson.M{"$in": bson.A{firstKey, secondKey}}})
	})

	require.NoError(t, repository.Record(t.Context(), auditRecord(firstID, firstKey, now)))
	// A full retry reuses the same ID and event key and must succeed.
	require.NoError(t, repository.Record(t.Context(), auditRecord(firstID, firstKey, now)))
	// The same event key with a different ID is also a correct retry.
	require.NoError(t, repository.Record(t.Context(), auditRecord(bson.NewObjectID(), firstKey, now)))
	// A different event key with the same ID is a real collision.
	require.ErrorIs(t, repository.Record(t.Context(), auditRecord(firstID, secondKey, now)), monitoring.ErrConflict)
	count, err := app.Collection("monitoring_audit").CountDocuments(t.Context(), bson.M{"event_key": secondKey})
	require.NoError(t, err)
	require.Zero(t, count)
}

func auditRecord(id bson.ObjectID, eventKey string, now time.Time) models.AuditRecord {
	return models.AuditRecord{
		ID: id, EventKey: eventKey, ActorID: bson.NewObjectID(), Action: models.AuditActionRuleCreate,
		EntityID: bson.NewObjectID(), EntityType: models.AuditEntityAlertRule, Time: now,
	}
}

// monitoringTestDatabases returns an application database for the code under
// test and an admin database for setup and cleanup.
func monitoringTestDatabases(t *testing.T) (*mongo.Database, *mongo.Database) {
	t.Helper()
	if databaseURI := os.Getenv("MONITORING_TEST_MONGO_URI"); databaseURI != "" {
		client, err := mongo.Connect(options.Client().ApplyURI(databaseURI).SetServerSelectionTimeout(3 * time.Second))
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
		database := client.Database("price_crawler_monitoring_test")
		// Ensure the unique audit key without dropping data, so tests that clean
		// up their own rows can run in parallel.
		_, err = database.Collection("monitoring_audit").Indexes().CreateOne(context.Background(), mongo.IndexModel{
			Keys: bson.D{{Key: "event_key", Value: 1}}, Options: options.Index().SetName("uq_monitoring_audit_event_key").SetUnique(true),
		})
		require.NoError(t, err)
		return database, database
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
	admin, err := mongo.Connect(options.Client().ApplyURI("mongodb://" + uri.Host).
		SetAuth(options.Credential{AuthSource: "admin", Username: "local_admin", Password: strings.TrimSpace(string(password))}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Disconnect(context.Background()) })
	return app.Database("price_crawler"), admin.Database("price_crawler")
}

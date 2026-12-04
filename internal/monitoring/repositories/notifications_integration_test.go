//go:build integration

package repositories

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// TestListNotificationsOrderAndPageBoundary proves visible notifications order
// by event time then ID, both descending. A late-created older record still
// lands after newer events, and equal-time records page without gaps.
func TestListNotificationsOrderAndPageBoundary(t *testing.T) {
	t.Parallel()
	app, admin := monitoringTestDatabases(t)
	store := NewStore(app)
	owner := bson.NewObjectID()
	base := time.Now().UTC().Truncate(time.Millisecond).Add(-3 * time.Hour)
	t.Cleanup(func() { cleanupNotifications(admin, owner) })

	first := seedNotification(t, app, notification(owner, base, nil))
	third := seedNotification(t, app, notification(owner, base.Add(2*time.Hour), nil))
	// A late writer stores an older event after the newer one exists.
	late := seedNotification(t, app, notification(owner, base, nil))

	higher, lower := first.ID, late.ID
	if higher.Hex() < lower.Hex() {
		higher, lower = lower, higher
	}

	page, err := store.ListNotifications(t.Context(), owner, models.NotificationFilter{Limit: 2})
	require.NoError(t, err)
	require.Equal(t, []bson.ObjectID{third.ID, higher}, notificationIDs(page.Items))
	require.NotNil(t, page.NextCursor)

	next, err := store.ListNotifications(t.Context(), owner, models.NotificationFilter{Limit: 2, Cursor: *page.NextCursor})
	require.NoError(t, err)
	require.Equal(t, []bson.ObjectID{lower}, notificationIDs(next.Items))
	require.Nil(t, next.NextCursor)
}

// TestListNotificationsVisibleOnlyAndUnreadOnly proves staging and other owners
// stay hidden, and unreadOnly hides read records.
func TestListNotificationsVisibleOnlyAndUnreadOnly(t *testing.T) {
	t.Parallel()
	app, admin := monitoringTestDatabases(t)
	store := NewStore(app)
	owner, other := bson.NewObjectID(), bson.NewObjectID()
	base := time.Now().UTC().Truncate(time.Millisecond)
	readAt := base.Add(-time.Minute)
	t.Cleanup(func() {
		cleanupNotifications(admin, owner)
		cleanupNotifications(admin, other)
	})

	unread := seedNotification(t, app, notification(owner, base, nil))
	read := seedNotification(t, app, notification(owner, base.Add(-time.Hour), &readAt))
	staged := notification(owner, base.Add(-2*time.Hour), nil)
	staged.Status = models.NotificationStatusStaging
	seedNotification(t, app, staged)
	seedNotification(t, app, notification(other, base, nil))

	all, err := store.ListNotifications(t.Context(), owner, models.NotificationFilter{Limit: 20})
	require.NoError(t, err)
	require.Equal(t, []bson.ObjectID{unread.ID, read.ID}, notificationIDs(all.Items))
	require.NotContains(t, notificationIDs(all.Items), staged.ID)

	onlyUnread, err := store.ListNotifications(t.Context(), owner, models.NotificationFilter{Limit: 20, UnreadOnly: true})
	require.NoError(t, err)
	require.Equal(t, []bson.ObjectID{unread.ID}, notificationIDs(onlyUnread.Items))
}

// TestMarkReadPersistsAndIsIdempotent proves one read sets read_at once, keeps
// the original value on a repeat, and does not reveal another owner's record.
func TestMarkReadPersistsAndIsIdempotent(t *testing.T) {
	t.Parallel()
	app, admin := monitoringTestDatabases(t)
	store := NewStore(app)
	owner, other := bson.NewObjectID(), bson.NewObjectID()
	base := time.Now().UTC().Truncate(time.Millisecond)
	firstRead := base.Add(time.Minute)
	t.Cleanup(func() { cleanupNotifications(admin, owner) })

	saved := seedNotification(t, app, notification(owner, base, nil))

	marked, err := store.MarkNotificationRead(t.Context(), owner, saved.ID, firstRead)
	require.NoError(t, err)
	require.NotNil(t, marked.ReadAt)
	require.Equal(t, firstRead, marked.ReadAt.UTC())

	repeated, err := store.MarkNotificationRead(t.Context(), owner, saved.ID, firstRead.Add(time.Hour))
	require.NoError(t, err)
	require.NotNil(t, repeated.ReadAt)
	require.Equal(t, firstRead, repeated.ReadAt.UTC(), "a repeat read keeps the original read_at")

	_, err = store.GetNotification(t.Context(), owner, saved.ID)
	require.NoError(t, err)
	_, err = store.MarkNotificationRead(t.Context(), other, saved.ID, firstRead)
	require.ErrorIs(t, err, monitoring.ErrNotFound)
}

// TestMarkManyReadOnlyOwnUnread proves a mixed batch changes only own unread
// visible records and reports the changed count.
func TestMarkManyReadOnlyOwnUnread(t *testing.T) {
	t.Parallel()
	app, admin := monitoringTestDatabases(t)
	store := NewStore(app)
	owner, other := bson.NewObjectID(), bson.NewObjectID()
	base := time.Now().UTC().Truncate(time.Millisecond)
	readAt := base.Add(-time.Minute)
	t.Cleanup(func() {
		cleanupNotifications(admin, owner)
		cleanupNotifications(admin, other)
	})

	unread := seedNotification(t, app, notification(owner, base, nil))
	alreadyRead := seedNotification(t, app, notification(owner, base.Add(-time.Hour), &readAt))
	staged := notification(owner, base.Add(-2*time.Hour), nil)
	staged.Status = models.NotificationStatusStaging
	stagedSaved := seedNotification(t, app, staged)
	foreign := seedNotification(t, app, notification(other, base, nil))

	marked, err := store.MarkNotificationsRead(t.Context(), owner,
		[]bson.ObjectID{unread.ID, alreadyRead.ID, stagedSaved.ID, foreign.ID}, base)
	require.NoError(t, err)
	require.Equal(t, int64(1), marked)

	require.Equal(t, base, *readNotification(t, app, unread.ID).ReadAt)
	require.Equal(t, readAt, *readNotification(t, app, alreadyRead.ID).ReadAt)
	require.Nil(t, readNotification(t, app, stagedSaved.ID).ReadAt)
	require.Nil(t, readNotification(t, app, foreign.ID).ReadAt)

	markedAll, err := store.MarkAllNotificationsRead(t.Context(), owner, base.Add(time.Minute))
	require.NoError(t, err)
	require.Equal(t, int64(0), markedAll)
}

// TestNotificationLabelLookups proves the product title and the store name
// resolve from the saved records. The display title wins, a missing display
// title falls back to the normalized title, the store goes through the cause
// offer, and an absent reference is omitted.
func TestNotificationLabelLookups(t *testing.T) {
	t.Parallel()
	app, admin := monitoringTestDatabases(t)
	store := NewStore(app)
	displayProduct, fallbackProduct := bson.NewObjectID(), bson.NewObjectID()
	linkedOffer, danglingOffer := bson.NewObjectID(), bson.NewObjectID()
	sourceID := "notification-label-" + bson.NewObjectID().Hex()
	now := time.Now().UTC()
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = admin.Collection("product_identities").DeleteMany(ctx, bson.M{"_id": bson.M{"$in": bson.A{displayProduct, fallbackProduct}}})
		_, _ = admin.Collection("catalog_offers").DeleteMany(ctx, bson.M{"_id": bson.M{"$in": bson.A{linkedOffer, danglingOffer}}})
		_, _ = admin.Collection("catalog_sources").DeleteOne(ctx, bson.M{"_id": sourceID})
	})

	_, err := admin.Collection("catalog_sources").InsertOne(t.Context(), bson.M{
		"_id": sourceID, "scope": "test", "host": "label.test", "store_name": "Loja exemplo",
		"category": "test", "allowed_paths": bson.A{"/"}, "allowed_query_parameters": bson.A{},
		"sample_urls": bson.A{"https://label.test/1"}, "data_use": "test", "retention_days": int32(30),
		"block_policy": "stop", "active": true, "minimum_interval_seconds": int32(10),
		"active_offer_limit": int32(100), "redirect_hosts": bson.A{}, "adapter_version": "test",
		"approval_id": "label-approval",
	})
	require.NoError(t, err)
	_, err = admin.Collection("product_identities").InsertOne(t.Context(), bson.M{
		"_id": displayProduct, "title_normalized": "normalized title", "display_title": "Filamento PLA 1 kg",
		"variant": bson.M{"description": "blue"}, "packaging": bson.M{"description": "single", "unit_count": int32(1)},
		"created_at": now, "updated_at": now,
	})
	require.NoError(t, err)
	_, err = admin.Collection("product_identities").InsertOne(t.Context(), bson.M{
		"_id": fallbackProduct, "title_normalized": "fallback title",
		"variant": bson.M{"description": "blue"}, "packaging": bson.M{"description": "single", "unit_count": int32(1)},
		"created_at": now, "updated_at": now,
	})
	require.NoError(t, err)
	_, err = admin.Collection("catalog_offers").InsertOne(t.Context(), bson.M{
		"_id": linkedOffer, "source_id": sourceID, "normalized_url": "https://label.test/1",
		"active": true, "created_at": now, "updated_at": now,
	})
	require.NoError(t, err)
	_, err = admin.Collection("catalog_offers").InsertOne(t.Context(), bson.M{
		"_id": danglingOffer, "source_id": "missing-source-" + bson.NewObjectID().Hex(),
		"normalized_url": "https://label.test/2", "active": true, "created_at": now, "updated_at": now,
	})
	require.NoError(t, err)

	titles, err := store.ProductTitles(t.Context(), []bson.ObjectID{displayProduct, fallbackProduct, bson.NewObjectID()})
	require.NoError(t, err)
	require.Equal(t, "Filamento PLA 1 kg", titles[displayProduct])
	require.Equal(t, "fallback title", titles[fallbackProduct])

	names, err := store.StoreNames(t.Context(), []bson.ObjectID{linkedOffer, danglingOffer, bson.NewObjectID()})
	require.NoError(t, err)
	require.Equal(t, "Loja exemplo", names[linkedOffer])
	require.NotContains(t, names, danglingOffer)
}

// TestMarkReadSurvivesStoreRestart proves a read state persists across a new
// store instance, which stands in for a process restart.
func TestMarkReadSurvivesStoreRestart(t *testing.T) {
	t.Parallel()
	app, admin := monitoringTestDatabases(t)
	owner := bson.NewObjectID()
	base := time.Now().UTC().Truncate(time.Millisecond)
	readAt := base.Add(time.Minute)
	t.Cleanup(func() { cleanupNotifications(admin, owner) })

	saved := seedNotification(t, app, notification(owner, base, nil))
	_, err := NewStore(app).MarkNotificationRead(t.Context(), owner, saved.ID, readAt)
	require.NoError(t, err)

	restarted, err := NewStore(app).GetNotification(t.Context(), owner, saved.ID)
	require.NoError(t, err)
	require.NotNil(t, restarted.ReadAt)
	require.Equal(t, readAt, restarted.ReadAt.UTC())
}

// TestNotificationReadDoesNotChangeRuleState proves a read changes no rule,
// price, or record identity (FR-007).
func TestNotificationReadDoesNotChangeRuleState(t *testing.T) {
	t.Parallel()
	app, admin := monitoringTestDatabases(t)
	store := NewStore(app)
	base := time.Now().UTC().Truncate(time.Millisecond)
	ruleID := bson.NewObjectID()
	var owner bson.ObjectID
	t.Cleanup(func() {
		cleanupRule(admin, ruleID)
		cleanupNotifications(admin, owner)
	})

	rule := seedRule(t, store, ruleID, base)
	owner = rule.OwnerID
	before := readRule(t, app, ruleID)
	saved := seedNotification(t, app, models.Notification{
		ID: bson.NewObjectID(), RuleID: rule.ID, MonitoringID: rule.MonitoringID, OwnerID: rule.OwnerID,
		ProductID: rule.ProductID, RuleType: rule.Type, EventKey: "event:" + ruleID.Hex(),
		Status: models.NotificationStatusVisible, CauseOfferID: bson.NewObjectID(),
		TiedOfferIDs: []bson.ObjectID{bson.NewObjectID()}, BestPriceCents: 10000,
		OccurredAt: base, CreatedAt: base,
	})

	_, err := store.MarkNotificationRead(t.Context(), rule.OwnerID, saved.ID, base.Add(time.Minute))
	require.NoError(t, err)

	require.Equal(t, before, readRule(t, app, ruleID), "a read must not change rule state")
}

// TestNotificationReadRacesAllRead proves a single read concurrent with an
// all-read marks every record exactly once and leaves no lost update.
func TestNotificationReadRacesAllRead(t *testing.T) {
	t.Parallel()
	app, admin := monitoringTestDatabases(t)
	store := NewStore(app)
	owner := bson.NewObjectID()
	base := time.Now().UTC().Truncate(time.Millisecond)
	t.Cleanup(func() { cleanupNotifications(admin, owner) })

	const count = 8
	for index := 0; index < count; index++ {
		seedNotification(t, app, notification(owner, base.Add(time.Duration(index)*time.Minute), nil))
	}

	ctx := t.Context()
	var wg sync.WaitGroup
	wg.Add(2)
	errs := make(chan error, 2)
	go func() {
		defer wg.Done()
		_, err := store.MarkAllNotificationsRead(ctx, owner, base.Add(time.Hour))
		errs <- err
	}()
	go func() {
		defer wg.Done()
		page, err := store.ListNotifications(ctx, owner, models.NotificationFilter{Limit: 1})
		if err != nil {
			errs <- err
			return
		}
		if len(page.Items) == 0 {
			errs <- nil
			return
		}
		_, err = store.MarkNotificationRead(ctx, owner, page.Items[0].ID, base.Add(time.Hour))
		errs <- err
	}()
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}

	markedAll, err := store.MarkAllNotificationsRead(ctx, owner, base.Add(2*time.Hour))
	require.NoError(t, err)
	require.Equal(t, int64(0), markedAll, "every notification must be read exactly once")

	page, err := store.ListNotifications(ctx, owner, models.NotificationFilter{Limit: 20, UnreadOnly: true})
	require.NoError(t, err)
	require.Empty(t, page.Items)
}

// TestNotificationReadRacesVisibility proves a read racing the staging to
// visible transition either finds the record absent or marks it, never corrupts
// the record, and the record converges to visible and read.
func TestNotificationReadRacesVisibility(t *testing.T) {
	t.Parallel()
	app, admin := monitoringTestDatabases(t)
	store := NewStore(app)
	owner := bson.NewObjectID()
	base := time.Now().UTC().Truncate(time.Millisecond)
	t.Cleanup(func() { cleanupNotifications(admin, owner) })

	staged := notification(owner, base, nil)
	staged.Status = models.NotificationStatusStaging
	saved := seedNotification(t, app, staged)

	ctx := t.Context()
	var wg sync.WaitGroup
	wg.Add(2)
	errs := make(chan error, 2)
	go func() {
		defer wg.Done()
		_, err := store.MakeNotificationVisible(ctx, saved.ID)
		errs <- err
	}()
	go func() {
		defer wg.Done()
		_, err := store.MarkNotificationRead(ctx, owner, saved.ID, base)
		if errors.Is(err, monitoring.ErrNotFound) {
			err = nil
		}
		errs <- err
	}()
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}

	require.Equal(t, models.NotificationStatusVisible, readNotification(t, app, saved.ID).Status)

	_, err := store.MarkNotificationRead(ctx, owner, saved.ID, base.Add(time.Minute))
	require.NoError(t, err)
	require.NotNil(t, readNotification(t, app, saved.ID).ReadAt)
}

func notification(owner bson.ObjectID, at time.Time, readAt *time.Time) models.Notification {
	return models.Notification{
		ID: bson.NewObjectID(), RuleID: bson.NewObjectID(), MonitoringID: bson.NewObjectID(),
		OwnerID: owner, ProductID: bson.NewObjectID(), RuleType: models.RuleTypeTargetPrice,
		EventKey: "event:" + bson.NewObjectID().Hex(), Status: models.NotificationStatusVisible,
		CauseOfferID: bson.NewObjectID(), TiedOfferIDs: []bson.ObjectID{bson.NewObjectID()},
		BestPriceCents: 10000, OccurredAt: at, ReadAt: readAt, CreatedAt: at,
	}
}

func seedNotification(t *testing.T, db *mongo.Database, value models.Notification) models.Notification {
	t.Helper()
	_, err := db.Collection("alert_notifications").InsertOne(t.Context(), value)
	require.NoError(t, err)
	return value
}

func readNotification(t *testing.T, db *mongo.Database, id bson.ObjectID) models.Notification {
	t.Helper()
	var value models.Notification
	require.NoError(t, db.Collection("alert_notifications").FindOne(t.Context(), bson.M{"_id": id}).Decode(&value))
	return value
}

func notificationIDs(items []models.Notification) []bson.ObjectID {
	ids := make([]bson.ObjectID, 0, len(items))
	for _, item := range items {
		ids = append(ids, item.ID)
	}
	return ids
}

func cleanupNotifications(db *mongo.Database, owner bson.ObjectID) {
	_, _ = db.Collection("alert_notifications").DeleteMany(context.Background(), bson.M{"owner_id": owner})
}

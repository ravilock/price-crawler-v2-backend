package services

import (
	"context"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestNotificationServiceListForwardsFilter(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 5, 0, 0, time.UTC)
	owner := bson.NewObjectID()
	next := "next-token"
	store := &notificationServiceTestStore{listPage: models.NotificationPage{
		Items: []models.Notification{testNotification(owner, now, bson.NewObjectID())}, NextCursor: &next,
	}}
	service := NewNotificationService(store)
	service.SetClock(fixedClock{now: now})

	page, err := service.List(t.Context(), owner, models.NotificationFilter{UnreadOnly: true, Cursor: "page-token", Limit: 7})

	require.NoError(t, err)
	require.True(t, store.listCalled)
	require.True(t, store.listFilter.UnreadOnly)
	require.Equal(t, "page-token", store.listFilter.Cursor)
	require.Equal(t, 7, store.listFilter.Limit)
	require.Len(t, page.Items, 1)
	require.NotNil(t, page.NextCursor)
	require.Equal(t, "next-token", *page.NextCursor)
}

func TestNotificationServiceListAppliesDefaultLimit(t *testing.T) {
	store := &notificationServiceTestStore{}
	service := NewNotificationService(store)

	_, err := service.List(t.Context(), bson.NewObjectID(), models.NotificationFilter{})

	require.NoError(t, err)
	require.Equal(t, defaultNotificationLimit, store.listFilter.Limit)
}

func TestNotificationServiceListRejectsOutOfRangeLimit(t *testing.T) {
	for _, limit := range []int{-1, 101} {
		store := &notificationServiceTestStore{}
		service := NewNotificationService(store)
		_, err := service.List(t.Context(), bson.NewObjectID(), models.NotificationFilter{Limit: limit})
		require.ErrorIs(t, err, monitoring.ErrInvalidInput)
		require.False(t, store.listCalled, "an invalid limit must not reach storage")
	}
}

// TestNotificationServiceListPreservesEventOrderAcrossPageBoundary documents
// the ordering contract: equal event times order by ID descending, and the
// cursor resumes exactly at the page boundary.
func TestNotificationServiceListPreservesEventOrderAcrossPageBoundary(t *testing.T) {
	owner := bson.NewObjectID()
	at := time.Date(2026, 12, 3, 12, 5, 0, 0, time.UTC)
	higher, lower := bson.NewObjectID(), bson.NewObjectID()
	if higher.Hex() < lower.Hex() {
		higher, lower = lower, higher
	}
	next := "boundary-token"
	store := &notificationServiceTestStore{listPage: models.NotificationPage{
		Items:      []models.Notification{testNotification(owner, at, higher), testNotification(owner, at, lower)},
		NextCursor: &next,
	}}
	service := NewNotificationService(store)

	page, err := service.List(t.Context(), owner, models.NotificationFilter{Limit: 2})

	require.NoError(t, err)
	require.Equal(t, []bson.ObjectID{higher, lower}, []bson.ObjectID{page.Items[0].ID, page.Items[1].ID})

	// The next request carries the boundary cursor back to storage unchanged.
	_, err = service.List(t.Context(), owner, models.NotificationFilter{Limit: 2, Cursor: *page.NextCursor})
	require.NoError(t, err)
	require.Equal(t, *page.NextCursor, store.listFilter.Cursor)
}

func TestNotificationServiceMarkReadUsesClock(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 5, 0, 0, time.UTC)
	owner, id := bson.NewObjectID(), bson.NewObjectID()
	store := &notificationServiceTestStore{markResult: testNotification(owner, now, id)}
	service := NewNotificationService(store)
	service.SetClock(fixedClock{now: now})

	notification, err := service.MarkRead(t.Context(), owner, id)

	require.NoError(t, err)
	require.Equal(t, id, notification.ID)
	require.Equal(t, id, store.markReadID)
	require.Equal(t, now, store.markReadNow)
}

func TestNotificationServiceMarkManyReadRejectsEmpty(t *testing.T) {
	store := &notificationServiceTestStore{}
	service := NewNotificationService(store)

	_, err := service.MarkManyRead(t.Context(), bson.NewObjectID(), false, nil)

	require.ErrorIs(t, err, monitoring.ErrInvalidInput)
	require.False(t, store.markManyCalled)
}

func TestNotificationServiceMarkManyReadRoutesAll(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 5, 0, 0, time.UTC)
	store := &notificationServiceTestStore{markCount: 4}
	service := NewNotificationService(store)
	service.SetClock(fixedClock{now: now})

	marked, err := service.MarkManyRead(t.Context(), bson.NewObjectID(), true, nil)

	require.NoError(t, err)
	require.Equal(t, int64(4), marked)
	require.True(t, store.markedAll)
	require.Equal(t, now, store.markManyNow)
}

func TestNotificationServiceMarkManyReadRoutesIDs(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 5, 0, 0, time.UTC)
	owner := bson.NewObjectID()
	first, second := bson.NewObjectID(), bson.NewObjectID()
	store := &notificationServiceTestStore{markCount: 1}
	service := NewNotificationService(store)
	service.SetClock(fixedClock{now: now})

	marked, err := service.MarkManyRead(t.Context(), owner, false, []bson.ObjectID{first, second})

	require.NoError(t, err)
	require.Equal(t, int64(1), marked)
	require.False(t, store.markedAll)
	require.Equal(t, []bson.ObjectID{first, second}, store.markManyIDs)
}

// TestNotificationServiceListResolvesLabels proves the list fills the product
// title and the store name. The store comes from the cause offer, which can
// differ from the tied best offers.
func TestNotificationServiceListResolvesLabels(t *testing.T) {
	owner := bson.NewObjectID()
	at := time.Date(2026, 12, 3, 12, 5, 0, 0, time.UTC)
	productID := bson.NewObjectID()
	causeOffer, tiedOffer := bson.NewObjectID(), bson.NewObjectID()
	notification := testNotification(owner, at, bson.NewObjectID())
	notification.ProductID = productID
	notification.CauseOfferID = causeOffer
	notification.TiedOfferIDs = []bson.ObjectID{tiedOffer}
	store := &notificationServiceTestStore{
		listPage:      models.NotificationPage{Items: []models.Notification{notification}},
		productTitles: map[bson.ObjectID]string{productID: "Filamento PLA 1 kg"},
		storeNames:    map[bson.ObjectID]string{causeOffer: "Loja exemplo"},
	}
	service := NewNotificationService(store)

	page, err := service.List(t.Context(), owner, models.NotificationFilter{Limit: 5})

	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	require.Equal(t, "Filamento PLA 1 kg", page.Items[0].ProductTitle)
	require.Equal(t, "Loja exemplo", page.Items[0].StoreName, "the store must come from the cause offer, not a tied offer")
	require.Equal(t, []bson.ObjectID{productID}, store.productTitleIDs)
	require.Equal(t, []bson.ObjectID{causeOffer}, store.storeNameIDs)
}

// TestNotificationServiceListDeduplicatesLabelLookups proves repeated products
// and cause offers produce one lookup ID each.
func TestNotificationServiceListDeduplicatesLabelLookups(t *testing.T) {
	owner := bson.NewObjectID()
	at := time.Date(2026, 12, 3, 12, 5, 0, 0, time.UTC)
	productID, offerID := bson.NewObjectID(), bson.NewObjectID()
	first := testNotification(owner, at, bson.NewObjectID())
	second := testNotification(owner, at.Add(-time.Minute), bson.NewObjectID())
	first.ProductID, second.ProductID = productID, productID
	first.CauseOfferID, second.CauseOfferID = offerID, offerID
	store := &notificationServiceTestStore{
		listPage:      models.NotificationPage{Items: []models.Notification{first, second}},
		productTitles: map[bson.ObjectID]string{productID: "Produto"},
		storeNames:    map[bson.ObjectID]string{offerID: "Loja"},
	}
	service := NewNotificationService(store)

	_, err := service.List(t.Context(), owner, models.NotificationFilter{Limit: 5})

	require.NoError(t, err)
	require.Equal(t, []bson.ObjectID{productID}, store.productTitleIDs)
	require.Equal(t, []bson.ObjectID{offerID}, store.storeNameIDs)
}

// TestNotificationServiceListOmitsMissingLabels proves a missing reference
// omits only its label and still returns the notification.
func TestNotificationServiceListOmitsMissingLabels(t *testing.T) {
	owner := bson.NewObjectID()
	at := time.Date(2026, 12, 3, 12, 5, 0, 0, time.UTC)
	store := &notificationServiceTestStore{
		listPage: models.NotificationPage{Items: []models.Notification{testNotification(owner, at, bson.NewObjectID())}},
	}
	service := NewNotificationService(store)

	page, err := service.List(t.Context(), owner, models.NotificationFilter{Limit: 5})

	require.NoError(t, err)
	require.Len(t, page.Items, 1, "a missing label must not hide the notification")
	require.Empty(t, page.Items[0].ProductTitle)
	require.Empty(t, page.Items[0].StoreName)
}

// TestNotificationServiceListReturnsUnavailableOnLabelError proves a label
// lookup failure keeps the normal storage error so the handler returns 503.
func TestNotificationServiceListReturnsUnavailableOnLabelError(t *testing.T) {
	owner := bson.NewObjectID()
	at := time.Date(2026, 12, 3, 12, 5, 0, 0, time.UTC)
	page := models.NotificationPage{Items: []models.Notification{testNotification(owner, at, bson.NewObjectID())}}
	for name, testStore := range map[string]*notificationServiceTestStore{
		"title lookup": {listPage: page, productTitlesErr: monitoring.ErrUnavailable},
		"store lookup": {listPage: page, storeNamesErr: monitoring.ErrUnavailable},
	} {
		t.Run(name, func(t *testing.T) {
			service := NewNotificationService(testStore)
			_, err := service.List(t.Context(), owner, models.NotificationFilter{Limit: 5})
			require.ErrorIs(t, err, monitoring.ErrUnavailable)
		})
	}
}

// TestNotificationServiceGetResolvesLabels proves the detail read also fills
// the available labels.
func TestNotificationServiceGetResolvesLabels(t *testing.T) {
	owner := bson.NewObjectID()
	at := time.Date(2026, 12, 3, 12, 5, 0, 0, time.UTC)
	productID, offerID := bson.NewObjectID(), bson.NewObjectID()
	notification := testNotification(owner, at, bson.NewObjectID())
	notification.ProductID = productID
	notification.CauseOfferID = offerID
	store := &notificationServiceTestStore{
		getResult:     notification,
		productTitles: map[bson.ObjectID]string{productID: "Produto"},
		storeNames:    map[bson.ObjectID]string{offerID: "Loja"},
	}
	service := NewNotificationService(store)

	got, err := service.Get(t.Context(), owner, notification.ID)

	require.NoError(t, err)
	require.Equal(t, "Produto", got.ProductTitle)
	require.Equal(t, "Loja", got.StoreName)
}

// TestNotificationServiceMarkReadKeepsReadUpdatesUnchanged proves a read update
// does not run label lookups, so a repeated read keeps its stored state.
func TestNotificationServiceMarkReadKeepsReadUpdatesUnchanged(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 5, 0, 0, time.UTC)
	owner, id := bson.NewObjectID(), bson.NewObjectID()
	store := &notificationServiceTestStore{markResult: testNotification(owner, now, id)}
	service := NewNotificationService(store)
	service.SetClock(fixedClock{now: now})

	got, err := service.MarkRead(t.Context(), owner, id)

	require.NoError(t, err)
	require.Equal(t, id, got.ID)
	require.Zero(t, store.productTitlesCall, "a read update must not resolve a product title")
	require.Zero(t, store.storeNamesCall, "a read update must not resolve a store name")
}

// testNotification builds one visible owner notification with the given event
// time and ID.
func testNotification(owner bson.ObjectID, at time.Time, id bson.ObjectID) models.Notification {
	return models.Notification{
		ID: id, RuleID: bson.NewObjectID(), MonitoringID: bson.NewObjectID(), OwnerID: owner,
		ProductID: bson.NewObjectID(), RuleType: models.RuleTypeTargetPrice, EventKey: "event",
		Status: models.NotificationStatusVisible, CauseOfferID: bson.NewObjectID(),
		TiedOfferIDs: []bson.ObjectID{bson.NewObjectID()}, BestPriceCents: 10000,
		OccurredAt: at, CreatedAt: at,
	}
}

type notificationServiceTestStore struct {
	listCalled        bool
	listFilter        models.NotificationFilter
	listPage          models.NotificationPage
	getResult         models.Notification
	getErr            error
	markReadID        bson.ObjectID
	markReadNow       time.Time
	markResult        models.Notification
	markManyIDs       []bson.ObjectID
	markManyNow       time.Time
	markManyCalled    bool
	markedAll         bool
	markCount         int64
	productTitles     map[bson.ObjectID]string
	productTitlesErr  error
	productTitleIDs   []bson.ObjectID
	productTitlesCall int
	storeNames        map[bson.ObjectID]string
	storeNamesErr     error
	storeNameIDs      []bson.ObjectID
	storeNamesCall    int
}

func (s *notificationServiceTestStore) ListNotifications(_ context.Context, _ bson.ObjectID, filter models.NotificationFilter) (models.NotificationPage, error) {
	s.listCalled = true
	s.listFilter = filter
	return s.listPage, nil
}

func (s *notificationServiceTestStore) GetNotification(context.Context, bson.ObjectID, bson.ObjectID) (models.Notification, error) {
	return s.getResult, s.getErr
}

func (s *notificationServiceTestStore) ProductTitles(_ context.Context, ids []bson.ObjectID) (map[bson.ObjectID]string, error) {
	s.productTitlesCall++
	s.productTitleIDs = ids
	return s.productTitles, s.productTitlesErr
}

func (s *notificationServiceTestStore) StoreNames(_ context.Context, ids []bson.ObjectID) (map[bson.ObjectID]string, error) {
	s.storeNamesCall++
	s.storeNameIDs = ids
	return s.storeNames, s.storeNamesErr
}

func (s *notificationServiceTestStore) MarkNotificationRead(_ context.Context, _ bson.ObjectID, id bson.ObjectID, now time.Time) (models.Notification, error) {
	s.markReadID = id
	s.markReadNow = now
	return s.markResult, nil
}

func (s *notificationServiceTestStore) MarkNotificationsRead(_ context.Context, _ bson.ObjectID, ids []bson.ObjectID, now time.Time) (int64, error) {
	s.markManyCalled = true
	s.markManyIDs = ids
	s.markManyNow = now
	return s.markCount, nil
}

func (s *notificationServiceTestStore) MarkAllNotificationsRead(_ context.Context, _ bson.ObjectID, now time.Time) (int64, error) {
	s.markManyCalled = true
	s.markedAll = true
	s.markManyNow = now
	return s.markCount, nil
}

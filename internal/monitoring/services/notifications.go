package services

import (
	"context"
	"strings"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	defaultNotificationLimit = 20
	maxNotificationLimit     = 100
)

// notificationStore is the durable notification data the service owns. A read
// never touches rule state.
type notificationStore interface {
	ListNotifications(context.Context, bson.ObjectID, models.NotificationFilter) (models.NotificationPage, error)
	GetNotification(context.Context, bson.ObjectID, bson.ObjectID) (models.Notification, error)
	MarkNotificationRead(context.Context, bson.ObjectID, bson.ObjectID, time.Time) (models.Notification, error)
	MarkNotificationsRead(context.Context, bson.ObjectID, []bson.ObjectID, time.Time) (int64, error)
	MarkAllNotificationsRead(context.Context, bson.ObjectID, time.Time) (int64, error)
	ProductTitles(context.Context, []bson.ObjectID) (map[bson.ObjectID]string, error)
	StoreNames(context.Context, []bson.ObjectID) (map[bson.ObjectID]string, error)
}

// NotificationService lists owner notifications and records read state.
type NotificationService struct {
	store notificationStore
	clock Clock
}

func NewNotificationService(store notificationStore) *NotificationService {
	return &NotificationService{store: store, clock: SystemClock{}}
}

// SetClock replaces the service clock in tests.
func (s *NotificationService) SetClock(clock Clock) {
	if clock != nil {
		s.clock = clock
	}
}

// List returns one page of owner notifications with the available product and
// store labels. A zero limit uses the default.
func (s *NotificationService) List(ctx context.Context, owner bson.ObjectID, filter models.NotificationFilter) (models.NotificationPage, error) {
	if filter.Limit == 0 {
		filter.Limit = defaultNotificationLimit
	}
	if filter.Limit < 1 || filter.Limit > maxNotificationLimit {
		return models.NotificationPage{Items: []models.Notification{}}, monitoring.ErrInvalidInput
	}
	page, err := s.store.ListNotifications(ctx, owner, filter)
	if err != nil {
		return page, err
	}
	if err := s.attachLabels(ctx, page.Items); err != nil {
		return models.NotificationPage{Items: []models.Notification{}}, err
	}
	return page, nil
}

// Get returns one own notification with the available product and store
// labels. A foreign or absent record is not found.
func (s *NotificationService) Get(ctx context.Context, owner, id bson.ObjectID) (models.Notification, error) {
	notification, err := s.store.GetNotification(ctx, owner, id)
	if err != nil {
		return notification, err
	}
	notifications := []models.Notification{notification}
	if err := s.attachLabels(ctx, notifications); err != nil {
		return models.Notification{}, err
	}
	return notifications[0], nil
}

// attachLabels fills the response-only product and store labels. The lookups
// run after the owner and visibility filters, so they never widen the result
// set. An absent or blank reference omits only its label. A lookup error
// returns ErrUnavailable.
func (s *NotificationService) attachLabels(ctx context.Context, notifications []models.Notification) error {
	if len(notifications) == 0 {
		return nil
	}
	productIDs := make([]bson.ObjectID, 0, len(notifications))
	offerIDs := make([]bson.ObjectID, 0, len(notifications))
	seenProducts := make(map[bson.ObjectID]struct{}, len(notifications))
	seenOffers := make(map[bson.ObjectID]struct{}, len(notifications))
	for _, notification := range notifications {
		if _, ok := seenProducts[notification.ProductID]; !ok {
			seenProducts[notification.ProductID] = struct{}{}
			productIDs = append(productIDs, notification.ProductID)
		}
		if _, ok := seenOffers[notification.CauseOfferID]; !ok {
			seenOffers[notification.CauseOfferID] = struct{}{}
			offerIDs = append(offerIDs, notification.CauseOfferID)
		}
	}
	titles, err := s.store.ProductTitles(ctx, productIDs)
	if err != nil {
		return err
	}
	stores, err := s.store.StoreNames(ctx, offerIDs)
	if err != nil {
		return err
	}
	for i := range notifications {
		notifications[i].ProductTitle = labelValue(titles[notifications[i].ProductID])
		notifications[i].StoreName = labelValue(stores[notifications[i].CauseOfferID])
	}
	return nil
}

// labelValue normalizes one missing label to the empty string, so the response
// omits it.
func labelValue(value string) string {
	if strings.TrimSpace(value) == "" {
		return ""
	}
	return value
}

// MarkRead records one own notification as read. A repeated call keeps the
// original read_at.
func (s *NotificationService) MarkRead(ctx context.Context, owner, id bson.ObjectID) (models.Notification, error) {
	return s.store.MarkNotificationRead(ctx, owner, id, s.clock.Now())
}

// MarkManyRead marks several or all own unread notifications and returns the
// newly marked count. An empty id list with all false is invalid.
func (s *NotificationService) MarkManyRead(ctx context.Context, owner bson.ObjectID, all bool, ids []bson.ObjectID) (int64, error) {
	if !all && len(ids) == 0 {
		return 0, monitoring.ErrInvalidInput
	}
	now := s.clock.Now()
	if all {
		return s.store.MarkAllNotificationsRead(ctx, owner, now)
	}
	return s.store.MarkNotificationsRead(ctx, owner, ids, now)
}

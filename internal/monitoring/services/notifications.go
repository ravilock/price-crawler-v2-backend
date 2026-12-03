package services

import (
	"context"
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

// List returns one page of owner notifications. A zero limit uses the default.
func (s *NotificationService) List(ctx context.Context, owner bson.ObjectID, filter models.NotificationFilter) (models.NotificationPage, error) {
	if filter.Limit == 0 {
		filter.Limit = defaultNotificationLimit
	}
	if filter.Limit < 1 || filter.Limit > maxNotificationLimit {
		return models.NotificationPage{Items: []models.Notification{}}, monitoring.ErrInvalidInput
	}
	return s.store.ListNotifications(ctx, owner, filter)
}

// Get returns one own notification. A foreign or absent record is not found.
func (s *NotificationService) Get(ctx context.Context, owner, id bson.ObjectID) (models.Notification, error) {
	return s.store.GetNotification(ctx, owner, id)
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

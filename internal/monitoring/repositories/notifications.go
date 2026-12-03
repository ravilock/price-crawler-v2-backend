package repositories

import (
	"context"
	"errors"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// MakeNotificationVisible changes a staged notification to visible. A record
// that is already visible is returned unchanged so recovery can repeat safely.
func (s *Store) MakeNotificationVisible(ctx context.Context, id bson.ObjectID) (models.Notification, error) {
	var notification models.Notification
	err := s.notifications.FindOneAndUpdate(ctx,
		bson.M{"_id": id, "status": models.NotificationStatusStaging},
		bson.M{"$set": bson.M{"status": models.NotificationStatusVisible}},
		options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&notification)
	if err == nil {
		return notification, nil
	}
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return models.Notification{}, monitoring.ErrUnavailable
	}
	err = s.notifications.FindOne(ctx, bson.M{"_id": id}).Decode(&notification)
	if err != nil {
		return models.Notification{}, storageError(err)
	}
	if notification.Status != models.NotificationStatusVisible {
		return models.Notification{}, monitoring.ErrConflict
	}
	return notification, nil
}

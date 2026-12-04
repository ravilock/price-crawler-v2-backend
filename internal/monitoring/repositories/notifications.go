package repositories

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// MakeNotificationVisible changes a staged notification to visible. An
// already-visible record returns unchanged, so recovery can repeat safely.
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

// notificationCursor is the opaque (occurred_at, id) page marker. Both values
// are required so equal event times still page without duplicates or gaps.
type notificationCursor struct {
	At time.Time `json:"at"`
	ID string    `json:"i"`
}

func encodeNotificationCursor(at time.Time, id bson.ObjectID) string {
	data, _ := json.Marshal(notificationCursor{At: at.UTC(), ID: id.Hex()})
	return base64.RawURLEncoding.EncodeToString(data)
}

func decodeNotificationCursor(value string) (notificationCursor, error) {
	var cursor notificationCursor
	data, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil || json.Unmarshal(data, &cursor) != nil || cursor.At.IsZero() {
		return notificationCursor{}, monitoring.ErrInvalidInput
	}
	if _, err := bson.ObjectIDFromHex(cursor.ID); err != nil {
		return notificationCursor{}, monitoring.ErrInvalidInput
	}
	return cursor, nil
}

// ListNotifications returns one page of the owner visible notifications,
// ordered by occurred_at then _id, both descending. The cursor excludes every
// record at or after the previous page position.
func (s *Store) ListNotifications(ctx context.Context, owner bson.ObjectID, filter models.NotificationFilter) (models.NotificationPage, error) {
	page := models.NotificationPage{Items: []models.Notification{}}
	if filter.Limit < 1 || filter.Limit > 100 {
		return page, monitoring.ErrInvalidInput
	}
	query := bson.M{"owner_id": owner, "status": models.NotificationStatusVisible}
	if filter.UnreadOnly {
		query["read_at"] = nil
	}
	if filter.Cursor != "" {
		last, err := decodeNotificationCursor(filter.Cursor)
		if err != nil {
			return page, err
		}
		lastID, _ := bson.ObjectIDFromHex(last.ID)
		query["$or"] = bson.A{
			bson.M{"occurred_at": bson.M{"$lt": last.At}},
			bson.M{"occurred_at": last.At, "_id": bson.M{"$lt": lastID}},
		}
	}
	cursor, err := s.notifications.Find(ctx, query, options.Find().
		SetSort(bson.D{{Key: "occurred_at", Value: -1}, {Key: "_id", Value: -1}}).
		SetLimit(int64(filter.Limit+1)))
	if err != nil {
		return page, monitoring.ErrUnavailable
	}
	var items []models.Notification
	if err := cursor.All(ctx, &items); err != nil {
		return page, monitoring.ErrUnavailable
	}
	if len(items) > filter.Limit {
		last := items[filter.Limit-1]
		next := encodeNotificationCursor(last.OccurredAt, last.ID)
		page.NextCursor = &next
		items = items[:filter.Limit]
	}
	page.Items = items
	return page, nil
}

// GetNotification returns one visible owner notification. A staging record or a
// record of another owner reads as absent.
func (s *Store) GetNotification(ctx context.Context, owner, id bson.ObjectID) (models.Notification, error) {
	var notification models.Notification
	err := s.notifications.FindOne(ctx,
		bson.M{"_id": id, "owner_id": owner, "status": models.NotificationStatusVisible}).Decode(&notification)
	return notification, storageError(err)
}

// ProductTitles resolves the user-visible title for each product ID. The
// display title wins; a missing display title falls back to the normalized
// identity title. An absent or blank title is omitted from the result. A
// storage error returns ErrUnavailable.
func (s *Store) ProductTitles(ctx context.Context, productIDs []bson.ObjectID) (map[bson.ObjectID]string, error) {
	titles := make(map[bson.ObjectID]string, len(productIDs))
	if len(productIDs) == 0 {
		return titles, nil
	}
	cursor, err := s.products.Find(ctx, bson.M{"_id": bson.M{"$in": productIDs}},
		options.Find().SetProjection(bson.M{"display_title": 1, "title_normalized": 1}))
	if err != nil {
		return nil, monitoring.ErrUnavailable
	}
	var documents []struct {
		ID           bson.ObjectID `bson:"_id"`
		DisplayTitle string        `bson:"display_title"`
		Title        string        `bson:"title_normalized"`
	}
	if err := cursor.All(ctx, &documents); err != nil {
		return nil, monitoring.ErrUnavailable
	}
	for _, document := range documents {
		title := document.DisplayTitle
		if strings.TrimSpace(title) == "" {
			title = document.Title
		}
		if strings.TrimSpace(title) != "" {
			titles[document.ID] = title
		}
	}
	return titles, nil
}

// StoreNames resolves the store name for each cause offer ID. The name comes
// from the offer source, so the store can differ from the tied best offers. An
// absent offer, an absent source, or a blank name is omitted from the result.
// A storage error returns ErrUnavailable.
func (s *Store) StoreNames(ctx context.Context, offerIDs []bson.ObjectID) (map[bson.ObjectID]string, error) {
	names := make(map[bson.ObjectID]string, len(offerIDs))
	if len(offerIDs) == 0 {
		return names, nil
	}
	cursor, err := s.offers.Find(ctx, bson.M{"_id": bson.M{"$in": offerIDs}},
		options.Find().SetProjection(bson.M{"source_id": 1}))
	if err != nil {
		return nil, monitoring.ErrUnavailable
	}
	var offers []struct {
		ID       bson.ObjectID `bson:"_id"`
		SourceID string        `bson:"source_id"`
	}
	if err := cursor.All(ctx, &offers); err != nil {
		return nil, monitoring.ErrUnavailable
	}
	sourceIDs := make([]string, 0, len(offers))
	seen := make(map[string]struct{}, len(offers))
	for _, offer := range offers {
		if offer.SourceID == "" {
			continue
		}
		if _, ok := seen[offer.SourceID]; ok {
			continue
		}
		seen[offer.SourceID] = struct{}{}
		sourceIDs = append(sourceIDs, offer.SourceID)
	}
	if len(sourceIDs) == 0 {
		return names, nil
	}
	sourceCursor, err := s.sources.Find(ctx, bson.M{"_id": bson.M{"$in": sourceIDs}},
		options.Find().SetProjection(bson.M{"store_name": 1}))
	if err != nil {
		return nil, monitoring.ErrUnavailable
	}
	var sources []struct {
		ID   string `bson:"_id"`
		Name string `bson:"store_name"`
	}
	if err := sourceCursor.All(ctx, &sources); err != nil {
		return nil, monitoring.ErrUnavailable
	}
	nameBySource := make(map[string]string, len(sources))
	for _, source := range sources {
		if strings.TrimSpace(source.Name) != "" {
			nameBySource[source.ID] = source.Name
		}
	}
	for _, offer := range offers {
		if name, ok := nameBySource[offer.SourceID]; ok {
			names[offer.ID] = name
		}
	}
	return names, nil
}

// MarkNotificationRead sets read_at only when the record is still unread, so a
// repeated call keeps the original value. A foreign or staging record is absent.
func (s *Store) MarkNotificationRead(ctx context.Context, owner, id bson.ObjectID, now time.Time) (models.Notification, error) {
	var notification models.Notification
	err := s.notifications.FindOneAndUpdate(ctx,
		bson.M{"_id": id, "owner_id": owner, "status": models.NotificationStatusVisible},
		mongo.Pipeline{bson.D{{Key: "$set", Value: bson.M{"read_at": bson.M{"$ifNull": bson.A{"$read_at", now}}}}}},
		options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&notification)
	return notification, storageError(err)
}

// MarkNotificationsRead marks only the named own unread visible records. The
// store ignores absent, already-read, staging, and other owners' IDs.
func (s *Store) MarkNotificationsRead(ctx context.Context, owner bson.ObjectID, ids []bson.ObjectID, now time.Time) (int64, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	result, err := s.notifications.UpdateMany(ctx,
		bson.M{"_id": bson.M{"$in": ids}, "owner_id": owner, "status": models.NotificationStatusVisible, "read_at": nil},
		bson.M{"$set": bson.M{"read_at": now}})
	if err != nil {
		return 0, monitoring.ErrUnavailable
	}
	return result.ModifiedCount, nil
}

// MarkAllNotificationsRead marks every own unread visible record.
func (s *Store) MarkAllNotificationsRead(ctx context.Context, owner bson.ObjectID, now time.Time) (int64, error) {
	result, err := s.notifications.UpdateMany(ctx,
		bson.M{"owner_id": owner, "status": models.NotificationStatusVisible, "read_at": nil},
		bson.M{"$set": bson.M{"read_at": now}})
	if err != nil {
		return 0, monitoring.ErrUnavailable
	}
	return result.ModifiedCount, nil
}

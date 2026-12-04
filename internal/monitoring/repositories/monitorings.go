package repositories

import (
	"context"
	"errors"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type Store struct {
	db            *mongo.Database
	products      *mongo.Collection
	records       *mongo.Collection
	rules         *mongo.Collection
	notifications *mongo.Collection
	offers        *mongo.Collection
	sources       *mongo.Collection
	audits        *AuditRepository
}

func NewStore(db *mongo.Database) *Store {
	return &Store{
		db:            db,
		products:      db.Collection("product_identities"),
		records:       db.Collection("monitorings"),
		rules:         db.Collection("alert_rules"),
		notifications: db.Collection("alert_notifications"),
		offers:        db.Collection("catalog_offers"),
		sources:       db.Collection("catalog_sources"),
		audits:        NewAuditRepository(db),
	}
}

func (s *Store) Insert(ctx context.Context, record models.Record) error {
	_, err := s.records.InsertOne(ctx, record)
	if mongo.IsDuplicateKeyError(err) {
		return monitoring.ErrDuplicate
	}
	return storageError(err)
}

func (s *Store) List(ctx context.Context, owner bson.ObjectID) ([]models.Record, error) {
	cursor, err := s.records.Find(ctx, bson.M{"owner_id": owner, "deleting": bson.M{"$ne": true}}, options.Find().
		SetSort(bson.D{{Key: "created_at", Value: -1}, {Key: "_id", Value: -1}}))
	if err != nil {
		return nil, monitoring.ErrUnavailable
	}
	var records []models.Record
	if err := cursor.All(ctx, &records); err != nil {
		return nil, monitoring.ErrUnavailable
	}
	return records, nil
}

func (s *Store) Get(ctx context.Context, owner, id bson.ObjectID) (models.Record, error) {
	var record models.Record
	err := s.records.FindOne(ctx, bson.M{"_id": id, "owner_id": owner, "deleting": bson.M{"$ne": true}}).Decode(&record)
	return record, storageError(err)
}

// UpdateActivation applies one lifecycle transition. A repeated request keeps
// the current period and version, so rules are not reset a second time.
func (s *Store) UpdateActivation(ctx context.Context, owner, id bson.ObjectID, active bool, now time.Time) (models.Record, error) {
	filter := bson.M{"_id": id, "owner_id": owner, "deleting": bson.M{"$ne": true}, "active": !active}
	update := bson.M{
		"$set": bson.M{"active": active, "updated_at": now},
		"$inc": bson.M{"lifecycle_version": int64(1)},
	}
	if active {
		update["$set"] = bson.M{"active": true, "period_started_at": now, "updated_at": now}
	}
	var record models.Record
	err := s.records.FindOneAndUpdate(ctx, filter, update,
		options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&record)
	if err == nil {
		return record, nil
	}
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return models.Record{}, storageError(err)
	}

	// The requested state may already be current. Return that record so the
	// service can still reconcile rules after an interrupted earlier request.
	err = s.records.FindOne(ctx, bson.M{"_id": id, "owner_id": owner, "deleting": bson.M{"$ne": true}}).Decode(&record)
	return record, storageError(err)
}

// BeginDeletion fences the monitoring before rules and notifications change.
func (s *Store) BeginDeletion(ctx context.Context, owner, id bson.ObjectID, now time.Time) (models.Record, error) {
	filter := bson.M{"_id": id, "owner_id": owner, "deleting": bson.M{"$ne": true}}
	update := bson.M{
		"$set": bson.M{"active": false, "deleting": true, "updated_at": now},
		"$inc": bson.M{"lifecycle_version": int64(1)},
	}
	var record models.Record
	err := s.records.FindOneAndUpdate(ctx, filter, update,
		options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&record)
	return record, storageError(err)
}

// RemoveCommittedNotification drops one commit proof after its notification is visible.
func (s *Store) RemoveCommittedNotification(ctx context.Context, monitoringID, notificationID bson.ObjectID) error {
	_, err := s.records.UpdateOne(ctx, bson.M{"_id": monitoringID},
		bson.M{"$pull": bson.M{"committed_notification_ids": notificationID}})
	return storageError(err)
}

// FinishDeletion removes only a fenced record whose cleanup has completed.
func (s *Store) FinishDeletion(ctx context.Context, id bson.ObjectID) error {
	result, err := s.records.DeleteOne(ctx, bson.M{"_id": id, "deleting": true})
	if err != nil {
		return storageError(err)
	}
	if result.DeletedCount == 0 {
		return monitoring.ErrNotFound
	}
	return nil
}

func storageError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, mongo.ErrNoDocuments):
		return monitoring.ErrNotFound
	default:
		return monitoring.ErrUnavailable
	}
}

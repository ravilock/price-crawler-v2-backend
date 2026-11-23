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
	products *mongo.Collection
	records  *mongo.Collection
}

func NewStore(db *mongo.Database) *Store {
	return &Store{
		products: db.Collection("product_identities"),
		records:  db.Collection("monitorings"),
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
	cursor, err := s.records.Find(ctx, bson.M{"owner_id": owner}, options.Find().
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
	err := s.records.FindOne(ctx, ownedRecord(owner, id)).Decode(&record)
	return record, storageError(err)
}

func (s *Store) UpdateActivation(ctx context.Context, owner, id bson.ObjectID, active bool, now time.Time) (models.Record, error) {
	var record models.Record
	// Never move the modification timestamp backwards if concurrent requests arrive out of order.
	update := bson.M{"$set": bson.M{"active": active}, "$max": bson.M{"updated_at": now}}
	err := s.records.FindOneAndUpdate(ctx, ownedRecord(owner, id), update,
		options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&record)
	return record, storageError(err)
}

func (s *Store) Delete(ctx context.Context, owner, id bson.ObjectID) error {
	result, err := s.records.DeleteOne(ctx, ownedRecord(owner, id))
	if err != nil {
		return storageError(err)
	}
	if result.DeletedCount == 0 {
		return monitoring.ErrNotFound
	}
	return nil
}

func ownedRecord(owner, id bson.ObjectID) bson.M {
	return bson.M{"_id": id, "owner_id": owner}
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

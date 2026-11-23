package services

import (
	"context"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type repository interface {
	Products(context.Context) ([]models.Product, error)
	CheckProduct(context.Context, bson.ObjectID) error
	Insert(context.Context, models.Record) error
	List(context.Context, bson.ObjectID) ([]models.Record, error)
	Get(context.Context, bson.ObjectID, bson.ObjectID) (models.Record, error)
	UpdateActivation(context.Context, bson.ObjectID, bson.ObjectID, bool, time.Time) (models.Record, error)
	Delete(context.Context, bson.ObjectID, bson.ObjectID) error
}

type Service struct {
	store repository
}

func New(store repository) *Service {
	return &Service{store: store}
}

func (s *Service) Products(ctx context.Context) ([]models.Product, error) {
	return s.store.Products(ctx)
}

func (s *Service) List(ctx context.Context, owner bson.ObjectID) ([]models.Record, error) {
	return s.store.List(ctx, owner)
}

func (s *Service) Get(ctx context.Context, owner, id bson.ObjectID) (models.Record, error) {
	return s.store.Get(ctx, owner, id)
}

func (s *Service) Delete(ctx context.Context, owner, id bson.ObjectID) error {
	return s.store.Delete(ctx, owner, id)
}

// Create is called with the owner resolved by authorized profile provisioning.
// Product and profile removal are outside this lifecycle.
func (s *Service) Create(ctx context.Context, owner, product bson.ObjectID) (models.Record, error) {
	if err := s.store.CheckProduct(ctx, product); err != nil {
		return models.Record{}, err
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	record := models.Record{
		ID: bson.NewObjectID(), OwnerID: owner, ProductID: product,
		Active: true, CreatedAt: now, UpdatedAt: now,
	}
	if err := s.store.Insert(ctx, record); err != nil {
		return models.Record{}, err
	}
	return record, nil
}

func (s *Service) SetActive(ctx context.Context, owner, id bson.ObjectID, active bool) (models.Record, error) {
	return s.store.UpdateActivation(ctx, owner, id, active, time.Now().UTC().Truncate(time.Millisecond))
}

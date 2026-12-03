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
	BeginDeletion(context.Context, bson.ObjectID, bson.ObjectID, time.Time) (models.Record, error)
	RemoveCommittedNotification(context.Context, bson.ObjectID, bson.ObjectID) error
	SyncRulesDeactivated(context.Context, bson.ObjectID, int64, time.Time) error
	ResetRulesReactivated(context.Context, bson.ObjectID, int64, time.Time, time.Time) error
	StopLiveRules(context.Context, bson.ObjectID, bson.ObjectID, time.Time) error
	MakeNotificationVisible(context.Context, bson.ObjectID) (models.Notification, error)
	FinishDeletion(context.Context, bson.ObjectID) error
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

// Delete fences the monitoring, makes committed notifications visible, stops
// every live rule with its audit, and removes the record only after cleanup.
func (s *Service) Delete(ctx context.Context, owner, id bson.ObjectID) error {
	now := time.Now().UTC().Truncate(time.Millisecond)
	record, err := s.store.BeginDeletion(ctx, owner, id, now)
	if err != nil {
		return err
	}
	for _, notificationID := range record.CommittedNotificationIDs {
		if _, err := s.store.MakeNotificationVisible(ctx, notificationID); err != nil {
			return err
		}
		if err := s.store.RemoveCommittedNotification(ctx, record.ID, notificationID); err != nil {
			return err
		}
	}
	if err := s.store.StopLiveRules(ctx, record.ID, owner, now); err != nil {
		return err
	}
	return s.store.FinishDeletion(ctx, record.ID)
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
		Active: true, PeriodStartedAt: &now, LifecycleVersion: 0,
		CreatedAt: now, UpdatedAt: now,
	}
	if err := s.store.Insert(ctx, record); err != nil {
		return models.Record{}, err
	}
	return record, nil
}

// SetActive applies the monitoring transition, then syncs every live rule.
// Reactivation resets the period, cooldown, and pending initial evaluation.
func (s *Service) SetActive(ctx context.Context, owner, id bson.ObjectID, active bool) (models.Record, error) {
	now := time.Now().UTC().Truncate(time.Millisecond)
	record, err := s.store.UpdateActivation(ctx, owner, id, active, now)
	if err != nil {
		return models.Record{}, err
	}
	// A concurrent transition can change the state before the fallback read.
	// Rules must follow the state the store returned, not the request.
	if record.Active {
		periodStartedAt := now
		if record.PeriodStartedAt != nil {
			periodStartedAt = record.PeriodStartedAt.UTC()
		}
		err = s.store.ResetRulesReactivated(ctx, record.ID, record.LifecycleVersion, periodStartedAt, now)
	} else {
		err = s.store.SyncRulesDeactivated(ctx, record.ID, record.LifecycleVersion, now)
	}
	if err != nil {
		return models.Record{}, err
	}
	return record, nil
}

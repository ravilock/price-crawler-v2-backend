package services

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type deletionRaceStore struct {
	deliveryStore
	staged  models.Notification
	removed bool
	cleared bool
}

func (s *deletionRaceStore) StageRuleNotification(context.Context, models.Rule, models.RuleEvaluation, models.PendingNotification) (bool, error) {
	return true, nil
}
func (s *deletionRaceStore) UpsertNotification(_ context.Context, n models.Notification) (models.Notification, error) {
	s.staged = n
	return n, nil
}
func (s *deletionRaceStore) MonitoringByID(context.Context, bson.ObjectID) (models.Record, error) {
	return models.Record{Active: true}, nil
}
func (s *deletionRaceStore) MarkRuleCommitted(context.Context, bson.ObjectID, string) (bool, error) {
	return false, nil
}
func (s *deletionRaceStore) RemoveStagingNotification(context.Context, bson.ObjectID, bson.ObjectID, string) error {
	s.removed = true
	return nil
}
func (s *deletionRaceStore) ClearPendingNotification(context.Context, bson.ObjectID, string, bson.ObjectID) error {
	s.cleared = true
	return nil
}

func TestDeliveryKeepsPendingWhenRuleCommitLosesRace(t *testing.T) {
	store := &deletionRaceStore{}
	rule := models.Rule{ID: bson.NewObjectID(), MonitoringID: bson.NewObjectID()}
	draft := &models.NotificationDraft{EventKey: "event", BestPriceCents: 100}
	err := NewDeliveryChannel(store).Deliver(t.Context(), rule, models.EventPoint{}, models.RuleEvaluation{Notification: draft})
	require.ErrorIs(t, err, monitoring.ErrConflict)
	require.False(t, store.removed)
	require.False(t, store.cleared)
}

type failedCleanupStore struct {
	deliveryStore
	cleanupErr error
	repaired   bool
}

func (s *failedCleanupStore) MonitoringByID(context.Context, bson.ObjectID) (models.Record, error) {
	return models.Record{}, nil
}
func (s *failedCleanupStore) RemoveStagingNotification(context.Context, bson.ObjectID, bson.ObjectID, string) error {
	return s.cleanupErr
}
func (s *failedCleanupStore) RepairRuleLifecycle(context.Context, bson.ObjectID, bson.ObjectID, string, bool, int64, *time.Time, time.Time) error {
	s.repaired = true
	return nil
}

func TestFailedCommitRetainsPendingOnCleanupError(t *testing.T) {
	store := &failedCleanupStore{cleanupErr: errors.New("cleanup failed")}
	rule, notification := models.Rule{ID: bson.NewObjectID(), MonitoringID: bson.NewObjectID()}, bson.NewObjectID()
	channel := NewDeliveryChannel(store)
	err := channel.repairFailedCommit(t.Context(), rule, notification, "event")
	require.ErrorIs(t, err, store.cleanupErr)
	require.False(t, store.repaired)
	store.cleanupErr = nil
	require.NoError(t, channel.repairFailedCommit(t.Context(), rule, notification, "event"))
	require.True(t, store.repaired)
}

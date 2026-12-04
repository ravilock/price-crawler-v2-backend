package services

import (
	"context"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type recoveryDeliveryStore struct {
	deliveryStore
	saved                     models.Notification
	monitoring                models.Record
	visible, removed, cleared bool
	stagingRemoved            bool
}

func (s *recoveryDeliveryStore) UpsertNotification(_ context.Context, n models.Notification) (models.Notification, error) {
	if s.saved.ID.IsZero() {
		s.saved = n
	}
	return s.saved, nil
}
func (s *recoveryDeliveryStore) MonitoringByID(context.Context, bson.ObjectID) (models.Record, error) {
	return s.monitoring, nil
}
func (s *recoveryDeliveryStore) MakeNotificationVisible(_ context.Context, _ bson.ObjectID) (models.Notification, error) {
	s.visible = true
	return s.saved, nil
}
func (s *recoveryDeliveryStore) RemoveCommittedNotification(context.Context, bson.ObjectID, bson.ObjectID) error {
	s.removed = true
	return nil
}
func (s *recoveryDeliveryStore) ClearPendingNotification(context.Context, bson.ObjectID, string, bson.ObjectID) error {
	s.cleared = true
	return nil
}

func TestRecoverPendingVisibleWithoutCommitID(t *testing.T) {
	id := bson.NewObjectID()
	store := &recoveryDeliveryStore{saved: models.Notification{ID: id, Status: models.NotificationStatusVisible}}
	rule := models.Rule{ID: bson.NewObjectID(), MonitoringID: bson.NewObjectID(), PendingNotification: &models.PendingNotification{NotificationID: id, EventKey: "event", OccurredAt: time.Now()}}
	require.NoError(t, NewDeliveryChannel(store).RecoverPending(t.Context(), rule, time.Now()))
	require.False(t, store.visible)
	require.True(t, store.removed)
	require.True(t, store.cleared)
}

func TestRecoverPendingCommittedAfterDeactivation(t *testing.T) {
	id := bson.NewObjectID()
	store := &recoveryDeliveryStore{monitoring: models.Record{Active: false, CommittedNotificationIDs: []bson.ObjectID{id}}}
	rule := models.Rule{ID: bson.NewObjectID(), MonitoringID: bson.NewObjectID(), PendingNotification: &models.PendingNotification{NotificationID: id, EventKey: "event", OccurredAt: time.Now()}}
	require.NoError(t, NewDeliveryChannel(store).RecoverPending(t.Context(), rule, time.Now()))
	require.True(t, store.visible)
	require.True(t, store.removed)
	require.True(t, store.cleared)
}

func TestRecoverDeletedRuleAfterRuleCommit(t *testing.T) {
	id := bson.NewObjectID()
	now := time.Now()
	store := &recoveryDeliveryStore{monitoring: models.Record{Active: true}}
	rule := models.Rule{ID: bson.NewObjectID(), MonitoringID: bson.NewObjectID(), DeletedAt: &now, PendingNotification: &models.PendingNotification{NotificationID: id, EventKey: "event", RuleCommitted: true, OccurredAt: now}}
	require.NoError(t, NewDeliveryChannel(store).RecoverPending(t.Context(), rule, now))
	require.True(t, store.visible)
	require.False(t, store.stagingRemoved)
}

func (s *recoveryDeliveryStore) AddCommittedNotification(context.Context, bson.ObjectID, int64, bson.ObjectID) (bool, error) {
	return true, nil
}
func (s *recoveryDeliveryStore) RemoveStagingNotification(context.Context, bson.ObjectID, bson.ObjectID, string) error {
	s.stagingRemoved = true
	return nil
}

func TestReconcileBeforeEveryPublicationClaim(t *testing.T) {
	var steps []string
	claims := 0
	err := processOrderedPublications(t.Context(), "last", func(context.Context) error { steps = append(steps, "reconcile"); return nil }, func(context.Context) (models.PublicationEvent, string, bool, error) {
		steps = append(steps, "claim")
		claims++
		if claims == 1 {
			return models.PublicationEvent{ID: "first"}, "token", true, nil
		}
		return models.PublicationEvent{ID: "last"}, "token", true, nil
	}, func(_ context.Context, event models.PublicationEvent, _ string) error {
		steps = append(steps, "process:"+event.ID)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, []string{"reconcile", "claim", "process:first", "reconcile", "claim", "process:last"}, steps)
}

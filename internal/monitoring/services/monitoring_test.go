package services

import (
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestCreateUsesTheVerifiedOwner(t *testing.T) {
	owner, product := bson.NewObjectID(), bson.NewObjectID()
	store := NewMockrepository(t)
	store.EXPECT().CheckProduct(mock.Anything, product).Return(nil).Once()
	store.EXPECT().Insert(mock.Anything, mock.MatchedBy(func(record models.Record) bool {
		return record.OwnerID == owner && record.ProductID == product && record.Active && !record.ID.IsZero() && !record.CreatedAt.IsZero() && record.CreatedAt.Equal(record.UpdatedAt)
	})).Return(nil).Once()
	result, err := New(store).Create(t.Context(), owner, product)
	require.NoError(t, err)
	require.Equal(t, owner, result.OwnerID)
	require.Equal(t, product, result.ProductID)
}

func TestSetActiveReactivationResetsEveryRule(t *testing.T) {
	owner, id := bson.NewObjectID(), bson.NewObjectID()
	period := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	store := NewMockrepository(t)
	store.EXPECT().UpdateActivation(mock.Anything, owner, id, true, mock.Anything).
		Return(models.Record{ID: id, OwnerID: owner, Active: true, LifecycleVersion: 4, PeriodStartedAt: &period}, nil).Once()
	store.EXPECT().ResetRulesReactivated(mock.Anything, id, int64(4), period, mock.Anything).Return(nil).Once()

	result, err := New(store).SetActive(t.Context(), owner, id, true)
	require.NoError(t, err)
	require.Equal(t, int64(4), result.LifecycleVersion)
}

func TestSetActiveDeactivationSynchronizesEveryRule(t *testing.T) {
	owner, id := bson.NewObjectID(), bson.NewObjectID()
	store := NewMockrepository(t)
	store.EXPECT().UpdateActivation(mock.Anything, owner, id, false, mock.Anything).
		Return(models.Record{ID: id, OwnerID: owner, Active: false, LifecycleVersion: 3}, nil).Once()
	store.EXPECT().SyncRulesDeactivated(mock.Anything, id, int64(3), mock.Anything).Return(nil).Once()

	result, err := New(store).SetActive(t.Context(), owner, id, false)
	require.NoError(t, err)
	require.False(t, result.Active)
}

// TestSetActiveFollowsReturnedStateAfterConcurrentTransition covers a
// fallback read that sees the state changed by another request.
func TestSetActiveFollowsReturnedStateAfterConcurrentTransition(t *testing.T) {
	owner, id := bson.NewObjectID(), bson.NewObjectID()
	period := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	store := NewMockrepository(t)
	store.EXPECT().UpdateActivation(mock.Anything, owner, id, true, mock.Anything).
		Return(models.Record{ID: id, OwnerID: owner, Active: false, LifecycleVersion: 5}, nil).Once()
	store.EXPECT().SyncRulesDeactivated(mock.Anything, id, int64(5), mock.Anything).Return(nil).Once()

	result, err := New(store).SetActive(t.Context(), owner, id, true)
	require.NoError(t, err)
	require.False(t, result.Active)

	store = NewMockrepository(t)
	store.EXPECT().UpdateActivation(mock.Anything, owner, id, false, mock.Anything).
		Return(models.Record{ID: id, OwnerID: owner, Active: true, LifecycleVersion: 6, PeriodStartedAt: &period}, nil).Once()
	store.EXPECT().ResetRulesReactivated(mock.Anything, id, int64(6), period, mock.Anything).Return(nil).Once()

	result, err = New(store).SetActive(t.Context(), owner, id, false)
	require.NoError(t, err)
	require.True(t, result.Active)
}

func TestDeleteCompletesFencedCleanup(t *testing.T) {
	owner, id := bson.NewObjectID(), bson.NewObjectID()
	first, second := bson.NewObjectID(), bson.NewObjectID()
	store := NewMockrepository(t)
	store.EXPECT().BeginDeletion(mock.Anything, owner, id, mock.Anything).
		Return(models.Record{ID: id, OwnerID: owner, Deleting: true, CommittedNotificationIDs: []bson.ObjectID{first, second}}, nil).Once()
	for _, notificationID := range []bson.ObjectID{first, second} {
		store.EXPECT().MakeNotificationVisible(mock.Anything, notificationID).Return(models.Notification{ID: notificationID}, nil).Once()
		store.EXPECT().RemoveCommittedNotification(mock.Anything, id, notificationID).Return(nil).Once()
	}
	store.EXPECT().StopLiveRules(mock.Anything, id, owner, mock.Anything).Return(nil).Once()
	store.EXPECT().FinishDeletion(mock.Anything, id).Return(nil).Once()

	require.NoError(t, New(store).Delete(t.Context(), owner, id))
}

func TestDeleteKeepsFencedRecordWhenVisibilityFails(t *testing.T) {
	owner, id := bson.NewObjectID(), bson.NewObjectID()
	notificationID := bson.NewObjectID()
	store := NewMockrepository(t)
	store.EXPECT().BeginDeletion(mock.Anything, owner, id, mock.Anything).
		Return(models.Record{ID: id, OwnerID: owner, Deleting: true, CommittedNotificationIDs: []bson.ObjectID{notificationID}}, nil).Once()
	store.EXPECT().MakeNotificationVisible(mock.Anything, notificationID).
		Return(models.Notification{}, monitoring.ErrUnavailable).Once()

	require.ErrorIs(t, New(store).Delete(t.Context(), owner, id), monitoring.ErrUnavailable)
}

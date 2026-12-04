//go:build integration

package repositories

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestPublicationEventsOrderAndLeases(t *testing.T) {
	db, admin := monitoringTestDatabases(t)
	repo := NewPublicationEventRepository(db)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Millisecond)
	product := bson.NewObjectID()
	offer := bson.NewObjectID()
	first := models.PublicationEvent{ID: "d6104a40-28a6-4cf5-ae08-0da52d8ef301", ProductID: product, OfferID: offer, CollectedAt: now, VisibleAt: now, EffectiveAt: now}
	second := models.PublicationEvent{ID: "d6104a40-28a6-4cf5-ae08-0da52d8ef302", ProductID: product, OfferID: offer, CollectedAt: now.Add(time.Second), VisibleAt: now.Add(time.Second), EffectiveAt: now.Add(time.Second)}
	t.Cleanup(func() {
		_, _ = admin.Collection("alert_publication_events").DeleteMany(context.Background(), bson.M{"product_id": product})
	})
	require.NoError(t, repo.Upsert(ctx, second, now))
	require.NoError(t, repo.Upsert(ctx, first, now))
	require.NoError(t, repo.Upsert(ctx, first, now.Add(time.Second)))
	dispatched, err := repo.ClaimDispatch(ctx, first.ID, "dispatch-1", now, now.Add(time.Minute))
	require.NoError(t, err)
	require.True(t, dispatched)
	dispatched, err = repo.ClaimDispatch(ctx, first.ID, "dispatch-2", now, now.Add(time.Minute))
	require.NoError(t, err)
	require.False(t, dispatched)
	dispatched, err = repo.ClaimDispatch(ctx, first.ID, "dispatch-2", now.Add(time.Minute), now.Add(2*time.Minute))
	require.NoError(t, err)
	require.True(t, dispatched)
	dispatched, err = repo.MarkDispatched(ctx, first.ID, "dispatch-1", now.Add(time.Minute))
	require.NoError(t, err)
	require.False(t, dispatched)
	dispatched, err = repo.MarkDispatched(ctx, first.ID, "dispatch-2", now.Add(time.Minute))
	require.NoError(t, err)
	require.True(t, dispatched)
	due, err := repo.RecoverableDispatches(ctx, now.Add(time.Minute), 100)
	require.NoError(t, err)
	require.Contains(t, due, second.ID)
	require.NotContains(t, due, first.ID)
	event, claimed, err := repo.ClaimNext(ctx, product, "token-1", now, now.Add(time.Minute))
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, first.ID, event.ID)
	_, claimed, err = repo.ClaimNext(ctx, product, "token-2", now, now.Add(time.Minute))
	require.NoError(t, err)
	require.False(t, claimed)
	event, claimed, err = repo.ClaimNext(ctx, product, "token-2", now.Add(time.Minute), now.Add(2*time.Minute))
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, first.ID, event.ID)
	done, err := repo.Complete(ctx, first.ID, "token-1", now.Add(time.Minute))
	require.NoError(t, err)
	require.False(t, done)
	done, err = repo.Complete(ctx, first.ID, "token-2", now.Add(time.Minute))
	require.NoError(t, err)
	require.True(t, done)
	event, claimed, err = repo.ClaimNext(ctx, product, "token-3", now.Add(time.Minute), now.Add(2*time.Minute))
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, second.ID, event.ID)
}

func TestPublicationEventConcurrentClaims(t *testing.T) {
	db, admin := monitoringTestDatabases(t)
	repo := NewPublicationEventRepository(db)
	now := time.Now().UTC().Truncate(time.Millisecond)
	product, offer := bson.NewObjectID(), bson.NewObjectID()
	first := models.PublicationEvent{ID: "d6104a40-28a6-4cf5-ae08-0da52d8ef303", ProductID: product, OfferID: offer, CollectedAt: now, VisibleAt: now, EffectiveAt: now}
	second := models.PublicationEvent{ID: "d6104a40-28a6-4cf5-ae08-0da52d8ef304", ProductID: product, OfferID: offer, CollectedAt: now.Add(time.Second), VisibleAt: now.Add(time.Second), EffectiveAt: now.Add(time.Second)}
	t.Cleanup(func() {
		_, _ = admin.Collection("alert_publication_events").DeleteMany(context.Background(), bson.M{"product_id": product})
	})
	require.NoError(t, repo.Upsert(t.Context(), first, now))
	require.NoError(t, repo.Upsert(t.Context(), second, now))
	type result struct {
		event   models.PublicationEvent
		claimed bool
		err     error
	}
	results := make(chan result, 2)
	start := make(chan struct{})
	var workers sync.WaitGroup
	for _, token := range []string{"one", "two"} {
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			event, claimed, err := repo.ClaimNext(t.Context(), product, token, now, now.Add(time.Minute))
			results <- result{event: event, claimed: claimed, err: err}
		}()
	}
	close(start)
	workers.Wait()
	close(results)
	claims := 0
	for item := range results {
		require.NoError(t, item.err)
		if item.claimed {
			claims++
			require.Equal(t, first.ID, item.event.ID)
		}
	}
	require.Equal(t, 1, claims)
}

func TestPublicationEventEarlierInsertDoesNotOverlapProcessing(t *testing.T) {
	db, admin := monitoringTestDatabases(t)
	repo := NewPublicationEventRepository(db)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Millisecond)
	product, offer := bson.NewObjectID(), bson.NewObjectID()
	later := models.PublicationEvent{ID: "d6104a40-28a6-4cf5-ae08-0da52d8ef305", ProductID: product, OfferID: offer, CollectedAt: now, VisibleAt: now, EffectiveAt: now}
	earlier := models.PublicationEvent{ID: "d6104a40-28a6-4cf5-ae08-0da52d8ef306", ProductID: product, OfferID: offer, CollectedAt: now.Add(-time.Second), VisibleAt: now.Add(-time.Second), EffectiveAt: now.Add(-time.Second)}
	t.Cleanup(func() {
		_, _ = admin.Collection("alert_publication_events").DeleteMany(context.Background(), bson.M{"product_id": product})
	})
	require.NoError(t, repo.Upsert(ctx, later, now))
	event, claimed, err := repo.ClaimNext(ctx, product, "later", now, now.Add(time.Minute))
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, later.ID, event.ID)
	require.NoError(t, repo.Upsert(ctx, earlier, now))
	_, claimed, err = repo.ClaimNext(ctx, product, "earlier", now, now.Add(time.Minute))
	require.NoError(t, err)
	require.False(t, claimed)
	completed, err := repo.Complete(ctx, later.ID, "later", now)
	require.NoError(t, err)
	require.True(t, completed)
	event, claimed, err = repo.ClaimNext(ctx, product, "earlier", now, now.Add(time.Minute))
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, earlier.ID, event.ID)
}

func TestPublicationEventExpiredClaimResumesBeforeEarlierInsert(t *testing.T) {
	db, admin := monitoringTestDatabases(t)
	repo := NewPublicationEventRepository(db)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Millisecond)
	product, offer := bson.NewObjectID(), bson.NewObjectID()
	later := models.PublicationEvent{ID: "d6104a40-28a6-4cf5-ae08-0da52d8ef307", ProductID: product, OfferID: offer, CollectedAt: now, VisibleAt: now, EffectiveAt: now}
	earlierTime := now.Add(-time.Second)
	earlier := models.PublicationEvent{ID: "d6104a40-28a6-4cf5-ae08-0da52d8ef308", ProductID: product, OfferID: offer, CollectedAt: earlierTime, VisibleAt: earlierTime, EffectiveAt: earlierTime}
	t.Cleanup(func() {
		_, _ = admin.Collection("alert_publication_events").DeleteMany(context.Background(), bson.M{"product_id": product})
	})
	require.NoError(t, repo.Upsert(ctx, later, now))
	_, claimed, err := repo.ClaimNext(ctx, product, "old-owner", now, now.Add(time.Minute))
	require.NoError(t, err)
	require.True(t, claimed)
	require.NoError(t, repo.Upsert(ctx, earlier, now))
	resumed, claimed, err := repo.ClaimNext(ctx, product, "new-owner", now.Add(time.Minute), now.Add(2*time.Minute))
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, later.ID, resumed.ID, "takeover must finish the existing work before the later insertion")
	completed, err := repo.Complete(ctx, later.ID, "old-owner", now.Add(time.Minute))
	require.NoError(t, err)
	require.False(t, completed, "an expired owner cannot complete a newer claim")
}

// TestPublicationEventClaimFencesOneProcessingPerProduct proves the unique
// processing index blocks a stale reader from claiming a second event while an
// earlier event is in flight for the same product.
func TestPublicationEventClaimFencesOneProcessingPerProduct(t *testing.T) {
	db, admin := monitoringTestDatabases(t)
	repo := NewPublicationEventRepository(db)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Millisecond)
	product, offer := bson.NewObjectID(), bson.NewObjectID()
	first := models.PublicationEvent{ID: "d6104a40-28a6-4cf5-ae08-0da52d8ef309", ProductID: product, OfferID: offer, CollectedAt: now, VisibleAt: now, EffectiveAt: now}
	second := models.PublicationEvent{ID: "d6104a40-28a6-4cf5-ae08-0da52d8ef310", ProductID: product, OfferID: offer, CollectedAt: now.Add(time.Second), VisibleAt: now.Add(time.Second), EffectiveAt: now.Add(time.Second)}
	t.Cleanup(func() {
		_, _ = admin.Collection("alert_publication_events").DeleteMany(context.Background(), bson.M{"product_id": product})
	})
	_, err := admin.Collection("alert_publication_events").Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "product_id", Value: 1}},
		Options: options.Index().SetName("uq_alert_pub_events_processing_product").SetUnique(true).SetPartialFilterExpression(bson.M{"status": models.PublicationEventStatusProcessing}),
	})
	require.NoError(t, err)
	require.NoError(t, repo.Upsert(ctx, first, now))
	require.NoError(t, repo.Upsert(ctx, second, now))

	claimedEvent, claimed, err := repo.ClaimNext(ctx, product, "first", now, now.Add(time.Minute))
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, first.ID, claimedEvent.ID)

	// Simulate a reader that saw no processing event before the first claim and
	// now tries to claim the second pending event directly.
	_, claimed, err = repo.claim(ctx, bson.M{"_id": second.ID, "status": models.PublicationEventStatusPending}, "stale", now, now.Add(time.Minute))
	require.NoError(t, err)
	require.False(t, claimed, "the processing index must block an overlapping product claim")

	completed, err := repo.Complete(ctx, first.ID, "first", now)
	require.NoError(t, err)
	require.True(t, completed)
	secondEvent, claimed, err := repo.ClaimNext(ctx, product, "second", now, now.Add(time.Minute))
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, second.ID, secondEvent.ID)
}

// TestPublicationEventRetriesUnfinishedSent proves the worker re-dispatches an
// event that was sent but never completed. It waits out the retry window, then
// claims the same event ID. The stored time is the wait measure (T077).
func TestPublicationEventRetriesUnfinishedSent(t *testing.T) {
	db, admin := monitoringTestDatabases(t)
	repo := NewPublicationEventRepository(db)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Millisecond)
	product, offer := bson.NewObjectID(), bson.NewObjectID()
	sent := models.PublicationEvent{ID: "d6104a40-28a6-4cf5-ae08-0da52d8ef320", ProductID: product, OfferID: offer, CollectedAt: now, VisibleAt: now, EffectiveAt: now}
	t.Cleanup(func() {
		_, _ = admin.Collection("alert_publication_events").DeleteMany(context.Background(), bson.M{"product_id": product})
	})
	require.NoError(t, repo.Upsert(ctx, sent, now))
	claimed, err := repo.ClaimDispatch(ctx, sent.ID, "first", now, now.Add(30*time.Second))
	require.NoError(t, err)
	require.True(t, claimed)
	done, err := repo.MarkDispatched(ctx, sent.ID, "first", now)
	require.NoError(t, err)
	require.True(t, done)

	// A sent event stays out of recovery and out of a claim inside the window.
	due, err := repo.RecoverableDispatches(ctx, now, 100)
	require.NoError(t, err)
	require.NotContains(t, due, sent.ID)
	claimed, err = repo.ClaimDispatch(ctx, sent.ID, "second", now.Add(30*time.Second), now.Add(time.Minute))
	require.NoError(t, err)
	require.False(t, claimed)

	// After the window, recovery lists the event and a retry claims the same ID.
	later := now.Add(publicationDispatchRetryWindow + time.Second)
	due, err = repo.RecoverableDispatches(ctx, later, 100)
	require.NoError(t, err)
	require.Contains(t, due, sent.ID)
	claimed, err = repo.ClaimDispatch(ctx, sent.ID, "third", later, later.Add(30*time.Second))
	require.NoError(t, err)
	require.True(t, claimed)
}

// TestPublicationEventDispatchLeaseBlocksActiveClaim proves an active claiming
// lease hides the event from recovery, and an expired lease exposes it.
func TestPublicationEventDispatchLeaseBlocksActiveClaim(t *testing.T) {
	db, admin := monitoringTestDatabases(t)
	repo := NewPublicationEventRepository(db)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Millisecond)
	product, offer := bson.NewObjectID(), bson.NewObjectID()
	event := models.PublicationEvent{ID: "d6104a40-28a6-4cf5-ae08-0da52d8ef321", ProductID: product, OfferID: offer, CollectedAt: now, VisibleAt: now, EffectiveAt: now}
	t.Cleanup(func() {
		_, _ = admin.Collection("alert_publication_events").DeleteMany(context.Background(), bson.M{"product_id": product})
	})
	require.NoError(t, repo.Upsert(ctx, event, now))

	// A pending event is always recoverable.
	due, err := repo.RecoverableDispatches(ctx, now, 100)
	require.NoError(t, err)
	require.Contains(t, due, event.ID)

	claimed, err := repo.ClaimDispatch(ctx, event.ID, "owner", now, now.Add(30*time.Second))
	require.NoError(t, err)
	require.True(t, claimed)
	due, err = repo.RecoverableDispatches(ctx, now.Add(time.Second), 100)
	require.NoError(t, err)
	require.NotContains(t, due, event.ID, "an active lease hides the event")
	due, err = repo.RecoverableDispatches(ctx, now.Add(31*time.Second), 100)
	require.NoError(t, err)
	require.Contains(t, due, event.ID, "an expired lease exposes the event")
}

// TestPublicationEventClaimsEarliestPendingInOneOperation proves the pending
// claim selects the earliest event in one sorted operation. A stale read cannot
// skip an earlier event that appears before the claim.
func TestPublicationEventClaimsEarliestPendingInOneOperation(t *testing.T) {
	db, admin := monitoringTestDatabases(t)
	repo := NewPublicationEventRepository(db)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Millisecond)
	product, offer := bson.NewObjectID(), bson.NewObjectID()
	later := models.PublicationEvent{ID: "d6104a40-28a6-4cf5-ae08-0da52d8ef313", ProductID: product, OfferID: offer, CollectedAt: now, VisibleAt: now, EffectiveAt: now}
	earlier := models.PublicationEvent{ID: "d6104a40-28a6-4cf5-ae08-0da52d8ef314", ProductID: product, OfferID: offer, CollectedAt: now.Add(-time.Second), VisibleAt: now.Add(-time.Second), EffectiveAt: now.Add(-time.Second)}
	t.Cleanup(func() {
		_, _ = admin.Collection("alert_publication_events").DeleteMany(context.Background(), bson.M{"product_id": product})
	})
	require.NoError(t, repo.Upsert(ctx, later, now))
	require.NoError(t, repo.Upsert(ctx, earlier, now))
	claimed, ok, err := repo.claimEarliestPending(ctx, product, "token", now, now.Add(time.Minute))
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, earlier.ID, claimed.ID, "one operation must claim the earliest pending event")
}

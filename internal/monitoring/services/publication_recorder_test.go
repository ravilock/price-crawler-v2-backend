package services

import (
	"context"
	"errors"
	"testing"
	"time"

	catalogmodels "github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type recorderStore struct {
	event          models.PublicationEvent
	sent, released bool
}

func (s *recorderStore) Upsert(_ context.Context, event models.PublicationEvent, _ time.Time) error {
	s.event = event
	return nil
}
func (s *recorderStore) ClaimDispatch(context.Context, string, string, time.Time, time.Time) (bool, error) {
	return true, nil
}
func (s *recorderStore) MarkDispatched(context.Context, string, string, time.Time) (bool, error) {
	s.sent = true
	return true, nil
}
func (s *recorderStore) ReleaseDispatch(context.Context, string, string, time.Time) (bool, error) {
	s.released = true
	return true, nil
}

type recorderPublisher struct {
	err     error
	key, id string
}

func (p *recorderPublisher) Publish(_ context.Context, key, id string) error {
	p.key, p.id = key, id
	return p.err
}

func TestPublicationRecorderDispatch(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	product, offer := bson.NewObjectID(), bson.NewObjectID()
	store, publisher := &recorderStore{}, &recorderPublisher{}
	recorder := &PublicationEventDispatcher{events: store, publisher: publisher, now: func() time.Time { return now }, productForOffer: func(context.Context, bson.ObjectID) (bson.ObjectID, error) { return product, nil }}
	decision := catalogmodels.PublicationDecision{ID: "1234", OfferID: offer, CollectedAt: now.Add(-time.Hour), DecidedAt: now}
	require.NoError(t, recorder.RecordPublication(context.Background(), decision))
	require.Equal(t, product, store.event.ProductID)
	require.Equal(t, now, store.event.EffectiveAt)
	require.Equal(t, now, store.event.VisibleAt)
	require.Equal(t, "publication.alert", publisher.key)
	require.Equal(t, decision.ID, publisher.id)
	require.True(t, store.sent)
	publisher.err = errors.New("unavailable")
	store.sent = false
	require.Error(t, recorder.RecordPublication(context.Background(), decision))
	require.True(t, store.released)
	require.False(t, store.sent)
}

func TestPublicationRecorderSavesWithoutPublisher(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	store := &recorderStore{}
	product := bson.NewObjectID()
	recorder := &PublicationEventDispatcher{events: store, now: func() time.Time { return now }, productForOffer: func(context.Context, bson.ObjectID) (bson.ObjectID, error) { return product, nil }}
	decision := catalogmodels.PublicationDecision{ID: "1234", OfferID: bson.NewObjectID(), CollectedAt: now, DecidedAt: now.Add(-time.Hour)}
	require.NoError(t, recorder.RecordPublication(context.Background(), decision))
	require.Equal(t, decision.DecidedAt, store.event.VisibleAt)
	require.Equal(t, now, store.event.EffectiveAt)
	require.False(t, store.sent)
}

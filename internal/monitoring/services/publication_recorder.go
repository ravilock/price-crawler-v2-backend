package services

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"time"

	catalogmodels "github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	catalogservices "github.com/ravilock/price-crawler-v2-backend/internal/catalog/services"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/repositories"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

type publicationEventStore interface {
	Upsert(context.Context, models.PublicationEvent, time.Time) error
	ClaimDispatch(context.Context, string, string, time.Time, time.Time) (bool, error)
	MarkDispatched(context.Context, string, string, time.Time) (bool, error)
	ReleaseDispatch(context.Context, string, string, time.Time) (bool, error)
}

type PublicationPublisher interface {
	Publish(context.Context, string, string) error
}

// PublicationEventDispatcher stores and dispatches publication events.
type PublicationEventDispatcher struct {
	events          publicationEventStore
	publisher       PublicationPublisher
	productForOffer func(context.Context, bson.ObjectID) (bson.ObjectID, error)
	now             func() time.Time
}

func NewPublicationEventRecorder(db *mongo.Database, publisher PublicationPublisher) *PublicationEventDispatcher {
	return &PublicationEventDispatcher{
		events: repositories.NewPublicationEventRepository(db), publisher: publisher,
		now: func() time.Time { return time.Now().UTC().Truncate(time.Millisecond) },
		productForOffer: func(ctx context.Context, offerID bson.ObjectID) (bson.ObjectID, error) {
			var offer struct {
				Link struct {
					ProductID bson.ObjectID `bson:"product_id"`
				} `bson:"link"`
			}
			if err := db.Collection("catalog_offers").FindOne(ctx, bson.M{"_id": offerID}).Decode(&offer); err != nil {
				if errors.Is(err, mongo.ErrNoDocuments) {
					return bson.NilObjectID, monitoring.ErrNotFound
				}
				return bson.NilObjectID, monitoring.ErrUnavailable
			}
			if offer.Link.ProductID.IsZero() {
				return bson.NilObjectID, monitoring.ErrNotFound
			}
			return offer.Link.ProductID, nil
		},
	}
}

// RecordPublication saves the event before it sends the queue reference.
func (r *PublicationEventDispatcher) RecordPublication(ctx context.Context, decision catalogmodels.PublicationDecision) error {
	product, err := r.productForOffer(ctx, decision.OfferID)
	if err != nil {
		return err
	}
	effective := decision.DecidedAt
	if decision.CollectedAt.After(effective) {
		effective = decision.CollectedAt
	}
	event := models.PublicationEvent{ID: decision.ID, OfferID: decision.OfferID, ProductID: product, CollectedAt: decision.CollectedAt, VisibleAt: decision.DecidedAt, EffectiveAt: effective}
	if err := r.events.Upsert(ctx, event, r.now()); err != nil {
		return err
	}
	return r.Dispatch(ctx, event.ID)
}

// Dispatch sends a saved event after claiming its dispatch lease.
func (r *PublicationEventDispatcher) Dispatch(ctx context.Context, id string) error {
	if r.publisher == nil {
		return nil
	}
	tokenBytes := make([]byte, 16)
	if _, err := rand.Read(tokenBytes); err != nil {
		return err
	}
	token := hex.EncodeToString(tokenBytes)
	now := r.now()
	claimed, err := r.events.ClaimDispatch(ctx, id, token, now, now.Add(30*time.Second))
	if err != nil || !claimed {
		return err
	}
	if err := r.publisher.Publish(ctx, catalogservices.JobRoutingPublicationAlert, id); err != nil {
		_, releaseErr := r.events.ReleaseDispatch(context.Background(), id, token, r.now())
		return errors.Join(err, releaseErr)
	}
	_, err = r.events.MarkDispatched(ctx, id, token, r.now())
	return err
}

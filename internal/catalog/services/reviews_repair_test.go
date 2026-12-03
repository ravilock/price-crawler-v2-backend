package services

import (
	"context"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type approvalPublicationStore struct {
	reviewStore
	publications []models.PublicationDecision
}

func (s *approvalPublicationStore) PublishObservation(_ context.Context, decision models.PublicationDecision) error {
	s.publications = append(s.publications, decision)
	return nil
}

func TestApprovalRepairPreservesPublishingDecisionTime(t *testing.T) {
	decidedAt := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	retriedAt := decidedAt.Add(3 * time.Hour)
	store := &approvalPublicationStore{}
	service := NewReviewService(store, nil)
	review := models.ReviewRecord{
		Kind:              models.ReviewKindAnomaly,
		ObservationID:     "b6fcd5da-fbbc-4d96-897c-318282e43042",
		OfferID:           bson.NewObjectID(),
		CollectedAt:       decidedAt.Add(-time.Hour),
		DecidedAt:         decidedAt,
		PublicationEffect: models.PublicationEffectCurrent,
	}
	require.NoError(t, service.applyApproval(context.Background(), review, bson.NewObjectID(), retriedAt))
	require.Len(t, store.publications, 1)
	require.Equal(t, decidedAt, store.publications[0].DecidedAt)
}

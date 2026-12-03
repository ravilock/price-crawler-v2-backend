package services

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type capturePublicationRecorder struct {
	decisions []models.PublicationDecision
	err       error
}

func (r *capturePublicationRecorder) RecordPublication(_ context.Context, decision models.PublicationDecision) error {
	r.decisions = append(r.decisions, decision)
	return r.err
}

func TestRecordDirectPublication(t *testing.T) {
	recorder := &capturePublicationRecorder{}
	service := &CollectionService{}
	service.SetPublicationEventRecorder(recorder)
	now := time.Now().UTC()
	accepted := models.PublicationDecision{ID: "accepted", Decision: "published", Reason: "accepted", DecidedAt: now}
	require.NoError(t, service.recordPublication(context.Background(), accepted))
	require.Equal(t, []models.PublicationDecision{accepted}, recorder.decisions)
	require.NoError(t, service.recordPublication(context.Background(), models.PublicationDecision{Decision: "held"}))
	require.NoError(t, service.recordPublication(context.Background(), models.PublicationDecision{Decision: "published", Reason: "approved"}))
	require.Len(t, recorder.decisions, 1)
	recorder.err = errors.New("store failed")
	require.Error(t, service.recordPublication(context.Background(), accepted))
}

func TestRecordOnlyCurrentApproval(t *testing.T) {
	decided := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	store := &approvalPublicationStore{}
	service := NewReviewService(store, nil)
	recorder := &capturePublicationRecorder{}
	service.SetPublicationEventRecorder(recorder)
	review := models.ReviewRecord{Kind: models.ReviewKindAnomaly, ObservationID: "observation", OfferID: bson.NewObjectID(), CollectedAt: decided.Add(-time.Hour), DecidedAt: decided, PublicationEffect: models.PublicationEffectCurrent}
	require.NoError(t, service.applyApproval(context.Background(), review, bson.NewObjectID(), decided.Add(time.Hour)))
	require.Len(t, recorder.decisions, 1)
	require.Equal(t, decided, recorder.decisions[0].DecidedAt)
	review.PublicationEffect = models.PublicationEffectHistoryOnly
	require.NoError(t, service.applyApproval(context.Background(), review, bson.NewObjectID(), decided.Add(time.Hour)))
	require.Len(t, recorder.decisions, 1)
	recorder.err = errors.New("store failed")
	review.PublicationEffect = models.PublicationEffectCurrent
	require.Error(t, service.applyApproval(context.Background(), review, bson.NewObjectID(), decided.Add(time.Hour)))
}

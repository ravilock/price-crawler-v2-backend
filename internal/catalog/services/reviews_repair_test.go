package services

import (
	"context"
	"encoding/json"
	"errors"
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

// previewStore returns one saved review and its bounded observation facts.
type previewStore struct {
	reviewStore
	record         models.ReviewRecord
	getErr         error
	observation    models.ReviewObservation
	observationErr error
}

func (s *previewStore) GetReviewWithContext(context.Context, string) (models.ReviewWithContext, error) {
	return models.ReviewWithContext{ReviewRecord: s.record}, nil
}

func (s *previewStore) GetReview(context.Context, string) (models.ReviewRecord, error) {
	return s.record, s.getErr
}

func (s *previewStore) ObservationForReview(context.Context, string, bson.ObjectID) (models.ReviewObservation, error) {
	return s.observation, s.observationErr
}

func previewReviewRecord() models.ReviewRecord {
	return models.ReviewRecord{
		ID: "00000000-0000-4000-8000-000000000001", Kind: models.ReviewKindIdentity,
		OfferID: bson.NewObjectID(), ObservationID: "00000000-0000-4000-8000-000000000002",
		Status: models.ReviewStatusPending, Reason: "review",
	}
}

func TestReviewPreviewIncludesAvailableFields(t *testing.T) {
	collected := time.Date(2026, 12, 4, 9, 0, 0, 0, time.UTC)
	price := int64(7990)
	record := previewReviewRecord()
	store := &previewStore{
		record: record,
		observation: models.ReviewObservation{
			ID: record.ObservationID, CollectedAt: collected, Availability: "available",
			IdentityEvidence: models.ReviewObservationIdentity{
				Title: "Filamento PLA", GTIN: "00012345600012", Brand: "Marca", Model: "PLA-1KG",
				Variant: "azul", Packaging: "unidade", UnitCount: 1,
			},
			PriceCents: &price, PaymentCondition: "pix",
		},
	}

	review, err := NewReviewService(store, nil).GetReview(context.Background(), record.ID)
	require.NoError(t, err)
	require.NotNil(t, review.ObservationPreview)
	preview := review.ObservationPreview
	require.NotNil(t, preview.Identity)
	require.Equal(t, "Filamento PLA", preview.Identity.Title)
	require.Equal(t, "00012345600012", preview.Identity.GTIN)
	require.Equal(t, "Marca", preview.Identity.Brand)
	require.Equal(t, "PLA-1KG", preview.Identity.Model)
	require.NotNil(t, preview.Identity.Variant)
	require.Equal(t, "azul", preview.Identity.Variant.Description)
	require.NotNil(t, preview.Identity.Packaging)
	require.Equal(t, "unidade", preview.Identity.Packaging.Description)
	require.EqualValues(t, 1, preview.Identity.Packaging.UnitCount)
	require.Equal(t, "available", preview.Availability)
	require.NotNil(t, preview.CollectedAt)
	require.Equal(t, collected, preview.CollectedAt.UTC())
	require.NotNil(t, preview.Price)
	require.EqualValues(t, 7990, preview.Price.AmountCents)
	require.Equal(t, "BRL", preview.Price.Currency)
	require.Equal(t, "pix", preview.Price.PaymentCondition)
}

func TestReviewPreviewMissingObservationStaysAccessible(t *testing.T) {
	record := previewReviewRecord()
	store := &previewStore{record: record, observationErr: models.ErrRecordMissing}

	review, err := NewReviewService(store, nil).GetReview(context.Background(), record.ID)
	require.NoError(t, err)
	require.Equal(t, record.ID, review.ID)
	require.Nil(t, review.ObservationPreview)
}

func TestReviewPreviewOmitsRawEvidenceAndCredentials(t *testing.T) {
	price := int64(1000)
	record := previewReviewRecord()
	store := &previewStore{
		record: record,
		observation: models.ReviewObservation{
			ID: record.ObservationID, CollectedAt: time.Now().UTC(), Availability: "available",
			IdentityEvidence: models.ReviewObservationIdentity{Brand: "Marca"},
			PriceCents:       &price, PaymentCondition: "cash",
		},
	}

	review, err := NewReviewService(store, nil).GetReview(context.Background(), record.ID)
	require.NoError(t, err)
	encoded, err := json.Marshal(review)
	require.NoError(t, err)
	body := string(encoded)
	require.Contains(t, body, `"observationPreview"`)
	for _, forbidden := range []string{"evidence", "credential", "secret", "actor", "raw", "signal"} {
		require.NotContains(t, body, forbidden)
	}
}

func TestReviewPreviewOmitsEmptyIdentity(t *testing.T) {
	record := previewReviewRecord()
	store := &previewStore{
		record: record,
		observation: models.ReviewObservation{
			ID: record.ObservationID, CollectedAt: time.Now().UTC(), Availability: "unavailable",
		},
	}

	review, err := NewReviewService(store, nil).GetReview(context.Background(), record.ID)
	require.NoError(t, err)
	require.NotNil(t, review.ObservationPreview)
	require.Nil(t, review.ObservationPreview.Identity)
	encoded, err := json.Marshal(review)
	require.NoError(t, err)
	require.NotContains(t, string(encoded), `"identity":{`)
	require.Contains(t, string(encoded), `"availability":"unavailable"`)
}

func TestReviewPreviewStorageErrorReturnsError(t *testing.T) {
	record := previewReviewRecord()
	store := &previewStore{record: record, observationErr: errors.New("private storage details")}

	_, err := NewReviewService(store, nil).GetReview(context.Background(), record.ID)
	require.Error(t, err)
}

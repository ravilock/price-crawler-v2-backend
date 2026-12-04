package services

import (
	"context"
	"errors"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// catalogChangeRecovery flushes the staged audits on changed products and
// offers.
type catalogChangeRecovery interface {
	RecoverPending(context.Context, int) (int, error)
}

// RecoverCatalogChangeAudits saves each staged catalog audit, then clears the
// staged entry only after its audit exists. A missing store is a no-op.
func RecoverCatalogChangeAudits(ctx context.Context, store catalogChangeRecovery, limit int) (int, error) {
	if store == nil {
		return 0, nil
	}
	return store.RecoverPending(ctx, limit)
}

func (s *CollectionService) setRecovering(key string, active bool) {
	s.activityMu.Lock()
	defer s.activityMu.Unlock()
	if s.recovering == nil {
		s.recovering = make(map[string]bool)
	}
	if active {
		s.recovering[key] = true
	} else {
		delete(s.recovering, key)
	}
}

func (s *CollectionService) CollectionStatus(ctx context.Context, rawOfferID, requestID string) (CollectionResult, error) {
	offerID, err := bson.ObjectIDFromHex(rawOfferID)
	if err != nil || !observationID.MatchString(requestID) {
		return CollectionResult{}, &CollectionError{Code: "invalid_input"}
	}
	attempt, err := s.repository.Attempt(ctx, requestID, &offerID)
	if errors.Is(err, models.ErrRecordMissing) {
		return CollectionResult{}, &CollectionError{Code: "collection_not_found"}
	}
	if err != nil {
		return CollectionResult{}, &CollectionError{Code: "temporarily_unavailable"}
	}
	result, err := s.savedResult(ctx, offerID, attempt, false)
	if err != nil {
		return CollectionResult{}, &CollectionError{Code: "temporarily_unavailable"}
	}
	return result, nil
}

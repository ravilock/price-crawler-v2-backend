package catalog

import (
	"context"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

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
	var attempt collectionAttempt
	err = s.db.Collection("collection_attempts").FindOne(ctx, bson.M{"_id": requestID, "offer_id": offerID}).Decode(&attempt)
	if errors.Is(err, mongo.ErrNoDocuments) {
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

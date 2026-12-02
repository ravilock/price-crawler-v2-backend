package services

import (
	"context"
	"errors"
	"math/big"
	"sort"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// holdPrice applies the 20% threshold to earlier published prices.
// The caller supplies at most the seven most recent eligible prices.
func holdPrice(candidate int64, earlier []int64) bool {
	if len(earlier) < 5 {
		return false
	}
	prices := append([]int64(nil), earlier...)
	sort.Slice(prices, func(i, j int) bool { return prices[i] < prices[j] })
	middle := len(prices) / 2
	// Compare 5*candidate with 4*median without rounding or overflow.
	left := new(big.Int).Mul(big.NewInt(candidate), big.NewInt(10))
	medianTwice := new(big.Int).SetInt64(prices[middle])
	if len(prices)%2 == 0 {
		medianTwice.Add(medianTwice, big.NewInt(prices[middle-1]))
	} else {
		medianTwice.Mul(medianTwice, big.NewInt(2))
	}
	right := medianTwice.Mul(medianTwice, big.NewInt(4))
	return left.Cmp(right) <= 0
}

// publicationObservation contains only the fields needed for the decision.
type publicationObservation = models.PublicationObservation

type publicationDecision = models.PublicationDecision

type publicationRepository interface {
	Find(context.Context, string) (publicationDecision, error)
	Observation(context.Context, string, bson.ObjectID) (publicationObservation, error)
	PriorPrices(context.Context, bson.ObjectID, publicationObservation) ([]int64, error)
	Insert(context.Context, publicationDecision) error
}

func decidePublication(ctx context.Context, repository publicationRepository, requestID string, offerID bson.ObjectID, now time.Time) (publicationDecision, error) {
	saved, err := repository.Find(ctx, requestID)
	if err == nil {
		if saved.OfferID != offerID {
			return publicationDecision{}, ErrInvalidInput
		}
		return saved, nil
	}
	if !errors.Is(err, models.ErrRecordMissing) {
		return publicationDecision{}, err
	}
	candidate, err := repository.Observation(ctx, requestID, offerID)
	if err != nil {
		return publicationDecision{}, err
	}
	result := publicationDecision{ID: requestID, OfferID: offerID, CollectedAt: candidate.CollectedAt, DecidedAt: now.UTC(), Decision: "published", Reason: "accepted"}
	if candidate.PriceCents != nil {
		prices, err := repository.PriorPrices(ctx, offerID, candidate)
		if err != nil {
			return publicationDecision{}, err
		}
		if holdPrice(*candidate.PriceCents, prices) {
			result.Decision, result.Reason = "held", "price_drop"
		}
	}
	err = repository.Insert(ctx, result)
	if err == nil {
		return result, nil
	}
	// A read resolves a duplicate write or a response that did not arrive.
	if saved, readErr := repository.Find(ctx, requestID); readErr == nil && saved.OfferID == offerID {
		return saved, nil
	}
	return publicationDecision{}, err
}

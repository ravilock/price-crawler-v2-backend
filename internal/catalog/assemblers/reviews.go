package assemblers

import (
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
)

// Review renders one private review for the operator. It never exposes the
// raw evidence and keeps the original collection time.
func Review(record models.ReviewRecord) catalog.Review {
	view := catalog.Review{
		ID:                record.ID,
		Kind:              record.Kind,
		OfferID:           record.OfferID.Hex(),
		Status:            record.Status,
		Reason:            record.Reason,
		ObservationID:     record.ObservationID,
		PublicationEffect: record.PublicationEffect,
	}
	if record.ProductID != nil {
		view.ProductID = record.ProductID.Hex()
	}
	if !record.CollectedAt.IsZero() {
		collected := record.CollectedAt.UTC()
		view.CollectedAt = &collected
	}
	if !record.DecidedAt.IsZero() {
		decided := record.DecidedAt.UTC()
		view.DecidedAt = &decided
	}
	return view
}

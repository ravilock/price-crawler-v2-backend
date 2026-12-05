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

// ObservationPreview renders the bounded observation facts for a review
// detail. It never exposes raw evidence or actor identifiers. A missing
// identity section is omitted.
func ObservationPreview(observation models.ReviewObservation) *catalog.ObservationPreview {
	preview := &catalog.ObservationPreview{
		Identity:     observationIdentity(observation.IdentityEvidence),
		Availability: observation.Availability,
	}
	if !observation.CollectedAt.IsZero() {
		collected := observation.CollectedAt.UTC()
		preview.CollectedAt = &collected
	}
	if observation.PriceCents != nil {
		preview.Price = &catalog.Price{AmountCents: *observation.PriceCents, Currency: "BRL", PaymentCondition: observation.PaymentCondition}
	}
	return preview
}

// observationIdentity renders the saved identity evidence. It returns nil when
// no identity field is present, so an anomaly review omits an empty object.
func observationIdentity(evidence models.ReviewObservationIdentity) *catalog.ObservationIdentity {
	identity := &catalog.ObservationIdentity{
		Title: evidence.Title,
		GTIN:  evidence.GTIN,
		Brand: evidence.Brand,
		Model: evidence.Model,
	}
	if evidence.Variant != "" {
		identity.Variant = &catalog.Variant{Description: evidence.Variant}
	}
	if evidence.Packaging != "" || evidence.UnitCount > 0 {
		identity.Packaging = &catalog.Packaging{Description: evidence.Packaging, UnitCount: evidence.UnitCount}
	}
	if identity.Title == "" && identity.GTIN == "" && identity.Brand == "" && identity.Model == "" &&
		identity.Variant == nil && identity.Packaging == nil {
		return nil
	}
	return identity
}

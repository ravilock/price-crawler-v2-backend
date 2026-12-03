package services

import (
	"strings"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
)

// matchIdentity validates one manual identity decision against the canonical
// product. FR-008 requires a valid GTIN or exact normalized brand and model,
// and it requires exact agreement on variant and package.
func matchIdentity(product productDocument, input catalog.ReviewDecisionInput) (models.ObservedIdentity, error) {
	observed := models.ObservedIdentity{
		GTIN:      strings.TrimSpace(input.ObservedGTIN),
		Brand:     normalizeText(input.ObservedBrand),
		Model:     normalizeText(input.ObservedModel),
		Variant:   normalizeText(input.ObservedVariant.Description),
		Packaging: normalizeText(input.ObservedPackaging.Description),
		UnitCount: input.ObservedPackaging.UnitCount,
	}
	switch input.EvidenceMethod {
	case "gtin":
		if !validGTIN(input.ObservedGTIN) {
			return models.ObservedIdentity{}, &catalog.OfferValidationError{Fields: map[string]string{"observedGtin": "format"}}
		}
		if !validGTIN(product.GTIN) {
			return models.ObservedIdentity{}, &catalog.OfferValidationError{Fields: map[string]string{"productId": "format"}}
		}
		if observed.GTIN != product.GTIN {
			return models.ObservedIdentity{}, catalog.ErrIdentityMismatch
		}
	case "brand_model":
		fields := make(map[string]string)
		if observed.Brand == "" {
			fields["observedBrand"] = "required"
		}
		if observed.Model == "" {
			fields["observedModel"] = "required"
		}
		if normalizeText(product.Brand) == "" || normalizeText(product.Model) == "" {
			fields["productId"] = "format"
		}
		if len(fields) != 0 {
			return models.ObservedIdentity{}, &catalog.OfferValidationError{Fields: fields}
		}
		if observed.Brand != normalizeText(product.Brand) || observed.Model != normalizeText(product.Model) {
			return models.ObservedIdentity{}, catalog.ErrIdentityMismatch
		}
	default:
		return models.ObservedIdentity{}, &catalog.OfferValidationError{Fields: map[string]string{"evidenceMethod": "format"}}
	}
	fields := make(map[string]string)
	if observed.Variant == "" {
		fields["observedVariant.description"] = "required"
	}
	if observed.Packaging == "" {
		fields["observedPackaging.description"] = "required"
	}
	if observed.UnitCount < 1 {
		fields["observedPackaging.unitCount"] = "unit_count"
	}
	if len(fields) != 0 {
		return models.ObservedIdentity{}, &catalog.OfferValidationError{Fields: fields}
	}
	if observed.Variant != normalizeText(product.Variant.Description) ||
		observed.Packaging != normalizeText(product.Packaging.Description) ||
		observed.UnitCount != product.Packaging.UnitCount {
		return models.ObservedIdentity{}, catalog.ErrIdentityMismatch
	}
	return observed, nil
}

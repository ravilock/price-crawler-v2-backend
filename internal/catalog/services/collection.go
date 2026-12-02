package services

import "github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"

// collectedIdentity contains identifiers read from the source page.
type collectedIdentity = models.CollectedIdentity

// collectedIdentityError distinguishes missing identifiers from conflicts.
func collectedIdentityError(product productDocument, link offerLink, observed collectedIdentity) string {
	switch link.EvidenceMethod {
	case "gtin":
		if !validGTIN(observed.GTIN) {
			return "identity_missing"
		}
		if observed.GTIN != link.GTIN {
			return "identity_mismatch"
		}
	case "brand_model":
		if normalizeText(observed.Brand) == "" || normalizeText(observed.Model) == "" {
			return "identity_missing"
		}
		if normalizeText(observed.Brand) != link.Brand || normalizeText(observed.Model) != link.Model {
			return "identity_mismatch"
		}
	default:
		return "identity_missing"
	}
	if observed.GTIN != "" {
		if !validGTIN(observed.GTIN) {
			return "identity_missing"
		}
		if product.GTIN != "" && observed.GTIN != product.GTIN {
			return "identity_mismatch"
		}
	}
	if normalizeText(observed.Brand) != "" && normalizeText(product.Brand) != "" && normalizeText(observed.Brand) != normalizeText(product.Brand) {
		return "identity_mismatch"
	}
	if normalizeText(observed.Model) != "" && normalizeText(product.Model) != "" && normalizeText(observed.Model) != normalizeText(product.Model) {
		return "identity_mismatch"
	}
	return ""
}

func stockFromSignals(signals []string) string {
	if len(signals) == 0 {
		return "unknown"
	}
	first := signals[0]
	if first != "available" && first != "unavailable" {
		return "unknown"
	}
	for _, signal := range signals[1:] {
		if signal != first {
			return "unknown"
		}
	}
	return first
}

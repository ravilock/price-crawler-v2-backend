package services

import (
	"context"
	"strings"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// autoLinkActor is the fixed system identity recorded on automatic links so a
// link written without an operator stays auditable.
var autoLinkActor = bson.ObjectID{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}

// autoLinkRepository is the optional product store used to match or create the
// canonical product for a collected offer.
type autoLinkRepository interface {
	FindProductsByGTIN(context.Context, string) ([]productDocument, error)
	FindProductsByBrandModel(context.Context, string, string) ([]productDocument, error)
	InsertProduct(context.Context, productDocument) error
	InsertOfferLink(context.Context, bson.ObjectID, offerLink) (bool, error)
}

// tryAutoLink links an unlinked offer to a canonical product when the observed
// identity is sufficient and unambiguous. It returns true only when a link was
// written, so the caller can publish in the same cycle. A missing or conflicting
// identity returns false and leaves the offer for a manual identity review.
func (s *CollectionService) tryAutoLink(ctx context.Context, offer offerDocument, observed controlledObservation) bool {
	if s.autoLink == nil {
		return false
	}
	identity := observed.Identity
	gtin := strings.TrimSpace(identity.GTIN)
	method := ""
	var candidates []productDocument
	switch {
	case catalog.ValidGTIN(gtin):
		method = "gtin"
		found, err := s.autoLink.FindProductsByGTIN(ctx, gtin)
		if err != nil {
			return false
		}
		candidates = found
	case catalog.NormalizeText(identity.Brand) != "" && catalog.NormalizeText(identity.Model) != "":
		method = "brand_model"
		found, err := s.autoLink.FindProductsByBrandModel(ctx, identity.Brand, identity.Model)
		if err != nil {
			return false
		}
		candidates = found
	default:
		return false
	}

	switch len(candidates) {
	case 0:
		// Only a valid GTIN is strong enough to create a new canonical product.
		if method != "gtin" {
			return false
		}
		product, ok := autoProduct(identity)
		if !ok {
			return false
		}
		if err := s.autoLink.InsertProduct(ctx, product); err != nil {
			// A concurrent worker may have created it; re-read once.
			found, findErr := s.autoLink.FindProductsByGTIN(ctx, gtin)
			if findErr != nil || len(found) != 1 {
				return false
			}
			candidates = found
		} else {
			candidates = []productDocument{product}
		}
	case 1:
	default:
		// More than one product matches: never guess.
		return false
	}

	product := candidates[0]
	if autoLinkConflict(product, identity) {
		return false
	}
	if method == "brand_model" && !variantPackagingMatch(product, identity) {
		return false
	}
	matched, err := s.autoLink.InsertOfferLink(ctx, offer.ID, autoLinkRecord(product, identity, method))
	return err == nil && matched
}

// autoLinkConflict reports a conflicting identifier or attribute on a candidate.
func autoLinkConflict(product productDocument, identity collectedIdentity) bool {
	if identity.GTIN != "" && product.GTIN != "" && identity.GTIN != product.GTIN {
		return true
	}
	if brand, saved := catalog.NormalizeText(identity.Brand), catalog.NormalizeText(product.Brand); brand != "" && saved != "" && brand != saved {
		return true
	}
	if model, saved := catalog.NormalizeText(identity.Model), catalog.NormalizeText(product.Model); model != "" && saved != "" && model != saved {
		return true
	}
	return false
}

// variantPackagingMatch enforces FR-008 agreement for the weaker brand+model
// match. Missing evidence on either side fails closed.
func variantPackagingMatch(product productDocument, identity collectedIdentity) bool {
	variant, packaging := catalog.NormalizeText(identity.Variant), catalog.NormalizeText(identity.Packaging)
	if variant == "" || packaging == "" {
		return false
	}
	return variant == catalog.NormalizeText(product.Variant.Description) && packaging == catalog.NormalizeText(product.Packaging.Description)
}

// autoProduct builds the canonical product for a GTIN that has no match.
func autoProduct(identity collectedIdentity) (productDocument, bool) {
	displayTitle := strings.TrimSpace(identity.Title)
	if displayTitle == "" {
		displayTitle = strings.TrimSpace(identity.Brand + " " + identity.Model)
	}
	title := catalog.NormalizeText(displayTitle)
	if title == "" {
		return productDocument{}, false
	}
	variant := strings.TrimSpace(identity.Variant)
	displayVariant := variant
	if variant == "" {
		variant = "Standard"
		displayVariant = catalog.DefaultVariantDisplay
	}
	packaging := strings.TrimSpace(identity.Packaging)
	displayPackaging := packaging
	unitCount := identity.UnitCount
	if unitCount < 1 {
		unitCount = 1
	}
	if packaging == "" {
		packaging = "One unit"
		displayPackaging = catalog.DefaultPackagingDisplay
	}
	product := productDocument{
		ID: bson.NewObjectID(), Title: title, Brand: strings.TrimSpace(identity.Brand), Model: strings.TrimSpace(identity.Model),
		GTIN:             strings.TrimSpace(identity.GTIN),
		Variant:          models.Variant{Description: variant},
		Packaging:        models.Packaging{Description: packaging, UnitCount: unitCount},
		DisplayTitle:     displayTitle,
		DisplayVariant:   displayVariant,
		DisplayPackaging: displayPackaging,
	}
	product.Search = catalog.ProductSearchKeys(product.DisplayTitleValue(), product.Brand, product.Model)
	return product, true
}

// autoLinkRecord builds the evidence record for an automatic link.
func autoLinkRecord(product productDocument, identity collectedIdentity, method string) offerLink {
	link := offerLink{ProductID: product.ID, EvidenceMethod: method, ActorID: autoLinkActor, VerifiedAt: time.Now().UTC()}
	if method == "gtin" {
		link.GTIN = strings.TrimSpace(identity.GTIN)
		link.EvidenceReference = "auto:gtin:" + link.GTIN
	} else {
		link.Brand = catalog.NormalizeText(identity.Brand)
		link.Model = catalog.NormalizeText(identity.Model)
		link.EvidenceReference = "auto:brand_model:" + link.Brand + "/" + link.Model
	}
	return link
}

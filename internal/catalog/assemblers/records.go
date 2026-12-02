package assemblers

import (
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
)

func ProductRecord(p models.ProductRecord) catalog.Product {
	return catalog.Product{ID: p.ID.Hex(), Title: p.Title, Brand: p.Brand, Model: p.Model, Variant: p.Variant, Packaging: p.Packaging}
}

func OperatorProduct(p models.ProductRecord) catalog.OperatorProduct {
	return catalog.OperatorProduct{Product: ProductRecord(p), GTIN: p.GTIN}
}

func OperatorOffer(o models.OfferRecord) catalog.OperatorOffer {
	result := catalog.OperatorOffer{ID: o.ID.Hex(), SourceID: o.SourceID, URL: o.URL, Linked: o.Link != nil}
	if o.Link != nil {
		result.Link = &catalog.OperatorLink{ProductID: o.Link.ProductID.Hex(), EvidenceMethod: o.Link.EvidenceMethod, EvidenceReference: o.Link.EvidenceReference, GTIN: o.Link.GTIN, Brand: o.Link.Brand, Model: o.Link.Model}
	}
	return result
}

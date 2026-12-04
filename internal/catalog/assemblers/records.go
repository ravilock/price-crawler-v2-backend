package assemblers

import (
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
)

func ProductRecord(p models.ProductRecord, image *catalog.ProductImage) catalog.Product {
	return catalog.Product{ID: p.ID.Hex(), Title: p.Title, Brand: p.Brand, Model: p.Model, Variant: p.Variant, Packaging: p.Packaging, Image: image}
}

// DisplayProductRecord converts a product for a public read. It uses the
// user-visible display text and falls back to the identity value when a display
// value is absent.
func DisplayProductRecord(p models.ProductRecord, image *catalog.ProductImage) catalog.Product {
	return catalog.Product{ID: p.ID.Hex(), Title: p.DisplayTitleValue(), Brand: p.Brand, Model: p.Model,
		Variant:   catalog.Variant{Description: p.DisplayVariantValue()},
		Packaging: catalog.Packaging{Description: p.DisplayPackagingValue(), UnitCount: p.Packaging.UnitCount}, Image: image}
}

// ProductImage converts a stored offer image into its public shape.
func ProductImage(image *models.OfferImage) *catalog.ProductImage {
	if image == nil {
		return nil
	}
	return &catalog.ProductImage{ContentType: image.ContentType, DataBase64: image.DataBase64, SourceURL: image.SourceURL}
}

func OperatorProduct(p models.ProductRecord) catalog.OperatorProduct {
	return catalog.OperatorProduct{Product: ProductRecord(p, nil), GTIN: p.GTIN}
}

func OperatorOffer(o models.OfferRecord) catalog.OperatorOffer {
	result := catalog.OperatorOffer{ID: o.ID.Hex(), SourceID: o.SourceID, URL: o.URL, Linked: o.Link != nil}
	if o.Link != nil {
		result.Link = &catalog.OperatorLink{ProductID: o.Link.ProductID.Hex(), EvidenceMethod: o.Link.EvidenceMethod, EvidenceReference: o.Link.EvidenceReference, GTIN: o.Link.GTIN, Brand: o.Link.Brand, Model: o.Link.Model}
	}
	return result
}

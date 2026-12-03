package assemblers

import (
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
)

func Product(row models.ComparisonRow) catalog.Product {
	return catalog.Product{ID: row.ProductID, Title: row.Title, Brand: row.Brand, Model: row.Model,
		Variant: catalog.Variant{Description: row.Variant}, Packaging: catalog.Packaging{Description: row.Packaging, UnitCount: row.UnitCount},
		Image: ProductImage(row.OfferImage)}
}

func Offer(row models.ComparisonRow, freshness string, eligible bool) catalog.OfferSummary {
	var price *catalog.Price
	if row.PriceCents != nil {
		price = &catalog.Price{AmountCents: *row.PriceCents, Currency: "BRL", PaymentCondition: row.PaymentCondition}
	}
	return catalog.OfferSummary{ID: row.OfferID.Hex(), Store: row.Store, URL: row.URL, Price: price,
		Availability: row.Availability, CollectedAt: row.CollectedAt.UTC(), Freshness: freshness, Eligible: eligible}
}

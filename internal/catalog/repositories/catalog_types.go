package repositories

import (
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/assemblers"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
)

type productDocument = models.ProductRecord
type ProductRecord = models.ProductRecord
type sourceDocument = models.SourceRecord
type SourceRecord = models.SourceRecord
type offerDocument = models.OfferRecord
type OfferRecord = models.OfferRecord
type offerLink = models.LinkRecord
type LinkRecord = models.LinkRecord
type Product = catalog.Product
type Price = catalog.Price
type ProductPage = catalog.ProductPage
type CatalogProduct = catalog.CatalogProduct
type StorePage = catalog.StorePage
type StoreSummary = catalog.StoreSummary
type HistoryPage = catalog.HistoryPage
type HistoryEntry = catalog.HistoryEntry
type OperatorProduct = catalog.OperatorProduct
type OperatorProductPage = catalog.OperatorProductPage
type OperatorOffer = catalog.OperatorOffer
type OperatorSource = catalog.OperatorSource
type CollectionSummary = catalog.CollectionSummary
type SourcePage = catalog.SourcePage
type OfferPage = catalog.OfferPage
type DuplicateOfferError = catalog.DuplicateOfferError

var ErrInvalidInput = catalog.ErrInvalidInput
var ErrNotFound = catalog.ErrNotFound
var ErrOfferNotFound = catalog.ErrOfferNotFound
var ErrURLNotApproved = catalog.ErrURLNotApproved
var ErrDuplicateProduct = catalog.ErrDuplicateProduct

func OperatorProductFromRecord(p ProductRecord) OperatorProduct {
	return assemblers.OperatorProduct(p)
}
func OperatorOfferFromRecord(o OfferRecord) OperatorOffer { return assemblers.OperatorOffer(o) }

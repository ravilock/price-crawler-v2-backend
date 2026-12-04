package catalog

import (
	"errors"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
)

var (
	ErrNotFound     = errors.New("product not found")
	ErrInvalidInput = errors.New("invalid input")
)

type Variant = models.Variant
type Packaging = models.Packaging

type ProductImage struct {
	ContentType string `json:"contentType"`
	DataBase64  string `json:"dataBase64"`
	SourceURL   string `json:"sourceUrl,omitempty"`
}

type Product struct {
	ID        string        `json:"id"`
	Title     string        `json:"title"`
	Brand     string        `json:"brand,omitempty"`
	Model     string        `json:"model,omitempty"`
	Variant   Variant       `json:"variant"`
	Packaging Packaging     `json:"packaging"`
	Image     *ProductImage `json:"image,omitempty"`
}

type Price struct {
	AmountCents      int64  `json:"amountCents"`
	Currency         string `json:"currency"`
	PaymentCondition string `json:"paymentCondition"`
}

type OfferSummary struct {
	ID           string    `json:"id"`
	Store        string    `json:"store"`
	URL          string    `json:"url"`
	Price        *Price    `json:"price"`
	Availability string    `json:"availability"`
	CollectedAt  time.Time `json:"collectedAt"`
	Freshness    string    `json:"freshness"`
	Eligible     bool      `json:"eligible"`
}

type HistoryEntry struct {
	ObservationID string    `json:"observationId"`
	OfferID       string    `json:"offerId"`
	StoreID       string    `json:"storeId"`
	Store         string    `json:"store"`
	CollectedAt   time.Time `json:"collectedAt"`
	Availability  string    `json:"availability"`
	Price         *Price    `json:"price"`
}

// CatalogProduct is one catalog list item. It carries the product identity
// plus the summary values that the comparison rules produce.
type CatalogProduct struct {
	Product
	BestPrice          *Price `json:"bestPrice"`
	EligibleOfferCount int    `json:"eligibleOfferCount"`
	OfferCount         int    `json:"offerCount"`
}

type ProductPage struct {
	Items      []CatalogProduct `json:"items"`
	NextCursor *string          `json:"nextCursor"`
}

// StoreSummary is one store that has public offer history.
type StoreSummary struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type StorePage struct {
	Items      []StoreSummary `json:"items"`
	NextCursor *string        `json:"nextCursor"`
}

// CatalogQuery is one public catalog list request. The availability and store
// filters must match the same public offer. The sort is empty for the default
// normalized-title order or "best_price".
type CatalogQuery struct {
	Cursor       string
	Limit        int
	Q            string
	Brand        string
	Store        string
	Availability string
	Sort         string
}

// StoreQuery is one public store list request.
type StoreQuery struct {
	Cursor string
	Limit  int
}

// HistoryQuery is one published history request. From is inclusive and To is
// exclusive.
type HistoryQuery struct {
	Cursor       string
	Limit        int
	OfferID      string
	From         *time.Time
	To           *time.Time
	Store        string
	Availability string
}

type HistoryPage struct {
	Items      []HistoryEntry `json:"items"`
	NextCursor *string        `json:"nextCursor"`
}

type Comparison struct {
	Product      Product        `json:"product"`
	Offers       []OfferSummary `json:"offers"`
	BestOfferIDs []string       `json:"bestOfferIds"`
}

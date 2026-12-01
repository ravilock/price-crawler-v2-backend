package catalog

import (
	"errors"
	"time"
)

var (
	ErrNotFound     = errors.New("product not found")
	ErrInvalidInput = errors.New("invalid input")
)

type Variant struct {
	Description string `json:"description" bson:"description"`
}

type Packaging struct {
	Description string `json:"description" bson:"description"`
	UnitCount   int32  `json:"unitCount" bson:"unit_count"`
}

type Product struct {
	ID        string    `json:"id"`
	Title     string    `json:"title"`
	Brand     string    `json:"brand,omitempty"`
	Model     string    `json:"model,omitempty"`
	Variant   Variant   `json:"variant"`
	Packaging Packaging `json:"packaging"`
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
	Store         string    `json:"store"`
	CollectedAt   time.Time `json:"collectedAt"`
	Availability  string    `json:"availability"`
	Price         *Price    `json:"price"`
}

type ProductPage struct {
	Items      []Product `json:"items"`
	NextCursor *string   `json:"nextCursor"`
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

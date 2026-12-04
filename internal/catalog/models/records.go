package models

import (
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

type Variant struct {
	Description string `json:"description" bson:"description"`
}

type Packaging struct {
	Description string `json:"description" bson:"description"`
	UnitCount   int32  `json:"unitCount" bson:"unit_count"`
}

// SearchKeys holds the folded keys that a literal catalog search matches.
// Each key removes case and accent differences from the user-visible text.
type SearchKeys struct {
	Title string `bson:"title,omitempty"`
	Brand string `bson:"brand,omitempty"`
	Model string `bson:"model,omitempty"`
}

type ProductRecord struct {
	ID               bson.ObjectID       `bson:"_id"`
	Title            string              `bson:"title_normalized"`
	Brand            string              `bson:"brand"`
	Model            string              `bson:"model"`
	GTIN             string              `bson:"gtin"`
	Variant          Variant             `bson:"variant"`
	Packaging        Packaging           `bson:"packaging"`
	DisplayTitle     string              `bson:"display_title,omitempty"`
	DisplayVariant   string              `bson:"display_variant,omitempty"`
	DisplayPackaging string              `bson:"display_packaging,omitempty"`
	Search           SearchKeys          `bson:"search,omitempty"`
	PendingAudit     *CatalogChangeAudit `bson:"pending_audit,omitempty"`
}

// DisplayTitleValue returns the user-visible title. A missing display value
// falls back to the normalized identity value.
func (p ProductRecord) DisplayTitleValue() string {
	if p.DisplayTitle != "" {
		return p.DisplayTitle
	}
	return p.Title
}

// DisplayVariantValue returns the user-visible variant description. A missing
// display value falls back to the identity value.
func (p ProductRecord) DisplayVariantValue() string {
	if p.DisplayVariant != "" {
		return p.DisplayVariant
	}
	return p.Variant.Description
}

// DisplayPackagingValue returns the user-visible packaging description. A
// missing display value falls back to the identity value.
func (p ProductRecord) DisplayPackagingValue() string {
	if p.DisplayPackaging != "" {
		return p.DisplayPackaging
	}
	return p.Packaging.Description
}

type LinkRecord struct {
	ProductID         bson.ObjectID `bson:"product_id"`
	EvidenceMethod    string        `bson:"evidence_method"`
	EvidenceReference string        `bson:"evidence_reference"`
	ActorID           bson.ObjectID `bson:"actor_id"`
	VerifiedAt        time.Time     `bson:"verified_at"`
	GTIN              string        `bson:"gtin,omitempty"`
	Brand             string        `bson:"brand,omitempty"`
	Model             string        `bson:"model,omitempty"`
	Variant           string        `bson:"variant,omitempty"`
	Packaging         string        `bson:"packaging,omitempty"`
	UnitCount         int32         `bson:"unit_count,omitempty"`
}

// OfferImage is the product image collected from the approved offer page and
// stored inline as base64 on the offer.
type OfferImage struct {
	SourceURL   string    `bson:"source_url" json:"sourceUrl"`
	ContentType string    `bson:"content_type" json:"contentType"`
	DataBase64  string    `bson:"data_base64" json:"dataBase64"`
	FetchedAt   time.Time `bson:"fetched_at" json:"fetchedAt"`
}

type OfferRecord struct {
	ID                  bson.ObjectID       `bson:"_id"`
	SourceID            string              `bson:"source_id"`
	URL                 string              `bson:"normalized_url"`
	Active              bool                `bson:"active"`
	Paused              bool                `bson:"paused"`
	ConsecutiveFailures int32               `bson:"failed_cycles"`
	NextDue             time.Time           `bson:"next_due_at"`
	Image               *OfferImage         `bson:"image"`
	Link                *LinkRecord         `bson:"link"`
	PendingAudit        *CatalogChangeAudit `bson:"pending_audit,omitempty"`
}

type SourceRecord struct {
	ID                     string   `bson:"_id"`
	Host                   string   `bson:"host"`
	Scope                  string   `bson:"scope"`
	Name                   string   `bson:"store_name"`
	Category               string   `bson:"category"`
	Active                 bool     `bson:"active"`
	Limit                  int32    `bson:"active_offer_limit"`
	AllowedPaths           []string `bson:"allowed_paths"`
	AllowedQueryParameters []string `bson:"allowed_query_parameters"`
	SampleURLs             []string `bson:"sample_urls"`
	MinimumIntervalSeconds int32    `bson:"minimum_interval_seconds"`
	RedirectHosts          []string `bson:"redirect_hosts"`
	AdapterVersion         string   `bson:"adapter_version"`
	ApprovalID             string   `bson:"approval_id"`
	DiscoveryMode          string   `bson:"discovery_mode,omitempty"`
	EntryURLs              []string `bson:"entry_urls,omitempty"`
}

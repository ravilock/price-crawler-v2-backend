package models

import (
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

type CollectionAttempt struct {
	ID          string        `bson:"_id"`
	OfferID     bson.ObjectID `bson:"offer_id"`
	SourceID    string        `bson:"source_id"`
	Status      string        `bson:"status"`
	Reason      string        `bson:"reason"`
	RetryAt     time.Time     `bson:"retry_at"`
	RedirectURL string        `bson:"redirect_url"`
}

type CollectedIdentity struct {
	GTIN, Brand, Model string
	Title              string
	Variant, Packaging string
	UnitCount          int32
}

type ControlledObservation struct {
	Identity         CollectedIdentity
	Availability     string
	StockSignals     []string
	PriceCents       int64
	PaymentCondition string
	ImageURL         string
}

type PublicationObservation struct {
	ID          string        `bson:"_id"`
	OfferID     bson.ObjectID `bson:"offer_id"`
	CollectedAt time.Time     `bson:"collected_at"`
	PriceCents  *int64        `bson:"price_cents"`
}

type PublicationDecision struct {
	ID          string        `bson:"_id"`
	OfferID     bson.ObjectID `bson:"offer_id"`
	CollectedAt time.Time     `bson:"collected_at"`
	DecidedAt   time.Time     `bson:"decided_at"`
	Decision    string        `bson:"decision"`
	Reason      string        `bson:"reason"`
}

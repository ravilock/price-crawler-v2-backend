package models

import (
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

type ComparisonRow struct {
	ProductID, Title, Brand, Model string
	Variant, Packaging             string
	UnitCount                      int32
	OfferID                        bson.ObjectID
	URL, Store, Availability       string
	CollectedAt                    time.Time
	PriceCents                     *int64
	PaymentCondition               string
	OfferImage                     *OfferImage
	// CurrentSource is true when the observation is published as a current
	// price and is not limited to history-only visibility.
	CurrentSource bool
}

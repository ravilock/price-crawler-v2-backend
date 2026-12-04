package repositories

import (
	"context"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// CurrentPriceWindow is the maximum observation age for a current price.
const CurrentPriceWindow = 24 * time.Hour

// Freshness labels one comparison offer by the age of its observation.
const (
	FreshnessCurrent = "current"
	FreshnessExpired = "expired"
)

const availabilityAvailable = "available"

// CurrentSource reports whether a published observation can supply a current
// price, independent of time. A completed current approval always qualifies.
// Otherwise, the saved published decision qualifies unless a history-only
// approval limits the observation to history.
func CurrentSource(decisionPublished, currentApproved, historyOnlyApproved bool) bool {
	if currentApproved {
		return true
	}
	return decisionPublished && !historyOnlyApproved
}

// CurrentPriceEvaluation is one observation offered to the shared current-price
// rule. The catalog summary, comparison, and operations reads use the same rule
// so they agree on the current price.
type CurrentPriceEvaluation struct {
	// CurrentSource is true when the observation is published as a current
	// price and is not limited to history-only visibility.
	CurrentSource bool
	CollectedAt   time.Time
	Availability  string
	PriceCents    *int64
}

// Freshness classifies the observation by its collection age at evaluation
// time. A future observation stays current until its window passes.
func (e CurrentPriceEvaluation) Freshness(now time.Time) string {
	if now.Before(e.CollectedAt.Add(CurrentPriceWindow)) {
		return FreshnessCurrent
	}
	return FreshnessExpired
}

// Eligible reports whether the observation supplies a current, eligible price.
// An eligible price is published as current, available, non-null, not in the
// future, and younger than the current window.
func (e CurrentPriceEvaluation) Eligible(now time.Time) bool {
	return e.CurrentSource &&
		e.Availability == availabilityAvailable &&
		e.PriceCents != nil &&
		!e.CollectedAt.After(now) &&
		now.Before(e.CollectedAt.Add(CurrentPriceWindow))
}

func (s *PublicStore) ComparisonRows(ctx context.Context, id bson.ObjectID) ([]models.ComparisonRow, error) {
	pipeline := publishedPipeline(bson.D{{Key: "_id", Value: id}})
	pipeline = append(pipeline, bson.D{{Key: "$sort", Value: bson.D{
		{Key: "offer._id", Value: 1}, {Key: "observation.collected_at", Value: -1}, {Key: "observation._id", Value: -1},
	}}},
		bson.D{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$offer._id"}, {Key: "latest", Value: bson.D{{Key: "$first", Value: "$$ROOT"}}}}}},
		bson.D{{Key: "$replaceRoot", Value: bson.D{{Key: "newRoot", Value: "$latest"}}}},
		bson.D{{Key: "$sort", Value: bson.D{{Key: "offer._id", Value: 1}}}},
	)
	rows, err := s.readRows(ctx, pipeline)
	if err != nil {
		return nil, err
	}
	result := make([]models.ComparisonRow, 0, len(rows))
	for _, row := range rows {
		result = append(result, models.ComparisonRow{
			ProductID: row.Product.ID.Hex(), Title: row.Product.DisplayTitleValue(), Brand: row.Product.Brand, Model: row.Product.Model,
			Variant: row.Product.DisplayVariantValue(), Packaging: row.Product.DisplayPackagingValue(), UnitCount: row.Product.Packaging.UnitCount,
			OfferID: row.Offer.ID, URL: row.Offer.URL, Store: row.Source.Name, Availability: row.Observation.Availability,
			CollectedAt: row.Observation.CollectedAt, PriceCents: row.Observation.PriceCents, PaymentCondition: row.Observation.PaymentCondition,
			OfferImage:    row.Offer.Image,
			CurrentSource: CurrentSource(row.Publication.Decision == models.PublicationDecisionPublished, row.CurrentApproved, row.HistoryOnlyApproved),
		})
	}
	return result, nil
}

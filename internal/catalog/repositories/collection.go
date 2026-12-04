package repositories

import (
	"context"
	"strings"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type Collection struct{ db *mongo.Database }

func NewCollection(db *mongo.Database) *Collection { return &Collection{db: db} }

func (r *Collection) Publication(ctx context.Context, key string, offer bson.ObjectID) (models.PublicationDecision, error) {
	var value models.PublicationDecision
	err := r.db.Collection("offer_publications").FindOne(ctx, bson.M{"_id": key, "offer_id": offer}).Decode(&value)
	return value, readError(err)
}

func (r *Collection) Observation(ctx context.Context, key string, offer bson.ObjectID) (models.PublicationObservation, error) {
	var value models.PublicationObservation
	err := r.db.Collection("price_observations").FindOne(ctx, bson.M{"_id": key, "offer_id": offer}).Decode(&value)
	return value, readError(err)
}

func (r *Collection) Attempt(ctx context.Context, key string, offer *bson.ObjectID) (models.CollectionAttempt, error) {
	filter := bson.M{"_id": key}
	if offer != nil {
		filter["offer_id"] = *offer
	}
	var value models.CollectionAttempt
	err := r.db.Collection("collection_attempts").FindOne(ctx, filter).Decode(&value)
	return value, readError(err)
}

func (r *Collection) Pending(ctx context.Context, offer bson.ObjectID) ([]models.CollectionAttempt, error) {
	rows, err := r.db.Collection("collection_attempts").Find(ctx, bson.M{"offer_id": offer, "status": "processing"})
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close(ctx) }()
	var attempts []models.CollectionAttempt
	err = rows.All(ctx, &attempts)
	return attempts, err
}

func (r *Collection) LatestAttempt(ctx context.Context, offer bson.ObjectID) (models.CollectionAttempt, error) {
	var value models.CollectionAttempt
	err := r.db.Collection("collection_attempts").FindOne(ctx, bson.M{"offer_id": offer}, options.FindOne().SetSort(bson.D{{Key: "started_at", Value: -1}, {Key: "_id", Value: -1}})).Decode(&value)
	return value, readError(err)
}

func (r *Collection) ActiveOffer(ctx context.Context, id bson.ObjectID) (models.OfferRecord, error) {
	var value models.OfferRecord
	err := r.db.Collection("catalog_offers").FindOne(ctx, bson.M{"_id": id, "active": true}).Decode(&value)
	return value, readError(err)
}

func (r *Collection) Product(ctx context.Context, id bson.ObjectID) (models.ProductRecord, error) {
	var value models.ProductRecord
	err := r.db.Collection("product_identities").FindOne(ctx, bson.M{"_id": id}).Decode(&value)
	return value, readError(err)
}

func (r *Collection) ActiveSource(ctx context.Context, id string) (models.SourceRecord, error) {
	var value models.SourceRecord
	err := r.db.Collection("catalog_sources").FindOne(ctx, bson.M{"_id": id, "active": true}).Decode(&value)
	return value, readError(err)
}

func (r *Collection) CreateAttempt(ctx context.Context, key string, offer bson.ObjectID, source string, actor bson.ObjectID, started time.Time) error {
	_, err := r.db.Collection("collection_attempts").InsertOne(ctx, bson.M{"_id": key, "offer_id": offer, "source_id": source, "actor_id": actor, "started_at": started, "status": "processing"})
	return err
}

func (r *Collection) FinishAttempt(ctx context.Context, key string, offer bson.ObjectID, status, code, reason string, completed time.Time, retry *time.Time, redirect string, processingOnly bool) (bool, error) {
	filter := bson.M{"_id": key, "offer_id": offer}
	if processingOnly {
		filter["status"] = "processing"
	}
	fields := bson.M{"status": status, "completed_at": completed}
	if code != "" {
		fields["error_code"] = code
	}
	if reason != "" {
		fields["reason"] = reason
	}
	if retry != nil {
		fields["retry_at"] = *retry
	}
	if redirect != "" {
		fields["redirect_url"] = redirect
	}
	result, err := r.db.Collection("collection_attempts").UpdateOne(ctx, filter, bson.M{"$set": fields})
	return err == nil && result.MatchedCount == 1, err
}

func (r *Collection) SaveEvidence(ctx context.Context, key string, collected time.Time) error {
	_, err := r.db.Collection("collection_evidence").InsertOne(ctx, bson.M{"_id": key, "excerpt": "", "captured_at": collected, "expires_at": collected.Add(30 * 24 * time.Hour)})
	return err
}

func (r *Collection) SaveObservation(ctx context.Context, key string, offer bson.ObjectID, collected time.Time, source models.SourceRecord, observed models.ControlledObservation) error {
	identity := bson.M{}
	if observed.Identity.GTIN != "" {
		identity["gtin"] = observed.Identity.GTIN
	}
	if observed.Identity.Brand != "" {
		identity["brand"] = observed.Identity.Brand
	}
	if observed.Identity.Model != "" {
		identity["model"] = observed.Identity.Model
	}
	if observed.Identity.Variant != "" {
		identity["variant"] = observed.Identity.Variant
	}
	if observed.Identity.Packaging != "" {
		identity["packaging"] = observed.Identity.Packaging
	}
	if observed.Identity.UnitCount >= 1 {
		identity["unit_count"] = observed.Identity.UnitCount
	}
	if title := strings.TrimSpace(observed.Identity.Title); title != "" {
		identity["title"] = title
		identity["title_search"] = catalog.FoldText(title)
	}
	signals := bson.A{}
	for _, signal := range observed.StockSignals {
		signals = append(signals, signal)
	}
	record := bson.M{"_id": key, "offer_id": offer, "collected_at": collected, "adapter_version": source.AdapterVersion, "identity_evidence": identity, "stock_evidence": bson.M{"signals": signals}, "availability": observed.Availability}
	if observed.PriceCents > 0 {
		record["price_cents"], record["payment_condition"] = observed.PriceCents, observed.PaymentCondition
	}
	_, err := r.db.Collection("price_observations").InsertOne(ctx, record)
	return err
}

// SaveOfferImage stores the collected page image on the offer. It overwrites
// the previous image so one offer keeps a single image.
func (r *Collection) SaveOfferImage(ctx context.Context, offer bson.ObjectID, image models.OfferImage) error {
	_, err := r.db.Collection("catalog_offers").UpdateOne(ctx,
		bson.M{"_id": offer},
		bson.M{"$set": bson.M{"image": image, "updated_at": time.Now().UTC()}})
	return err
}

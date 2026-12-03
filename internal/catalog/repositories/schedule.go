package repositories

import (
	"context"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Schedule keeps the mutable discovery timing apart from the read-only source
// policy. The runtime account owns this record; the policy stays immutable.
type Schedule struct {
	db *mongo.Database
}

func NewSchedule(db *mongo.Database) *Schedule { return &Schedule{db: db} }

// SetDiscoveryDue records the next discovery time for one source and keeps the
// current approval. It upserts so a new approval replaces a stale record.
func (r *Schedule) SetDiscoveryDue(ctx context.Context, sourceID, approval string, next, now time.Time) error {
	if sourceID == "" || approval == "" || next.IsZero() {
		return catalog.ErrInvalidInput
	}
	_, err := r.db.Collection("discovery_schedules").UpdateOne(ctx, bson.M{"_id": sourceID},
		bson.M{"$set": bson.M{"next_due_at": next.UTC(), "approval_id": approval, "updated_at": now.UTC()}},
		options.UpdateOne().SetUpsert(true))
	return err
}

// DueDiscovery selects active, approved discovery sources whose next time has
// passed. A source without a runtime record is due immediately.
func (r *Schedule) DueDiscovery(ctx context.Context, now time.Time, limit int) ([]models.SourceRecord, error) {
	if limit < 1 {
		return nil, catalog.ErrInvalidInput
	}
	pipeline := mongo.Pipeline{
		{{Key: "$match", Value: bson.M{
			"active":         true,
			"discovery_mode": bson.M{"$in": bson.A{models.DiscoveryModeCategory, models.DiscoveryModeStoreWide}},
			"entry_urls":     bson.M{"$exists": true, "$ne": bson.A{}},
		}}},
		{{Key: "$lookup", Value: bson.M{"from": "discovery_schedules", "localField": "_id", "foreignField": "_id", "as": "schedule"}}},
		{{Key: "$addFields", Value: bson.M{"_next_due_at": bson.M{"$ifNull": bson.A{
			bson.M{"$first": "$schedule.next_due_at"}, now.UTC(),
		}}}}},
		{{Key: "$match", Value: bson.M{"_next_due_at": bson.M{"$lte": now.UTC()}}}},
		// An open cycle keeps its intent and its schedule; exclude it so it does
		// not consume the bounded batch.
		{{Key: "$lookup", Value: bson.M{
			"from": "catalog_jobs",
			"let":  bson.M{"source": "$_id"},
			"pipeline": bson.A{
				bson.M{"$match": bson.M{"$expr": bson.M{"$and": bson.A{
					bson.M{"$eq": bson.A{"$target", "$$source"}},
					bson.M{"$eq": bson.A{"$operation", models.JobOperationDiscovery}},
					bson.M{"$eq": bson.A{"$open", true}},
				}}}},
				bson.M{"$limit": 1},
			},
			"as": "open_cycle",
		}}},
		{{Key: "$match", Value: bson.M{"open_cycle.0": bson.M{"$exists": false}}}},
		{{Key: "$sort", Value: bson.D{{Key: "_next_due_at", Value: 1}, {Key: "_id", Value: 1}}}},
		{{Key: "$limit", Value: int64(limit)}},
		{{Key: "$project", Value: bson.M{"schedule": 0, "open_cycle": 0, "_next_due_at": 0}}},
	}
	cursor, err := r.db.Collection("catalog_sources").Aggregate(ctx, pipeline)
	if err != nil {
		return nil, err
	}
	defer func() { _ = cursor.Close(ctx) }()
	var sources []models.SourceRecord
	err = cursor.All(ctx, &sources)
	return sources, err
}

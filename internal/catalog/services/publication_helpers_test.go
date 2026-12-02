package services

import (
	"context"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/repositories"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func savePublication(ctx context.Context, db *mongo.Database, requestID string, offerID bson.ObjectID, now time.Time) (publicationDecision, error) {
	return decidePublication(ctx, repositories.NewPublication(db, nil), requestID, offerID, now)
}

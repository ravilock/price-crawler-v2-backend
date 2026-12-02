//go:build integration

package services

import (
	"context"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/repositories"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func savePublicationWithInsert(ctx context.Context, db *mongo.Database, requestID string, offerID bson.ObjectID, now time.Time, insert func(context.Context, *mongo.Collection, publicationDecision) error) (publicationDecision, error) {
	return decidePublication(ctx, repositories.NewPublication(db, insert), requestID, offerID, now)
}

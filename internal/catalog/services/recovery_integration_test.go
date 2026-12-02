//go:build integration

package services

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/repositories"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestRecoveryFromSavedObservation(t *testing.T) {
	app, admin := catalogTestDatabases(t)
	ctx := t.Context()
	offer, actor := bson.NewObjectID(), bson.NewObjectID()
	source := "recovery-integration-test"
	pending := "80000000-0000-4000-8000-000000000091"
	interrupted := "80000000-0000-4000-8000-000000000092"
	now := time.Now().UTC().Truncate(time.Millisecond)
	t.Cleanup(func() {
		for _, name := range []string{"offer_publications", "price_observations", "collection_attempts"} {
			_, _ = admin.Collection(name).DeleteMany(context.Background(), bson.M{"offer_id": offer})
		}
		_, _ = admin.Collection("source_request_state").DeleteOne(context.Background(), bson.M{"_id": source})
	})
	for _, key := range []string{pending, interrupted} {
		_, err := admin.Collection("collection_attempts").InsertOne(ctx, bson.M{"_id": key, "offer_id": offer, "source_id": source, "actor_id": actor, "started_at": now, "status": "processing"})
		require.NoError(t, err)
	}
	_, err := admin.Collection("price_observations").InsertOne(ctx, bson.M{"_id": pending, "offer_id": offer, "collected_at": now, "adapter_version": "test", "identity_evidence": bson.M{}, "stock_evidence": bson.M{}, "availability": "available", "price_cents": int64(100), "payment_condition": "pix"})
	require.NoError(t, err)
	_, err = admin.Collection("source_request_state").InsertOne(ctx, bson.M{"_id": source, "next_start_at": now.Add(time.Hour), "updated_at": now, "block_id": pending, "block_reason": "test"})
	require.NoError(t, err)
	service := NewCollectionService(repositories.NewCollection(app), repositories.NewSource(app), repositories.NewPublication(app, nil), nil)
	var storeClients atomic.Int32
	service.client = func(sourceDocument, string) (*http.Client, string, error) {
		storeClients.Add(1)
		return nil, "", errors.New("unexpected store request")
	}
	status, err := service.CollectionStatus(ctx, offer.Hex(), pending)
	require.NoError(t, err)
	require.Equal(t, "publication_pending", status.Reason)
	require.Equal(t, now, *status.CollectedAt)
	status, err = service.CollectionStatus(ctx, offer.Hex(), interrupted)
	require.NoError(t, err)
	require.Equal(t, "collection_interrupted", status.Reason)
	count, err := admin.Collection("offer_publications").CountDocuments(ctx, bson.M{"offer_id": offer})
	require.NoError(t, err)
	require.Zero(t, count)
	status, err = service.Collect(ctx, offer.Hex(), pending, actor)
	require.NoError(t, err)
	require.Equal(t, "published", status.Status)
	status, err = service.CollectionStatus(ctx, offer.Hex(), pending)
	require.NoError(t, err)
	require.Equal(t, "published", status.Status)
	count, err = admin.Collection("offer_publications").CountDocuments(ctx, bson.M{"offer_id": offer})
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	require.Zero(t, storeClients.Load())
	t.Log("status reads and saved recovery made no store request")
	_, err = service.Collect(ctx, bson.NewObjectID().Hex(), pending, actor)
	var issue *CollectionError
	require.ErrorAs(t, err, &issue)
	require.Equal(t, "request_key_conflict", issue.Code)
}

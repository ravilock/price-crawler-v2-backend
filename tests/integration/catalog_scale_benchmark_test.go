//go:build integration

package integration

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// BenchmarkCatalogScaleQueries measures the catalog list and history queries
// against a 2,001-product fixture. The fixture is built once; the timers
// measure the queries only.
func BenchmarkCatalogScaleQueries(b *testing.B) {
	db := catalogAdmin(b)
	now := time.Now().UTC().Truncate(time.Millisecond)
	source := "public-scale-bench"
	total := 2000
	ids := make([]bson.ObjectID, 0, total+1)
	products := make([]any, 0, total+1)
	offers := make([]any, 0, total+1)
	observations := make([]any, 0, total+1)
	publications := make([]any, 0, total+1)
	add := func(index int, id bson.ObjectID, title string) {
		observationID := fmt.Sprintf("00000000-0000-4000-8000-%012d", index)
		ids = append(ids, id)
		products = append(products, bson.M{
			"_id": id, "title_normalized": title, "display_title": title,
			"search":  bson.M{"title": title},
			"variant": bson.M{"description": "Padrão"}, "packaging": bson.M{"description": "Uma unidade", "unit_count": int32(1)},
			"created_at": now, "updated_at": now,
		})
		offers = append(offers, bson.M{
			"_id": id, "source_id": source, "normalized_url": "https://public-scale-bench.test/" + id.Hex(),
			"active": true, "created_at": now, "updated_at": now,
			"link": bson.M{"product_id": id, "evidence_method": "brand_model", "evidence_reference": "scale", "actor_id": bson.NewObjectID(),
				"verified_at": now, "variant": "Padrão", "packaging": "Uma unidade", "unit_count": int32(1), "brand": "scale", "model": "scale"},
		})
		observations = append(observations, bson.M{
			"_id": observationID, "offer_id": id, "collected_at": now.Add(-time.Hour),
			"adapter_version": "test", "identity_evidence": bson.M{"title": "Observed"}, "stock_evidence": bson.M{},
			"availability": "available", "price_cents": int64(1000 + index), "payment_condition": "pix",
		})
		publications = append(publications, bson.M{
			"_id": observationID, "offer_id": id, "collected_at": now.Add(-time.Hour), "decided_at": now, "decision": "published", "reason": "scale",
		})
	}
	b.Cleanup(func() {
		ctx := context.Background()
		_, _ = db.Collection("catalog_sources").DeleteOne(ctx, bson.M{"_id": source})
		_, _ = db.Collection("catalog_offers").DeleteMany(ctx, bson.M{"_id": bson.M{"$in": ids}})
		_, _ = db.Collection("product_identities").DeleteMany(ctx, bson.M{"_id": bson.M{"$in": ids}})
		_, _ = db.Collection("offer_publications").DeleteMany(ctx, bson.M{"offer_id": bson.M{"$in": ids}})
		_, _ = db.Collection("price_observations").DeleteMany(ctx, bson.M{"offer_id": bson.M{"$in": ids}})
	})
	_, err := db.Collection("catalog_sources").InsertOne(b.Context(), publicSearchSource(source, "Scale Bench"))
	require.NoError(b, err)
	for i := 0; i < total; i++ {
		add(i, bson.NewObjectID(), fmt.Sprintf("zzbench filler %04d", i))
	}
	target := bson.NewObjectID()
	add(total, target, "zzbench unique zebra marker")
	for collection, docs := range map[string][]any{
		"product_identities": products, "catalog_offers": offers,
		"price_observations": observations, "offer_publications": publications,
	} {
		_, err := db.Collection(collection).InsertMany(b.Context(), docs)
		require.NoError(b, err, collection)
	}
	base := loopbackURL(b, "API_URL").JoinPath("api", "v1", "catalog", "products").String()
	client := &http.Client{Timeout: 30 * time.Second}
	b.ResetTimer()

	run := func(name, url string) {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				resp, err := client.Get(url)
				if err != nil {
					b.Fatalf("request: %v", err)
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					b.Fatalf("status %d", resp.StatusCode)
				}
			}
		})
	}
	run("list", base+"?q=zzbench+unique+zebra&limit=25")
	run("history", base+"/"+target.Hex()+"/history?limit=25")
}

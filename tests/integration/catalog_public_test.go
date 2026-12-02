//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func catalogAdmin(t *testing.T) *mongo.Database {
	t.Helper()
	require.True(t, strings.HasPrefix(os.Getenv("COMPOSE_PROJECT_NAME"), "price-crawler-integration-"))
	uri, err := url.Parse(requiredSetting(t, "MONGO_URI"))
	require.NoError(t, err)
	require.True(t, net.ParseIP(uri.Hostname()).IsLoopback())
	password, err := os.ReadFile(filepath.Join(requiredSetting(t, "STACK_DIR"), ".secrets", "mongo-root-password"))
	require.NoError(t, err)
	client, err := mongo.Connect(options.Client().ApplyURI("mongodb://" + uri.Host).SetAuth(options.Credential{
		AuthSource: "admin", Username: "local_admin", Password: strings.TrimSpace(string(password)),
	}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
	return client.Database("price_crawler")
}

func TestPublicCatalogJourney(t *testing.T) {
	db := catalogAdmin(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	product, other, otherPackage := bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID()
	offer1, offer2, otherOffer, packageOffer := bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID()
	sourceID := "public-test-source"
	insert := func(collection string, doc any) {
		t.Helper()
		_, err := db.Collection(collection).InsertOne(t.Context(), doc)
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = db.Collection("offer_publications").DeleteMany(ctx, bson.M{"offer_id": bson.M{"$in": bson.A{offer1, offer2, otherOffer, packageOffer}}})
		_, _ = db.Collection("price_observations").DeleteMany(ctx, bson.M{"offer_id": bson.M{"$in": bson.A{offer1, offer2, otherOffer, packageOffer}}})
		_, _ = db.Collection("catalog_offers").DeleteMany(ctx, bson.M{"_id": bson.M{"$in": bson.A{offer1, offer2, otherOffer, packageOffer}}})
		_, _ = db.Collection("product_identities").DeleteMany(ctx, bson.M{"_id": bson.M{"$in": bson.A{product, other, otherPackage}}})
		_, _ = db.Collection("catalog_sources").DeleteOne(ctx, bson.M{"_id": sourceID})
	})
	insert("catalog_sources", bson.M{"_id": sourceID, "scope": "test", "host": "public.test", "store_name": "Controlled", "category": "test", "allowed_paths": bson.A{"/"}, "allowed_query_parameters": bson.A{}, "sample_urls": bson.A{"https://public.test/1"}, "data_use": "test", "retention_days": int32(30), "block_policy": "stop", "active": true, "minimum_interval_seconds": int32(10), "active_offer_limit": int32(100), "redirect_hosts": bson.A{}, "adapter_version": "test", "approval_id": "private-approval"})
	for _, p := range []struct {
		id          bson.ObjectID
		variant     string
		packageName string
		unitCount   int32
	}{{product, "blue", "single", 1}, {other, "red", "single", 1}, {otherPackage, "blue", "pair", 2}} {
		insert("product_identities", bson.M{"_id": p.id, "title_normalized": "controlled " + p.variant + " " + p.packageName, "variant": bson.M{"description": p.variant}, "packaging": bson.M{"description": p.packageName, "unit_count": p.unitCount}, "created_at": now, "updated_at": now})
	}
	for _, item := range []struct {
		id, product bson.ObjectID
		variant     string
		packageName string
		unitCount   int32
	}{{offer1, product, "blue", "single", 1}, {offer2, product, "blue", "single", 1}, {otherOffer, other, "red", "single", 1}, {packageOffer, otherPackage, "blue", "pair", 2}} {
		insert("catalog_offers", bson.M{"_id": item.id, "source_id": sourceID, "normalized_url": "https://public.test/" + item.id.Hex(), "active": true, "created_at": now, "updated_at": now, "link": bson.M{"product_id": item.product, "evidence_method": "brand_model", "evidence_reference": "private-evidence", "actor_id": bson.NewObjectID(), "verified_at": now, "variant": item.variant, "packaging": item.packageName, "unit_count": item.unitCount, "brand": "test", "model": "test"}})
	}
	observation := func(id string, offer bson.ObjectID, when time.Time, availability string, price int64, decision string) {
		t.Helper()
		insert("price_observations", bson.M{"_id": id, "offer_id": offer, "collected_at": when, "adapter_version": "test", "identity_evidence": bson.M{}, "stock_evidence": bson.M{}, "availability": availability, "price_cents": price, "payment_condition": "pix"})
		insert("offer_publications", bson.M{"_id": id, "offer_id": offer, "collected_at": when, "decided_at": now, "decision": decision, "reason": "private-reason"})
	}
	observation("00000000-0000-4000-8000-000000000001", offer1, now.Add(-time.Hour), "available", 100, "published")
	observation("00000000-0000-4000-8000-000000000002", offer2, now.Add(-time.Hour), "available", 200, "published")
	observation("00000000-0000-4000-8000-000000000003", otherOffer, now.Add(-time.Hour), "available", 1, "published")
	observation("00000000-0000-4000-8000-000000000008", packageOffer, now.Add(-time.Hour), "available", 2, "published")
	base := loopbackURL(t, "API_URL").JoinPath("api", "v1", "catalog", "products").String()
	client := &http.Client{Timeout: 10 * time.Second}
	get := func(path string, status int) []byte {
		t.Helper()
		resp, err := client.Get(base + path)
		require.NoError(t, err)
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, status, resp.StatusCode, "%s", body)
		require.Equal(t, "no-store", resp.Header.Get("Cache-Control"))
		require.Contains(t, resp.Header.Get("Content-Type"), "application/json")
		require.NotContains(t, string(body), "private-")
		return body
	}
	compare := func() catalog.Comparison {
		t.Helper()
		var response catalog.Comparison
		require.NoError(t, json.Unmarshal(get("/"+product.Hex(), 200), &response))
		return response
	}
	initial := compare()
	require.Equal(t, product.Hex(), initial.Product.ID)
	require.Equal(t, "blue", initial.Product.Variant.Description)
	require.Equal(t, "single", initial.Product.Packaging.Description)
	require.EqualValues(t, 1, initial.Product.Packaging.UnitCount)
	require.Equal(t, []string{offer1.Hex()}, initial.BestOfferIDs)
	observation("00000000-0000-4000-8000-000000000004", offer2, now, "available", 100, "published")
	require.ElementsMatch(t, []string{offer1.Hex(), offer2.Hex()}, compare().BestOfferIDs)
	observation("00000000-0000-4000-8000-000000000005", offer1, now.Add(time.Second), "available", 1, "held")
	require.ElementsMatch(t, []string{offer1.Hex(), offer2.Hex()}, compare().BestOfferIDs)
	observation("00000000-0000-4000-8000-000000000006", offer1, now.Add(time.Millisecond), "unknown", 50, "published")
	observation("00000000-0000-4000-8000-000000000007", offer1, now.Add(-2*time.Hour), "available", 1, "published")
	latest := compare()
	require.Equal(t, []string{offer2.Hex()}, latest.BestOfferIDs)
	for _, offer := range latest.Offers {
		if offer.ID == offer1.Hex() {
			require.Equal(t, "unknown", offer.Availability)
			require.False(t, offer.Eligible)
			require.NotNil(t, offer.Price)
			require.EqualValues(t, 50, offer.Price.AmountCents)
		}
	}
	var page catalog.HistoryPage
	require.NoError(t, json.Unmarshal(get("/"+product.Hex()+"/history?limit=1", 200), &page))
	require.Len(t, page.Items, 1)
	require.NotNil(t, page.NextCursor)
	require.Equal(t, "00000000-0000-4000-8000-000000000006", page.Items[0].ObservationID)
	var nextPage catalog.HistoryPage
	require.NoError(t, json.Unmarshal(get("/"+product.Hex()+"/history?limit=1&cursor="+url.QueryEscape(*page.NextCursor), 200), &nextPage))
	require.Len(t, nextPage.Items, 1)
	require.NotEqual(t, page.Items[0].ObservationID, nextPage.Items[0].ObservationID)
	get("/"+other.Hex()+"/history?cursor="+url.QueryEscape(*page.NextCursor), 400)
	get("/"+bson.NewObjectID().Hex(), 404)
	var list catalog.ProductPage
	require.NoError(t, json.Unmarshal(get("?limit=1", 200), &list))
	require.Len(t, list.Items, 1)
	require.NotNil(t, list.NextCursor)
	get("?limit=1&cursor="+url.QueryEscape(*list.NextCursor), 200)
	for _, query := range []string{"?limit=0", "?limit=101", "?limit=1&limit=2", "?cursor=", "?cursor=a&cursor=b"} {
		get(query, http.StatusBadRequest)
	}

	dir := requiredSetting(t, "STACK_DIR")
	compose := func(args ...string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 320*time.Second)
		defer cancel()
		base := []string{"compose", "--env-file", filepath.Join(dir, ".env.example"), "--project-directory", dir, "-p", os.Getenv("COMPOSE_PROJECT_NAME"), "-f", filepath.Join(dir, "docker-compose.yaml")}
		output, err := exec.CommandContext(ctx, "docker", append(base, args...)...).CombinedOutput()
		require.NoError(t, err, "%s", output)
	}
	t.Cleanup(func() { compose("up", "-d", "--wait", "--wait-timeout", "300", "keycloak") })
	compose("stop", "keycloak", "api")
	compose("up", "-d", "--wait", "--wait-timeout", "120", "api")
	statusArgs := []string{"compose", "--env-file", filepath.Join(dir, ".env.example"), "--project-directory", dir,
		"-p", os.Getenv("COMPOSE_PROJECT_NAME"), "-f", filepath.Join(dir, "docker-compose.yaml"),
		"ps", "--status", "running", "--services", "keycloak"}
	status, err := exec.CommandContext(t.Context(), "docker", statusArgs...).Output()
	require.NoError(t, err)
	require.Empty(t, strings.TrimSpace(string(status)))
	response, err := client.Get(loopbackURL(t, "API_URL").JoinPath("readyz/public").String())
	require.NoError(t, err)
	_ = response.Body.Close()
	require.Equal(t, http.StatusOK, response.StatusCode)
	response, err = client.Get(loopbackURL(t, "API_URL").JoinPath("readyz").String())
	require.NoError(t, err)
	_ = response.Body.Close()
	require.Equal(t, http.StatusServiceUnavailable, response.StatusCode)
	response, err = client.Get(loopbackURL(t, "API_URL").JoinPath("api/v1/me").String())
	require.NoError(t, err)
	_ = response.Body.Close()
	require.Equal(t, http.StatusUnauthorized, response.StatusCode)
	require.Equal(t, []string{offer2.Hex()}, compare().BestOfferIDs)
	get(fmt.Sprintf("/%s/history", product.Hex()), 200)
}

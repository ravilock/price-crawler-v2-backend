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

func catalogAdmin(t testing.TB) *mongo.Database {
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

func publicSearchSource(id, name string) bson.M {
	return bson.M{"_id": id, "scope": "test", "host": id + ".test", "store_name": name, "category": "test",
		"allowed_paths": bson.A{"/"}, "allowed_query_parameters": bson.A{}, "sample_urls": bson.A{"https://" + id + ".test/1"},
		"data_use": "test", "retention_days": int32(30), "block_policy": "stop", "active": true,
		"minimum_interval_seconds": int32(10), "active_offer_limit": int32(100), "redirect_hosts": bson.A{},
		"adapter_version": "test", "approval_id": "private-approval"}
}

// TestPublicCatalogSearchAndFilters drives search, filters, best-price order,
// ties, expired and history-only rows, and Portuguese display text through the
// live API.
func TestPublicCatalogSearchAndFilters(t *testing.T) {
	db := catalogAdmin(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	storeA, storeB := "public-search-a", "public-search-b"
	accent, other, stale := bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID()
	offer1, offer2, expiredOffer, historyOffer, otherOffer, staleOffer := bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID()
	allOffers := bson.A{offer1, offer2, expiredOffer, historyOffer, otherOffer, staleOffer}
	insert := func(collection string, doc any) {
		t.Helper()
		_, err := db.Collection(collection).InsertOne(t.Context(), doc)
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = db.Collection("catalog_reviews").DeleteMany(ctx, bson.M{"offer_id": bson.M{"$in": allOffers}})
		_, _ = db.Collection("offer_publications").DeleteMany(ctx, bson.M{"offer_id": bson.M{"$in": allOffers}})
		_, _ = db.Collection("price_observations").DeleteMany(ctx, bson.M{"offer_id": bson.M{"$in": allOffers}})
		_, _ = db.Collection("catalog_offers").DeleteMany(ctx, bson.M{"_id": bson.M{"$in": allOffers}})
		_, _ = db.Collection("product_identities").DeleteMany(ctx, bson.M{"_id": bson.M{"$in": bson.A{accent, other, stale}}})
		_, _ = db.Collection("catalog_sources").DeleteMany(ctx, bson.M{"_id": bson.M{"$in": bson.A{storeA, storeB}}})
	})
	insert("catalog_sources", publicSearchSource(storeA, "Zeta Store"))
	insert("catalog_sources", publicSearchSource(storeB, "Alfa Store"))
	product := func(id bson.ObjectID, title, display, brand, model, gtin, variant, displayVariant, packaging, displayPackaging string) {
		doc := bson.M{"_id": id, "title_normalized": title, "display_title": display,
			"search":  bson.M{"title": title, "brand": brand, "model": model},
			"variant": bson.M{"description": variant}, "packaging": bson.M{"description": packaging, "unit_count": int32(1)},
			"created_at": now, "updated_at": now}
		if brand != "" {
			doc["brand"] = brand
		}
		if model != "" {
			doc["model"] = model
		}
		if gtin != "" {
			doc["gtin"] = gtin
		}
		if displayVariant != "" {
			doc["display_variant"] = displayVariant
		}
		if displayPackaging != "" {
			doc["display_packaging"] = displayPackaging
		}
		insert("product_identities", doc)
	}
	product(accent, "zzsprint7 zfilamento acao", "ZzSprint7 Zfilamento Ação", "zzsprint7marca", "pla-1kg", "00012345600012", "Standard", "Padrão", "One unit", "Uma unidade")
	product(other, "zzsprint7 outro produto", "ZzSprint7 Outro Produto", "", "", "", "Padrão", "", "Uma unidade", "")
	product(stale, "zzsprint7 produto vencido", "ZzSprint7 Produto Vencido", "", "", "", "Padrão", "", "Uma unidade", "")
	offer := func(id bson.ObjectID, source string, linked bson.ObjectID) {
		insert("catalog_offers", bson.M{"_id": id, "source_id": source, "normalized_url": "https://" + source + ".test/" + id.Hex(),
			"active": true, "created_at": now, "updated_at": now,
			"link": bson.M{"product_id": linked, "evidence_method": "brand_model", "evidence_reference": "private-evidence",
				"actor_id": bson.NewObjectID(), "verified_at": now, "variant": "Standard", "packaging": "One unit", "unit_count": int32(1), "brand": "zzsprint7marca", "model": "pla-1kg"}})
	}
	offer(offer1, storeA, accent)
	offer(offer2, storeA, accent)
	offer(expiredOffer, storeA, accent)
	offer(historyOffer, storeB, accent)
	offer(otherOffer, storeB, other)
	offer(staleOffer, storeA, stale)
	observation := func(id string, offerID bson.ObjectID, when time.Time, availability string, price int64, decision string) {
		insert("price_observations", bson.M{"_id": id, "offer_id": offerID, "collected_at": when, "adapter_version": "test",
			"identity_evidence": bson.M{"title": "Observed title", "title_search": "observed title"}, "stock_evidence": bson.M{},
			"availability": availability, "price_cents": price, "payment_condition": "pix"})
		insert("offer_publications", bson.M{"_id": id, "offer_id": offerID, "collected_at": when, "decided_at": now, "decision": decision, "reason": "private-reason"})
	}
	observation("00000000-0000-4000-8000-0000000a0001", offer1, now.Add(-time.Hour), "available", 7990, "published")
	observation("00000000-0000-4000-8000-0000000a0002", offer2, now.Add(-30*time.Minute), "available", 7990, "published")
	observation("00000000-0000-4000-8000-0000000a0003", expiredOffer, now.Add(-25*time.Hour), "available", 500, "published")
	observation("00000000-0000-4000-8000-0000000a0004", historyOffer, now.Add(-time.Hour), "unavailable", 3000, "held")
	insert("catalog_reviews", bson.M{"_id": "00000000-0000-4000-8000-0000000a1004", "kind": "anomaly", "offer_id": historyOffer,
		"observation_id": "00000000-0000-4000-8000-0000000a0004", "status": "approved", "reason": "held", "actor": "operator",
		"created_at": now, "decided_at": now, "publication_effect": "history_only"})
	observation("00000000-0000-4000-8000-0000000a0005", otherOffer, now.Add(-time.Hour), "available", 4000, "published")
	observation("00000000-0000-4000-8000-0000000a0006", staleOffer, now.Add(-30*time.Hour), "available", 1000, "published")

	api := loopbackURL(t, "API_URL")
	base := api.JoinPath("api", "v1", "catalog").String()
	client := &http.Client{Timeout: 10 * time.Second}
	getJSON := func(out any, path string, status int) {
		t.Helper()
		resp, err := client.Get(base + path)
		require.NoError(t, err)
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, status, resp.StatusCode, "%s", body)
		require.Equal(t, "no-store", resp.Header.Get("Cache-Control"))
		require.NotContains(t, string(body), "private-")
		if out != nil {
			require.NoError(t, json.Unmarshal(body, out))
		}
	}

	// Search by folded title, GTIN, and brand.
	var byText catalog.ProductPage
	getJSON(&byText, "/products?q=zfilamento+acao", 200)
	require.Len(t, byText.Items, 1)
	require.Equal(t, accent.Hex(), byText.Items[0].ID)
	require.Equal(t, "ZzSprint7 Zfilamento Ação", byText.Items[0].Title)
	require.Equal(t, "Padrão", byText.Items[0].Variant.Description)
	require.Equal(t, "Uma unidade", byText.Items[0].Packaging.Description)
	require.NotNil(t, byText.Items[0].BestPrice)
	require.EqualValues(t, 7990, byText.Items[0].BestPrice.AmountCents)
	require.Equal(t, 2, byText.Items[0].EligibleOfferCount)
	require.Equal(t, 4, byText.Items[0].OfferCount)

	var byGTIN catalog.ProductPage
	getJSON(&byGTIN, "/products?q=00012345600012", 200)
	require.Len(t, byGTIN.Items, 1)
	require.Equal(t, accent.Hex(), byGTIN.Items[0].ID)

	var byBrand catalog.ProductPage
	getJSON(&byBrand, "/products?brand=zzsprint7marca", 200)
	require.Len(t, byBrand.Items, 1)
	require.Equal(t, accent.Hex(), byBrand.Items[0].ID)
	var byPartialBrand catalog.ProductPage
	getJSON(&byPartialBrand, "/products?brand=SPRINT7MAR", 200)
	require.Len(t, byPartialBrand.Items, 1)
	require.Equal(t, accent.Hex(), byPartialBrand.Items[0].ID)
	var literalBrand catalog.ProductPage
	getJSON(&literalBrand, "/products?brand=zzsprint7.%2A", 200)
	require.Empty(t, literalBrand.Items)
	var noBrand catalog.ProductPage
	getJSON(&noBrand, "/products?brand=otherbrand", 200)
	require.Empty(t, noBrand.Items)

	// Best-price order puts products without an eligible price last.
	var ordered catalog.ProductPage
	getJSON(&ordered, "/products?q=zzsprint7&sort=best_price", 200)
	require.Len(t, ordered.Items, 3)
	require.Equal(t, other.Hex(), ordered.Items[0].ID)
	require.Equal(t, accent.Hex(), ordered.Items[1].ID)
	require.Equal(t, stale.Hex(), ordered.Items[2].ID)
	require.Nil(t, ordered.Items[2].BestPrice)

	// Store and availability must match the same offer.
	var storeAvailable catalog.ProductPage
	getJSON(&storeAvailable, "/products?q=zzsprint7&store="+storeB+"&availability=available", 200)
	require.Len(t, storeAvailable.Items, 1)
	require.Equal(t, other.Hex(), storeAvailable.Items[0].ID)
	var noneMatch catalog.ProductPage
	getJSON(&noneMatch, "/products?q=zzsprint7&store="+storeA+"&availability=unavailable", 200)
	require.Empty(t, noneMatch.Items)

	// Stores list uses name and ID order.
	var stores catalog.StorePage
	getJSON(&stores, "/stores?limit=100", 200)
	indexA, indexB := -1, -1
	for i, item := range stores.Items {
		if item.ID == storeA {
			indexA = i
		}
		if item.ID == storeB {
			indexB = i
		}
	}
	require.NotEqual(t, -1, indexA)
	require.NotEqual(t, -1, indexB)
	require.Less(t, indexB, indexA)

	// History filters by offer, store, availability, and period.
	var history catalog.HistoryPage
	getJSON(&history, "/products/"+accent.Hex()+"/history?limit=100", 200)
	require.Len(t, history.Items, 4)
	require.Equal(t, storeA, history.Items[0].StoreID)
	var oneOffer catalog.HistoryPage
	getJSON(&oneOffer, "/products/"+accent.Hex()+"/history?offerId="+offer1.Hex(), 200)
	require.Len(t, oneOffer.Items, 1)
	require.Equal(t, offer1.Hex(), oneOffer.Items[0].OfferID)
	var unavailable catalog.HistoryPage
	getJSON(&unavailable, "/products/"+accent.Hex()+"/history?availability=unavailable", 200)
	require.Len(t, unavailable.Items, 1)
	require.Equal(t, historyOffer.Hex(), unavailable.Items[0].OfferID)
	require.Equal(t, storeB, unavailable.Items[0].StoreID)
	var byPeriod catalog.HistoryPage
	getJSON(&byPeriod, "/products/"+accent.Hex()+"/history?from="+url.QueryEscape(now.Add(-2*time.Hour).Format(time.RFC3339))+"&to="+url.QueryEscape(now.Format(time.RFC3339)), 200)
	require.Len(t, byPeriod.Items, 3)
	var filteredEmpty catalog.HistoryPage
	getJSON(&filteredEmpty, "/products/"+accent.Hex()+"/history?offerId="+offer1.Hex()+"&availability=unavailable", 200)
	require.Empty(t, filteredEmpty.Items)
	getJSON(nil, "/products/"+accent.Hex()+"/history?from="+url.QueryEscape(now.Format(time.RFC3339))+"&to="+url.QueryEscape(now.Add(-2*time.Hour).Format(time.RFC3339)), http.StatusBadRequest)
	getJSON(nil, "/products/"+bson.NewObjectID().Hex()+"/history", http.StatusNotFound)
}

// TestPublicCatalogBeyondTwoThousand places a product beyond the second
// thousand visible products and finds it by search.
func TestPublicCatalogBeyondTwoThousand(t *testing.T) {
	db := catalogAdmin(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	source := "public-scale-source"
	total := 2000
	ids := make([]bson.ObjectID, 0, total+1)
	products := make([]any, 0, total+1)
	offers := make([]any, 0, total+1)
	observations := make([]any, 0, total+1)
	publications := make([]any, 0, total+1)
	add := func(index int, id bson.ObjectID, title string) {
		observationID := fmt.Sprintf("00000000-0000-4000-8000-%012d", index)
		ids = append(ids, id)
		products = append(products, bson.M{"_id": id, "title_normalized": title, "display_title": title,
			"search":  bson.M{"title": title},
			"variant": bson.M{"description": "Padrão"}, "packaging": bson.M{"description": "Uma unidade", "unit_count": int32(1)},
			"created_at": now, "updated_at": now})
		offers = append(offers, bson.M{"_id": id, "source_id": source, "normalized_url": "https://public-scale.test/" + id.Hex(),
			"active": true, "created_at": now, "updated_at": now,
			"link": bson.M{"product_id": id, "evidence_method": "brand_model", "evidence_reference": "scale", "actor_id": bson.NewObjectID(),
				"verified_at": now, "variant": "Padrão", "packaging": "Uma unidade", "unit_count": int32(1), "brand": "scale", "model": "scale"}})
		observations = append(observations, bson.M{"_id": observationID, "offer_id": id, "collected_at": now.Add(-time.Hour),
			"adapter_version": "test", "identity_evidence": bson.M{"title": "Observed"}, "stock_evidence": bson.M{},
			"availability": "available", "price_cents": int64(1000 + index), "payment_condition": "pix"})
		publications = append(publications, bson.M{"_id": observationID, "offer_id": id, "collected_at": now.Add(-time.Hour), "decided_at": now, "decision": "published", "reason": "scale"})
	}
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = db.Collection("catalog_sources").DeleteOne(ctx, bson.M{"_id": source})
		_, _ = db.Collection("catalog_offers").DeleteMany(ctx, bson.M{"_id": bson.M{"$in": ids}})
		_, _ = db.Collection("product_identities").DeleteMany(ctx, bson.M{"_id": bson.M{"$in": ids}})
		_, _ = db.Collection("offer_publications").DeleteMany(ctx, bson.M{"offer_id": bson.M{"$in": ids}})
		_, _ = db.Collection("price_observations").DeleteMany(ctx, bson.M{"offer_id": bson.M{"$in": ids}})
	})
	_, err := db.Collection("catalog_sources").InsertOne(t.Context(), publicSearchSource(source, "Scale Store"))
	require.NoError(t, err)
	for i := 0; i < total; i++ {
		add(i, bson.NewObjectID(), fmt.Sprintf("zzscale filler %04d", i))
	}
	target := bson.NewObjectID()
	add(total, target, "zzscale unique zebra marker")
	for collection, docs := range map[string][]any{
		"product_identities": products, "catalog_offers": offers,
		"price_observations": observations, "offer_publications": publications,
	} {
		_, err := db.Collection(collection).InsertMany(t.Context(), docs)
		require.NoError(t, err, collection)
	}
	base := loopbackURL(t, "API_URL").JoinPath("api", "v1", "catalog", "products").String()
	client := &http.Client{Timeout: 20 * time.Second}
	resp, err := client.Get(base + "?q=zzscale+unique+zebra")
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode, "%s", body)
	var page catalog.ProductPage
	require.NoError(t, json.Unmarshal(body, &page))
	require.Len(t, page.Items, 1)
	require.Equal(t, target.Hex(), page.Items[0].ID)
}

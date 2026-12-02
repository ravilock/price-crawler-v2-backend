//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestCatalogRestartRecovery(t *testing.T) {
	db := catalogAdmin(t)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Millisecond)
	product, offer, actor := bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID()
	monitorIDs := []bson.ObjectID{bson.NewObjectID(), bson.NewObjectID()}
	source := "restart-recovery-test"
	keys := []string{"90000000-0000-4000-8000-000000000001", "90000000-0000-4000-8000-000000000002", "90000000-0000-4000-8000-000000000003", "90000000-0000-4000-8000-000000000004"}
	t.Cleanup(func() {
		for _, name := range []string{"offer_publications", "price_observations", "collection_attempts"} {
			_, _ = db.Collection(name).DeleteMany(context.Background(), bson.M{"offer_id": offer})
		}
		_, _ = db.Collection("catalog_offers").DeleteOne(context.Background(), bson.M{"_id": offer})
		_, _ = db.Collection("monitorings").DeleteMany(context.Background(), bson.M{"_id": bson.M{"$in": monitorIDs}})
		_, _ = db.Collection("product_identities").DeleteOne(context.Background(), bson.M{"_id": product})
		_, _ = db.Collection("source_request_state").DeleteOne(context.Background(), bson.M{"_id": source})
		_, _ = db.Collection("catalog_sources").DeleteOne(context.Background(), bson.M{"_id": source})
	})
	insert := func(name string, doc bson.M) {
		t.Helper()
		_, err := db.Collection(name).InsertOne(ctx, doc)
		require.NoError(t, err)
	}
	insert("catalog_sources", bson.M{"_id": source, "scope": "test", "host": "restart.test", "store_name": "Controlled", "category": "test", "allowed_paths": bson.A{"/"}, "allowed_query_parameters": bson.A{}, "sample_urls": bson.A{"https://restart.test/1"}, "data_use": "test", "retention_days": int32(30), "block_policy": "stop", "active": true, "minimum_interval_seconds": int32(10), "active_offer_limit": int32(100), "redirect_hosts": bson.A{}, "adapter_version": "test", "approval_id": "test"})
	insert("product_identities", bson.M{"_id": product, "title_normalized": "restart test", "variant": bson.M{"description": "one"}, "packaging": bson.M{"description": "one", "unit_count": int32(1)}, "created_at": now, "updated_at": now})
	for i, owner := range []string{"650000000000000000000001", "650000000000000000000002"} {
		ownerID, err := bson.ObjectIDFromHex(owner)
		require.NoError(t, err)
		insert("monitorings", bson.M{"_id": monitorIDs[i], "owner_id": ownerID, "product_id": product, "active": true, "created_at": now, "updated_at": now})
	}
	insert("catalog_offers", bson.M{"_id": offer, "source_id": source, "normalized_url": "https://restart.test/1", "active": true, "created_at": now, "updated_at": now, "link": bson.M{"product_id": product, "evidence_method": "brand_model", "evidence_reference": "test", "actor_id": actor, "verified_at": now, "brand": "test", "model": "test"}})
	for i, key := range keys {
		insert("collection_attempts", bson.M{"_id": key, "offer_id": offer, "source_id": source, "actor_id": actor, "started_at": now.Add(time.Duration(i) * time.Second), "status": "processing"})
		if i < 3 {
			when := now.Add(time.Duration(i) * time.Second)
			insert("price_observations", bson.M{"_id": key, "offer_id": offer, "collected_at": when, "adapter_version": "test", "identity_evidence": bson.M{}, "stock_evidence": bson.M{}, "availability": "available", "price_cents": int64(100), "payment_condition": "pix"})
			if i < 2 {
				insert("offer_publications", bson.M{"_id": key, "offer_id": offer, "collected_at": when, "decided_at": now, "decision": "published", "reason": "accepted"})
			}
		}
	}
	insert("source_request_state", bson.M{"_id": source, "next_start_at": now.Add(time.Hour), "updated_at": now, "block_id": keys[2], "block_reason": "test"})
	kc := newKeycloakFixture(t)
	manager := kc.provisionUser(t)
	kc.appRoles(t).assignOnly(t, manager, "manager")
	token := kc.signIn(t, manager)
	base := loopbackURL(t, "API_URL").JoinPath("api", "v1").String()
	client := &http.Client{Timeout: 10 * time.Second}
	request := func(method, path, key string) []byte {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, base+path, nil)
		require.NoError(t, err)
		req.Header.Set("Authorization", "Bearer "+token)
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		resp, err := client.Do(req)
		require.NoError(t, err)
		defer func() { _ = resp.Body.Close() }()
		data, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode, "%s", data)
		return data
	}
	statusPath := "/operations/catalog/offers/" + offer.Hex() + "/collections/" + keys[0]
	statusBefore := request("GET", statusPath, "")
	historyPath := "/catalog/products/" + product.Hex() + "/history"
	before := request("GET", historyPath, "")
	var savedOffer bson.M
	require.NoError(t, db.Collection("catalog_offers").FindOne(ctx, bson.M{"_id": offer}).Decode(&savedOffer))
	savedMonitors := make([]bson.M, len(monitorIDs))
	for i, id := range monitorIDs {
		require.NoError(t, db.Collection("monitorings").FindOne(ctx, bson.M{"_id": id}).Decode(&savedMonitors[i]))
	}
	t.Logf("before restart: product=%s offer=%s observations=%s,%s collected_at=%s,%s price_cents=100 history_count=2", product.Hex(), offer.Hex(), keys[0], keys[1], now.Format(time.RFC3339Nano), now.Add(time.Second).Format(time.RFC3339Nano))
	t.Logf("before restart: monitorings=%s,%s owners=%s,%s link_product=%s", monitorIDs[0].Hex(), monitorIDs[1].Hex(), savedMonitors[0]["owner_id"].(bson.ObjectID).Hex(), savedMonitors[1]["owner_id"].(bson.ObjectID).Hex(), product.Hex())
	dir := requiredSetting(t, "STACK_DIR")
	project := os.Getenv("COMPOSE_PROJECT_NAME")
	upgrade := exec.CommandContext(ctx, "bash", filepath.Join(dir, "scripts", "db.sh"), "init")
	upgradeOutput, upgradeErr := upgrade.CombinedOutput()
	require.NoError(t, upgradeErr, "%s", upgradeOutput)
	require.JSONEq(t, string(statusBefore), string(request("GET", statusPath, "")))
	require.True(t, strings.HasPrefix(project, "price-crawler-integration-"))
	args := []string{"compose", "--env-file", filepath.Join(dir, ".env.example"), "--project-directory", dir, "-p", project, "-f", filepath.Join(dir, "docker-compose.yaml"), "restart", "api"}
	output, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	require.NoError(t, err, "%s", output)
	require.Eventually(t, func() bool {
		resp, err := client.Get(loopbackURL(t, "API_URL").JoinPath("readyz/public").String())
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 60*time.Second, time.Second)
	client = &http.Client{Timeout: 10 * time.Second}
	require.JSONEq(t, string(before), string(request("GET", historyPath, "")))
	require.JSONEq(t, string(statusBefore), string(request("GET", statusPath, "")))
	var afterOffer bson.M
	require.NoError(t, db.Collection("catalog_offers").FindOne(ctx, bson.M{"_id": offer}).Decode(&afterOffer))
	require.Equal(t, savedOffer, afterOffer)
	for i, id := range monitorIDs {
		var record bson.M
		require.NoError(t, db.Collection("monitorings").FindOne(ctx, bson.M{"_id": id}).Decode(&record))
		require.Equal(t, savedMonitors[i], record)
	}
	t.Log("after restart: history, offer link, and both monitoring records match")
	var savedOutcome catalog.CollectionResult
	require.NoError(t, json.Unmarshal(request("GET", "/operations/catalog/offers/"+offer.Hex()+"/collections/"+keys[0], ""), &savedOutcome))
	require.Equal(t, keys[0], savedOutcome.RequestID)
	require.Equal(t, offer.Hex(), savedOutcome.OfferID)
	require.Equal(t, "published", savedOutcome.Status)
	require.NotNil(t, savedOutcome.CollectedAt)
	require.Equal(t, now, *savedOutcome.CollectedAt)
	t.Logf("lost response after restart: request=%s returned saved status=%s collected_at=%s", keys[0], savedOutcome.Status, savedOutcome.CollectedAt.Format(time.RFC3339Nano))
	path := "/operations/catalog/offers/" + offer.Hex() + "/collections"
	observationsBefore, err := db.Collection("price_observations").CountDocuments(ctx, bson.M{"offer_id": offer})
	require.NoError(t, err)
	publicationsBefore, err := db.Collection("offer_publications").CountDocuments(ctx, bson.M{"offer_id": offer})
	require.NoError(t, err)
	var stateBefore bson.M
	require.NoError(t, db.Collection("source_request_state").FindOne(ctx, bson.M{"_id": source}).Decode(&stateBefore))
	attemptsBefore := make([]bson.M, 2)
	for i := range attemptsBefore {
		require.NoError(t, db.Collection("collection_attempts").FindOne(ctx, bson.M{"_id": keys[i+2]}).Decode(&attemptsBefore[i]))
	}
	for i, reason := range []string{"publication_pending", "collection_interrupted"} {
		var status catalog.CollectionResult
		require.NoError(t, json.Unmarshal(request("GET", path+"/"+keys[i+2], ""), &status))
		require.Equal(t, "interrupted", status.Status)
		require.Equal(t, reason, status.Reason)
		if i == 0 {
			require.NotNil(t, status.CollectedAt)
			require.Equal(t, now.Add(2*time.Second), *status.CollectedAt)
		} else {
			require.Nil(t, status.CollectedAt)
		}
		t.Logf("status after restart: request=%s status=%s reason=%s", keys[i+2], status.Status, status.Reason)
	}
	var stateAfter bson.M
	require.NoError(t, db.Collection("source_request_state").FindOne(ctx, bson.M{"_id": source}).Decode(&stateAfter))
	require.Equal(t, stateBefore, stateAfter)
	for i := range attemptsBefore {
		var attempt bson.M
		require.NoError(t, db.Collection("collection_attempts").FindOne(ctx, bson.M{"_id": keys[i+2]}).Decode(&attempt))
		require.Equal(t, attemptsBefore[i], attempt)
	}
	observationsAfterReads, err := db.Collection("price_observations").CountDocuments(ctx, bson.M{"offer_id": offer})
	require.NoError(t, err)
	require.Equal(t, observationsBefore, observationsAfterReads, "status reads must not change observations")
	publicationsAfterReads, err := db.Collection("offer_publications").CountDocuments(ctx, bson.M{"offer_id": offer})
	require.NoError(t, err)
	require.Equal(t, publicationsBefore, publicationsAfterReads, "status reads must not change publications")
	t.Log("status reads: source state, attempts, observations, and publications unchanged")
	count, err := db.Collection("offer_publications").CountDocuments(ctx, bson.M{"offer_id": offer})
	require.NoError(t, err)
	require.EqualValues(t, 2, count)
	count, err = db.Collection("collection_attempts").CountDocuments(ctx, bson.M{"_id": bson.M{"$in": keys}, "status": "processing"})
	require.NoError(t, err)
	require.EqualValues(t, 4, count)
	var result catalog.CollectionResult
	require.NoError(t, json.Unmarshal(request("POST", path, keys[2]), &result))
	require.Equal(t, keys[2], result.RequestID)
	require.Equal(t, offer.Hex(), result.OfferID)
	require.Equal(t, "published", result.Status)
	require.Equal(t, now.Add(2*time.Second), *result.CollectedAt)
	t.Logf("recovery: request=%s status=%s collected_at=%s", result.RequestID, result.Status, result.CollectedAt.Format(time.RFC3339Nano))
	observationsAfterRecovery, err := db.Collection("price_observations").CountDocuments(ctx, bson.M{"offer_id": offer})
	require.NoError(t, err)
	publicationsAfterRecovery, err := db.Collection("offer_publications").CountDocuments(ctx, bson.M{"offer_id": offer})
	require.NoError(t, err)
	require.EqualValues(t, observationsBefore, observationsAfterRecovery)
	require.EqualValues(t, publicationsBefore+1, publicationsAfterRecovery)
	var replay catalog.CollectionResult
	require.NoError(t, json.Unmarshal(request("POST", path, keys[2]), &replay))
	require.Equal(t, result, replay)
	var priorReplay catalog.CollectionResult
	require.NoError(t, json.Unmarshal(request("POST", path, keys[0]), &priorReplay))
	require.Equal(t, keys[0], priorReplay.RequestID)
	require.Equal(t, "published", priorReplay.Status)
	require.Equal(t, now, *priorReplay.CollectedAt)
	observationsAfterReplay, err := db.Collection("price_observations").CountDocuments(ctx, bson.M{"offer_id": offer})
	require.NoError(t, err)
	publicationsAfterReplay, err := db.Collection("offer_publications").CountDocuments(ctx, bson.M{"offer_id": offer})
	require.NoError(t, err)
	require.Equal(t, observationsAfterRecovery, observationsAfterReplay, "replay must not add an observation")
	require.Equal(t, publicationsAfterRecovery, publicationsAfterReplay, "replay must not add a publication")
	t.Log("lost responses: recovered and prior keys returned saved outcomes with no new records")
}

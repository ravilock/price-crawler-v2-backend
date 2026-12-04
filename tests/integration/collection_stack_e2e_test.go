//go:build integration && e2e

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// TestControlledStackEndToEndCollection drives the running stack: the API
// container, the RabbitMQ broker, and two worker containers. It seeds an
// approved source and a linked offer, mints a manager token, queues a manual
// collection through the API, and reads the durable outcome from the worker.
// The workers join the host network, so the source host is loopback and the
// test-scope source rule permits the controlled store.
func TestControlledStackEndToEndCollection(t *testing.T) {
	storeURL, err := url.Parse(requiredSetting(t, "CATALOG_STORE_URL"))
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1", storeURL.Hostname())

	db := catalogAdmin(t)
	sourceID := "stack-e2e"
	t.Cleanup(func() { cleanupJobStack(db, sourceID) })
	cleanupJobStack(db, sourceID)

	offerID, productID := bson.NewObjectID(), bson.NewObjectID()
	now := time.Now().UTC()
	offerURL := storeURL.JoinPath("/offer/1").String()
	t.Cleanup(func() {
		_, _ = db.Collection("product_identities").DeleteOne(t.Context(), bson.M{"_id": productID})
	})

	_, err = db.Collection("catalog_sources").InsertOne(t.Context(), bson.M{
		"_id": sourceID, "scope": "test", "host": storeURL.Hostname(), "store_name": "Controlled",
		"category": "controlled", "allowed_paths": bson.A{"/offer/1"},
		"allowed_query_parameters": bson.A{}, "sample_urls": bson.A{offerURL},
		"data_use": "test", "retention_days": int32(30), "block_policy": "stop", "active": true,
		"minimum_interval_seconds": int32(10), "active_offer_limit": int32(100),
		"redirect_hosts": bson.A{}, "adapter_version": "test", "approval_id": "stack-approval",
	})
	require.NoError(t, err)
	_, err = db.Collection("product_identities").InsertOne(t.Context(), bson.M{
		"_id": productID, "title_normalized": "controlled offer", "gtin": "00012345600012",
		"variant": bson.M{"description": "blue"}, "packaging": bson.M{"description": "single", "unit_count": int32(1)},
		"created_at": now, "updated_at": now,
	})
	require.NoError(t, err)
	_, err = db.Collection("catalog_offers").InsertOne(t.Context(), bson.M{
		"_id": offerID, "source_id": sourceID, "normalized_url": offerURL,
		"active": true, "next_due_at": now.Add(-time.Minute), "created_at": now, "updated_at": now,
		"link": bson.M{"product_id": productID, "evidence_method": "gtin", "evidence_reference": "stack", "actor_id": bson.NewObjectID(), "verified_at": now, "gtin": "00012345600012"},
	})
	require.NoError(t, err)

	// A manager token from the running Keycloak realm authorizes the request.
	kc := newKeycloakFixture(t)
	roles := kc.appRoles(t)
	manager := kc.provisionUser(t)
	roles.assignOnly(t, manager, "manager")
	token := kc.signIn(t, manager)

	apiURL := requiredSetting(t, "API_URL")
	entrepreneur := kc.provisionUser(t)
	roles.assignOnly(t, entrepreneur, "entrepreneur")
	ownerToken := kc.signIn(t, entrepreneur)
	_, err = requestProfile(t.Context(), kc.client, apiURL+"/api/v1/me", ownerToken)
	require.NoError(t, err)
	base := apiURL + "/api/v1"
	status, _, payload, err := monitoringRequest(t.Context(), kc.client, base, ownerToken, http.MethodPost, "/monitorings", fmt.Sprintf(`{"productId":%q}`, productID.Hex()))
	require.NoError(t, err)
	require.Equal(t, http.StatusCreated, status, string(payload))
	var monitoring monitoringResponse
	require.NoError(t, json.Unmarshal(payload, &monitoring))
	monitoringID, err := bson.ObjectIDFromHex(monitoring.ID)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = db.Collection("alert_notifications").DeleteMany(context.Background(), bson.M{"product_id": productID})
		_, _ = db.Collection("alert_rules").DeleteMany(context.Background(), bson.M{"monitoring_id": monitoringID})
		_, _ = db.Collection("alert_publication_events").DeleteMany(context.Background(), bson.M{"product_id": productID})
		_, _ = db.Collection("monitorings").DeleteOne(context.Background(), bson.M{"_id": monitoringID})
	})
	rulesPath := "/monitorings/" + monitoring.ID + "/rules"
	status, _, payload, err = monitoringRequest(t.Context(), kc.client, base, ownerToken, http.MethodPost, rulesPath, `{"type":"target_price","targetPriceCents":10000}`)
	require.NoError(t, err)
	require.Equal(t, http.StatusCreated, status, string(payload))
	key := "7e000000-0000-4000-8000-000000000001"
	path := apiURL + "/api/v1/operations/catalog/offers/" + offerID.Hex() + "/jobs"

	before := storeRequests(t, storeURL, "/offer/1")

	// Stop the workers so only the API can publish the job. A stopped worker
	// cannot run its recovery scan, so a failed API send cannot be covered.
	workerIDs := workerContainers(t)
	stopWorkers(t, workerIDs)

	status, body := stackAPICall(t, kc, token, http.MethodPost, path, key, nil)
	require.Equal(t, http.StatusAccepted, status, string(body))
	var pending catalog.CollectionJobView
	require.NoError(t, json.Unmarshal(body, &pending))
	require.Equal(t, models.JobStatusPending, pending.Status)

	// The API publishes before it returns. The workers are stopped, so this
	// state can only come from the API dispatch.
	require.Equal(t, models.JobDispatchSent, jobDispatchState(t, db, pending.ID))

	// Start the workers. They consume the queued job and complete the cycle.
	startWorkers(t, workerIDs)
	started := time.Now()
	require.Eventually(t, func() bool {
		code, payload := stackAPICall(t, kc, token, http.MethodGet, apiURL+"/api/v1/operations/catalog/jobs/"+pending.ID, "", nil)
		if code != http.StatusOK {
			return false
		}
		var view catalog.CollectionJobView
		return json.Unmarshal(payload, &view) == nil && view.Status == models.JobStatusCompleted
	}, 90*time.Second, 500*time.Millisecond)
	duration := time.Since(started)

	require.EqualValues(t, 1, countDocuments(t, db, "price_observations", bson.M{"offer_id": offerID}))
	require.EqualValues(t, 1, countDocuments(t, db, "offer_publications", bson.M{"offer_id": offerID}))
	require.Equal(t, 1, storeRequests(t, storeURL, "/offer/1")-before)

	// A direct publication reaches the owner through the notification API.
	readNotifications := func() []struct {
		ID            string     `json:"id"`
		ObservationID string     `json:"observationId"`
		ReadAt        *time.Time `json:"readAt"`
		ProductTitle  string     `json:"productTitle"`
		StoreName     string     `json:"storeName"`
	} {
		t.Helper()
		code, _, raw, requestErr := monitoringRequest(t.Context(), kc.client, base, ownerToken, http.MethodGet, "/notifications", "")
		require.NoError(t, requestErr)
		require.Equal(t, http.StatusOK, code, string(raw))
		var response struct {
			Items []struct {
				ID            string     `json:"id"`
				ObservationID string     `json:"observationId"`
				ReadAt        *time.Time `json:"readAt"`
				ProductTitle  string     `json:"productTitle"`
				StoreName     string     `json:"storeName"`
			} `json:"items"`
		}
		require.NoError(t, json.Unmarshal(raw, &response))
		return response.Items
	}
	require.Eventually(t, func() bool { return len(readNotifications()) == 1 }, 60*time.Second, time.Second)

	// A read must survive an API restart. Stop the API after the owner marks the
	// direct-publication notification as read, then read it again.
	directNotifications := readNotifications()
	require.Len(t, directNotifications, 1)
	// The alert names the product and the store of the triggering offer.
	require.Equal(t, "controlled offer", directNotifications[0].ProductTitle)
	require.Equal(t, "Controlled", directNotifications[0].StoreName)
	notificationPath := "/notifications/" + directNotifications[0].ID

	// A second entrepreneur cannot read the first owner's notification.
	stranger := kc.provisionUser(t)
	roles.assignOnly(t, stranger, "entrepreneur")
	strangerToken := kc.signIn(t, stranger)
	strangerStatus, _, _, strangerErr := monitoringRequest(t.Context(), kc.client, base, strangerToken, http.MethodGet, notificationPath, "")
	require.NoError(t, strangerErr)
	require.Equal(t, http.StatusNotFound, strangerStatus, "a foreign owner cannot read the notification")

	status, _, payload, err = monitoringRequest(t.Context(), kc.client, base, ownerToken, http.MethodPatch, notificationPath+"/read", "")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, status, string(payload))
	require.NoError(t, exec.CommandContext(t.Context(), "docker", "restart", apiContainer(t)).Run(), "restart the API container")
	require.Eventually(t, func() bool {
		code, _, raw, requestErr := monitoringRequest(t.Context(), kc.client, base, ownerToken, http.MethodGet, notificationPath, "")
		if requestErr != nil || code != http.StatusOK {
			return false
		}
		var saved struct {
			ReadAt *time.Time `json:"readAt"`
		}
		return json.Unmarshal(raw, &saved) == nil && saved.ReadAt != nil
	}, 90*time.Second, time.Second)

	// The anomaly rule requires five previous prices. The live collection
	// supplies one, and these older records supply the other four.
	for i := 1; i <= 4; i++ {
		id := fmt.Sprintf("7e000000-0000-4000-8000-%012d", 100+i)
		collected := now.Add(-time.Duration(i) * time.Hour).UTC().Truncate(time.Millisecond)
		_, err = db.Collection("price_observations").InsertOne(t.Context(), bson.M{
			"_id": id, "offer_id": offerID, "collected_at": collected,
			"adapter_version": "test", "identity_evidence": bson.M{}, "stock_evidence": bson.M{},
			"availability": "available", "price_cents": int64(10000), "payment_condition": "cash",
		})
		require.NoError(t, err)
		_, err = db.Collection("offer_publications").InsertOne(t.Context(), bson.M{
			"_id": id, "offer_id": offerID, "collected_at": collected,
			"decided_at": collected, "decision": "published", "reason": "accepted",
		})
		require.NoError(t, err)
	}

	// A second rule waits for an anomaly approval below its target price.
	status, _, payload, err = monitoringRequest(t.Context(), kc.client, base, ownerToken, http.MethodPost, rulesPath, `{"type":"target_price","targetPriceCents":5000}`)
	require.NoError(t, err)
	require.Equal(t, http.StatusCreated, status, string(payload))
	updateStorePrice(t, storeURL, "40.00")
	t.Cleanup(func() { updateStorePrice(t, storeURL, "100.00") })
	time.Sleep(11 * time.Second)
	status, body = stackAPICall(t, kc, token, http.MethodPost, path, "7e000000-0000-4000-8000-000000000002", nil)
	require.Equal(t, http.StatusAccepted, status, string(body))
	var anomalyReview struct {
		ID            string `bson:"_id"`
		ObservationID string `bson:"observation_id"`
	}
	require.Eventually(t, func() bool {
		return db.Collection("catalog_reviews").FindOne(t.Context(), bson.M{"offer_id": offerID, "kind": "anomaly", "status": "pending"}).Decode(&anomalyReview) == nil
	}, 90*time.Second, time.Second)
	require.Len(t, readNotifications(), 1)
	status, _, payload, err = monitoringRequest(t.Context(), kc.client, base, token, http.MethodPut, "/operations/catalog/reviews/"+anomalyReview.ID+"/decision", `{"decision":"approve","reason":"confirmed"}`)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, status, string(payload))
	require.Eventually(t, func() bool {
		for _, notification := range readNotifications() {
			if notification.ObservationID == anomalyReview.ObservationID {
				return true
			}
		}
		return false
	}, 60*time.Second, time.Second)

	// A repeated request key returns the saved outcome and sends no new work.
	status, body = stackAPICall(t, kc, token, http.MethodPost, path, key, nil)
	require.Equal(t, http.StatusOK, status, string(body))
	var saved catalog.CollectionJobView
	require.NoError(t, json.Unmarshal(body, &saved))
	require.Equal(t, pending.ID, saved.ID)
	require.EqualValues(t, 6, countDocuments(t, db, "price_observations", bson.M{"offer_id": offerID}))

	t.Logf("stack e2e collection: offer=%s domain_requests=%d duration=%s", offerID.Hex(), storeRequests(t, storeURL, "/offer/1")-before, duration.Round(time.Millisecond))
}

func updateStorePrice(t *testing.T, storeURL *url.URL, price string) {
	t.Helper()
	body := fmt.Sprintf(`{"path":"/offer/1","price":%q}`, price)
	response, err := http.Post(storeURL.JoinPath("/control").String(), "application/json", strings.NewReader(body))
	require.NoError(t, err)
	defer func() { _ = response.Body.Close() }()
	require.Equal(t, http.StatusOK, response.StatusCode)
}

// stackAPICall performs one authenticated API request and returns the status
// and a bounded body.
func stackAPICall(t *testing.T, kc keycloakFixture, token, method, endpoint, key string, body []byte) (int, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, endpoint, reader)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+token)
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := kc.client.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	payload, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	require.NoError(t, err)
	return resp.StatusCode, payload
}

// storeRequests reads one path count from the host-controlled store.
func storeRequests(t *testing.T, storeURL *url.URL, path string) int {
	t.Helper()
	resp, err := http.Get(storeURL.JoinPath("/control/requests").String())
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var counts map[string]int
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&counts))
	return counts[path]
}

func countDocuments(t *testing.T, db *mongo.Database, collection string, filter bson.M) int64 {
	t.Helper()
	count, err := db.Collection(collection).CountDocuments(t.Context(), filter)
	require.NoError(t, err)
	return count
}

// jobDispatchState reads the durable delivery state of one saved cycle.
func jobDispatchState(t *testing.T, db *mongo.Database, jobID string) string {
	t.Helper()
	var job struct {
		DispatchState string `bson:"dispatch_state"`
	}
	require.NoError(t, db.Collection("catalog_jobs").FindOne(t.Context(), bson.M{"_id": jobID}).Decode(&job))
	return job.DispatchState
}

// apiContainer returns the running API container ID of this stack.
func apiContainer(t *testing.T) string {
	t.Helper()
	project := os.Getenv("COMPOSE_PROJECT_NAME")
	require.NotEmpty(t, project, "COMPOSE_PROJECT_NAME is required for the stack test")
	output, err := exec.CommandContext(t.Context(), "docker", "ps", "-q",
		"--filter", "label=com.docker.compose.project="+project,
		"--filter", "label=com.docker.compose.service=api").Output()
	require.NoError(t, err, "list the API container")
	ids := strings.Fields(string(output))
	require.Len(t, ids, 1, "expected one running API container")
	return ids[0]
}

// workerContainers returns the running worker container IDs of this stack.
func workerContainers(t *testing.T) []string {
	t.Helper()
	project := os.Getenv("COMPOSE_PROJECT_NAME")
	require.NotEmpty(t, project, "COMPOSE_PROJECT_NAME is required for the stack test")
	output, err := exec.CommandContext(t.Context(), "docker", "ps", "-q",
		"--filter", "label=com.docker.compose.project="+project,
		"--filter", "label=com.docker.compose.service=worker").Output()
	require.NoError(t, err, "list the worker containers")
	ids := strings.Fields(string(output))
	require.Len(t, ids, 2, "expected two running worker containers")
	return ids
}

func stopWorkers(t *testing.T, ids []string) {
	t.Helper()
	require.NoError(t, exec.CommandContext(t.Context(), "docker", append([]string{"stop"}, ids...)...).Run(), "stop the worker containers")
}

func startWorkers(t *testing.T, ids []string) {
	t.Helper()
	require.NoError(t, exec.CommandContext(t.Context(), "docker", append([]string{"start"}, ids...)...).Run(), "start the worker containers")
}

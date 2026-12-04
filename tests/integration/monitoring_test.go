//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type monitoringResponse struct {
	ID        string    `json:"id"`
	ProductID string    `json:"productId"`
	Active    bool      `json:"active"`
	CreatedAt time.Time `json:"createdAt"`
	UpdatedAt time.Time `json:"updatedAt"`
}

func TestLiveMonitorings(t *testing.T) {
	kc := newKeycloakFixture(t)
	base := loopbackURL(t, "API_URL").JoinPath("api", "v1").String()
	roles := kc.appRoles(t)
	db := monitoringDatabase(t)
	profiles := db.Collection("user_profiles")
	records := db.Collection("monitorings")
	products := db.Collection("product_identities")
	var product struct {
		ID        bson.ObjectID `bson:"_id"`
		Title     string        `bson:"title_normalized"`
		Variant   struct{ Description string }
		Packaging struct{ Description string }
	}
	require.True(t, products.FindOne(t.Context(), bson.D{}).Decode(&product) == nil, "expected a seeded canonical product")
	createBody := fmt.Sprintf(`{"productId":%q}`, product.ID.Hex())
	listPath := "/monitorings"
	selectorPath := "/monitoring-products"
	missingPath := listPath + "/" + bson.NewObjectID().Hex()
	request := func(t *testing.T, token, method, path, body string, status int) []byte {
		t.Helper()
		got, headers, data, err := monitoringRequest(t.Context(), kc.client, base, token, method, path, body)
		require.NoError(t, err)
		require.Equal(t, status, got, "%s %s", method, path)
		if status == http.StatusUnauthorized {
			require.Equal(t, "Bearer", headers.Get("WWW-Authenticate"))
		}
		return data
	}

	for _, role := range []string{"visitor", "invalid", "end_user", "manager", "admin"} {
		t.Run(role, func(t *testing.T) {
			token, status := "", http.StatusUnauthorized
			var subject string
			switch role {
			case "visitor":
			case "invalid":
				token = "malformed-token"
			default:
				user := kc.provisionUser(t)
				subject = user.subject
				roles.assignOnly(t, user, role)
				token, status = kc.signIn(t, user), http.StatusForbidden
			}
			for _, attempt := range []struct{ method, path, body string }{
				{"GET", selectorPath, ""}, {"GET", listPath, ""}, {"POST", listPath, createBody},
				{"GET", missingPath, ""}, {"PATCH", missingPath, `{"active":false}`}, {"DELETE", missingPath, ""},
			} {
				request(t, token, attempt.method, attempt.path, attempt.body, status)
			}
			if subject != "" {
				count, err := profiles.CountDocuments(t.Context(), bson.M{"keycloak_subject": subject})
				require.NoError(t, err)
				require.Zero(t, count)
			}
		})
	}

	ownerToken := func() (fixtureUser, string) {
		user := kc.provisionUser(t)
		roles.assignOnly(t, user, "entrepreneur")
		return user, kc.signIn(t, user)
	}
	alice, aliceToken := ownerToken()
	_, bobToken := ownerToken()
	subject := bson.M{"keycloak_subject": alice.subject}
	count, err := profiles.CountDocuments(t.Context(), subject)
	require.True(t, err == nil && count == 0, "fixture owner must start without a profile")

	const attempts = 8
	type result struct {
		status int
		header http.Header
		body   []byte
		err    error
	}
	results := make(chan result, attempts)
	start := make(chan struct{})
	for range attempts {
		go func() {
			<-start
			status, header, body, err := monitoringRequest(t.Context(), kc.client, base, aliceToken, "POST", listPath, createBody)
			results <- result{status, header, body, err}
		}()
	}
	close(start)
	var created monitoringResponse
	creates := 0
	for range attempts {
		r := <-results
		require.NoError(t, r.err)
		if r.status == http.StatusCreated {
			creates++
			require.NoError(t, json.Unmarshal(r.body, &created))
			require.Equal(t, "/api/v1/monitorings/"+created.ID, r.header.Get("Location"))
		} else {
			require.Equal(t, http.StatusConflict, r.status)
		}
	}
	require.Equal(t, 1, creates)
	require.True(t, created.Active)
	require.Equal(t, product.ID.Hex(), created.ProductID)
	require.False(t, created.CreatedAt.IsZero())
	require.Equal(t, created.CreatedAt, created.UpdatedAt)

	var owner struct {
		ID bson.ObjectID `bson:"_id"`
	}
	count, err = profiles.CountDocuments(t.Context(), subject)
	require.True(t, err == nil && count == 1, "concurrent first creates must provision one profile")
	require.True(t, profiles.FindOne(t.Context(), subject).Decode(&owner) == nil, "cannot resolve the persisted owner")
	id, err := bson.ObjectIDFromHex(created.ID)
	require.NoError(t, err)
	require.True(t, records.FindOne(t.Context(), bson.M{
		"_id": id, "owner_id": owner.ID, "product_id": product.ID, "active": true,
		"created_at": bson.M{"$type": "date"}, "updated_at": bson.M{"$type": "date"},
	}).Err() == nil, "expected BSON references, timestamps and activation")

	var choices []struct{ ID, Title, Variant, Packaging string }
	require.NoError(t, json.Unmarshal(request(t, aliceToken, "GET", selectorPath, "", 200), &choices))
	found := false
	for i, choice := range choices {
		if i > 0 {
			previous := choices[i-1]
			require.True(t, previous.Title < choice.Title || previous.Title == choice.Title && previous.ID < choice.ID,
				"selector must order by title and ID")
		}
		if choice.ID == product.ID.Hex() {
			found = true
			require.Equal(t, product.Title, choice.Title)
			require.Equal(t, product.Variant.Description, choice.Variant)
			require.Equal(t, product.Packaging.Description, choice.Packaging)
		}
		require.NotEmpty(t, choice.Title)
		require.NotEmpty(t, choice.Variant)
		require.NotEmpty(t, choice.Packaging)
	}

	require.True(t, found, "selector must contain the seeded product")

	detailPath := listPath + "/" + created.ID
	var detail monitoringResponse
	require.NoError(t, json.Unmarshal(request(t, aliceToken, "GET", detailPath, "", 200), &detail))
	require.Equal(t, created, detail)
	require.JSONEq(t, "[]", string(request(t, bobToken, "GET", listPath, "", 200)))
	var second monitoringResponse
	require.NoError(t, json.Unmarshal(request(t, bobToken, "POST", listPath, createBody, 201), &second))
	require.NotEqual(t, created.ID, second.ID)
	for _, attempt := range []struct{ method, body string }{
		{"GET", ""}, {"PATCH", `{"active":false}`}, {"DELETE", ""},
	} {
		missing := request(t, bobToken, attempt.method, missingPath, attempt.body, 404)
		denied := request(t, bobToken, attempt.method, detailPath, attempt.body, 404)
		require.JSONEq(t, string(missing), string(denied))
	}
	require.NoError(t, json.Unmarshal(request(t, aliceToken, "GET", detailPath, "", 200), &detail))
	require.Equal(t, created, detail)
	bobPath := listPath + "/" + second.ID
	var bobList []monitoringResponse
	require.NoError(t, json.Unmarshal(request(t, bobToken, "GET", listPath, "", 200), &bobList))
	require.Equal(t, []monitoringResponse{second}, bobList)
	request(t, aliceToken, "PATCH", detailPath, `{"active":null}`, 400)
	request(t, aliceToken, "POST", listPath, `{"productId":"bad"}`, 400)
	request(t, aliceToken, "POST", listPath, fmt.Sprintf(`{"productId":%q}`, bson.NewObjectID().Hex()), 404)
	for _, active := range []bool{false, true} {
		var updated monitoringResponse
		require.NoError(t, json.Unmarshal(request(t, aliceToken, "PATCH", detailPath, fmt.Sprintf(`{"active":%t}`, active), 200), &updated))
		require.Equal(t, active, updated.Active)
		require.Equal(t, created.ID, updated.ID)
		require.Equal(t, created.ProductID, updated.ProductID)
		require.Equal(t, created.CreatedAt, updated.CreatedAt)
		require.False(t, updated.UpdatedAt.Before(created.UpdatedAt))
		var list []monitoringResponse
		require.NoError(t, json.Unmarshal(request(t, aliceToken, "GET", listPath, "", 200), &list))
		require.Equal(t, []monitoringResponse{updated}, list)
		request(t, aliceToken, "POST", listPath, createBody, 409)
	}
	var newer monitoringResponse
	for _, choice := range choices {
		if choice.ID != product.ID.Hex() {
			payload := fmt.Sprintf(`{"productId":%q}`, choice.ID)
			require.NoError(t, json.Unmarshal(request(t, aliceToken, "POST", listPath, payload, 201), &newer))
			break
		}
	}
	require.NotEmpty(t, newer.ID, "expected at least two seeded products")
	var sorted []monitoringResponse
	require.NoError(t, json.Unmarshal(request(t, aliceToken, "GET", listPath, "", 200), &sorted))
	require.Len(t, sorted, 2)
	require.Equal(t, newer.ID, sorted[0].ID, "list must sort newest first, with descending ID for equal dates")
	require.Equal(t, created.ID, sorted[1].ID)
	require.Empty(t, request(t, aliceToken, "DELETE", listPath+"/"+newer.ID, "", 204))

	require.Empty(t, request(t, aliceToken, "DELETE", detailPath, "", 204))
	request(t, aliceToken, "GET", detailPath, "", 404)
	require.JSONEq(t, "[]", string(request(t, aliceToken, "GET", listPath, "", 200)))
	require.True(t, records.FindOne(t.Context(), bson.M{"_id": id}).Err() == mongo.ErrNoDocuments, "monitoring should be removed")
	require.True(t, products.FindOne(t.Context(), bson.M{"_id": product.ID}).Err() == nil, "shared product should remain")
	require.True(t, profiles.FindOne(t.Context(), subject).Err() == nil, "owner profile should remain")
	require.NoError(t, json.Unmarshal(request(t, bobToken, "GET", bobPath, "", 200), &detail))
	require.Equal(t, second, detail)
	var recreated monitoringResponse
	require.NoError(t, json.Unmarshal(request(t, aliceToken, "POST", listPath, createBody, 201), &recreated))
	require.NotEqual(t, created.ID, recreated.ID)
	require.True(t, recreated.Active)
}

// TestLiveNotificationLabels proves the live notification list and detail give
// the product title and the store name from the cause offer. A second
// entrepreneur cannot read the first owner's notification.
func TestLiveNotificationLabels(t *testing.T) {
	kc := newKeycloakFixture(t)
	apiBase := loopbackURL(t, "API_URL").JoinPath("api", "v1").String()
	db := catalogAdmin(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	productID, offerID := bson.NewObjectID(), bson.NewObjectID()
	sourceID := "notification-label-" + bson.NewObjectID().Hex()
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = db.Collection("catalog_offers").DeleteOne(ctx, bson.M{"_id": offerID})
		_, _ = db.Collection("product_identities").DeleteOne(ctx, bson.M{"_id": productID})
		_, _ = db.Collection("catalog_sources").DeleteOne(ctx, bson.M{"_id": sourceID})
	})

	_, err := db.Collection("catalog_sources").InsertOne(t.Context(), bson.M{
		"_id": sourceID, "scope": "test", "host": "notification.test", "store_name": "Loja exemplo",
		"category": "test", "allowed_paths": bson.A{"/"}, "allowed_query_parameters": bson.A{},
		"sample_urls": bson.A{"https://notification.test/1"}, "data_use": "test", "retention_days": int32(30),
		"block_policy": "stop", "active": true, "minimum_interval_seconds": int32(10),
		"active_offer_limit": int32(100), "redirect_hosts": bson.A{}, "adapter_version": "test",
		"approval_id": "notification-approval",
	})
	require.NoError(t, err)
	_, err = db.Collection("product_identities").InsertOne(t.Context(), bson.M{
		"_id": productID, "title_normalized": "normalized title", "display_title": "Filamento PLA 1 kg",
		"variant": bson.M{"description": "blue"}, "packaging": bson.M{"description": "single", "unit_count": int32(1)},
		"created_at": now, "updated_at": now,
	})
	require.NoError(t, err)
	_, err = db.Collection("catalog_offers").InsertOne(t.Context(), bson.M{
		"_id": offerID, "source_id": sourceID, "normalized_url": "https://notification.test/1",
		"active": true, "created_at": now, "updated_at": now,
	})
	require.NoError(t, err)

	roles := kc.appRoles(t)
	owner := kc.provisionUser(t)
	roles.assignOnly(t, owner, "entrepreneur")
	ownerToken := kc.signIn(t, owner)
	profile, err := requestProfile(t.Context(), kc.client, apiBase+"/me", ownerToken)
	require.NoError(t, err)
	ownerID, err := bson.ObjectIDFromHex(profile.ID)
	require.NoError(t, err)

	notificationID := bson.NewObjectID()
	_, err = db.Collection("alert_notifications").InsertOne(t.Context(), bson.M{
		"_id": notificationID, "rule_id": bson.NewObjectID(), "monitoring_id": bson.NewObjectID(),
		"owner_id": ownerID, "product_id": productID, "rule_type": "target_price",
		"event_key": "live:" + notificationID.Hex(), "status": "visible",
		"cause_offer_id": offerID, "tied_offer_ids": bson.A{offerID},
		"best_price_cents": int64(10000), "occurred_at": now, "created_at": now,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = db.Collection("alert_notifications").DeleteOne(context.Background(), bson.M{"_id": notificationID})
	})

	detailPath := "/notifications/" + notificationID.Hex()
	var detail struct {
		ProductTitle string `json:"productTitle"`
		StoreName    string `json:"storeName"`
	}
	status, _, raw, err := monitoringRequest(t.Context(), kc.client, apiBase, ownerToken, http.MethodGet, detailPath, "")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, status, string(raw))
	require.NoError(t, json.Unmarshal(raw, &detail))
	require.Equal(t, "Filamento PLA 1 kg", detail.ProductTitle)
	require.Equal(t, "Loja exemplo", detail.StoreName)

	status, _, raw, err = monitoringRequest(t.Context(), kc.client, apiBase, ownerToken, http.MethodGet, "/notifications", "")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, status, string(raw))
	var list struct {
		Items []struct {
			ProductTitle string `json:"productTitle"`
			StoreName    string `json:"storeName"`
		} `json:"items"`
	}
	require.NoError(t, json.Unmarshal(raw, &list))
	require.Len(t, list.Items, 1)
	require.Equal(t, "Filamento PLA 1 kg", list.Items[0].ProductTitle)
	require.Equal(t, "Loja exemplo", list.Items[0].StoreName)

	stranger := kc.provisionUser(t)
	roles.assignOnly(t, stranger, "entrepreneur")
	strangerToken := kc.signIn(t, stranger)
	status, _, _, err = monitoringRequest(t.Context(), kc.client, apiBase, strangerToken, http.MethodGet, detailPath, "")
	require.NoError(t, err)
	require.Equal(t, http.StatusNotFound, status, "a foreign owner cannot read the notification")
}

func monitoringDatabase(t *testing.T) *mongo.Database {
	t.Helper()
	client, err := mongo.Connect(options.Client().ApplyURI(requiredSetting(t, "MONGO_URI")).SetTimeout(5 * time.Second))
	require.True(t, err == nil, "isolated MongoDB connection settings are invalid")
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = client.Disconnect(ctx)
	})
	return client.Database("price_crawler")
}

func monitoringRequest(ctx context.Context, client *http.Client, base, token, method, path, body string) (int, http.Header, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, base+path, strings.NewReader(body))
	if err != nil {
		return 0, nil, nil, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	return resp.StatusCode, resp.Header, data, err
}

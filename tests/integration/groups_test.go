//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type groupResponse struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	ItemCount int       `json:"itemCount"`
	CreatedAt time.Time `json:"createdAt"`
	UpdatedAt time.Time `json:"updatedAt"`
	Items     []struct {
		ProductID string `json:"productId"`
		Title     string `json:"title"`
	} `json:"items"`
}

// TestLiveInterestGroups drives the running API with two entrepreneurs. Each
// owner adds a catalog product to one private group and sees only that group.
// A group deletion keeps the catalog product (US3/AC1, US3/AC2, SC-001).
func TestLiveInterestGroups(t *testing.T) {
	kc := newKeycloakFixture(t)
	base := loopbackURL(t, "API_URL").JoinPath("api", "v1").String()
	roles := kc.appRoles(t)
	db := monitoringDatabase(t)
	products := db.Collection("product_identities")
	var product struct {
		ID bson.ObjectID `bson:"_id"`
	}
	require.NoError(t, products.FindOne(t.Context(), bson.D{}).Decode(&product), "expected a seeded canonical product")

	owner := func() string {
		user := kc.provisionUser(t)
		roles.assignOnly(t, user, "entrepreneur")
		return kc.signIn(t, user)
	}
	aliceToken, bobToken := owner(), owner()

	request := func(t *testing.T, token, method, path, body string, status int) []byte {
		t.Helper()
		got, _, data, err := monitoringRequest(t.Context(), kc.client, base, token, method, path, body)
		require.NoError(t, err)
		require.Equal(t, status, got, "%s %s: %s", method, path, string(data))
		return data
	}

	var aliceGroup, bobGroup groupResponse
	require.NoError(t, json.Unmarshal(request(t, aliceToken, http.MethodPost, "/interest-groups", `{"name":"Alice interests"}`, http.StatusCreated), &aliceGroup))
	require.NotEmpty(t, aliceGroup.ID)
	require.Equal(t, "Alice interests", aliceGroup.Name)
	request(t, aliceToken, http.MethodPost, "/interest-groups/"+aliceGroup.ID+"/products", fmt.Sprintf(`{"productId":%q}`, product.ID.Hex()), http.StatusCreated)

	require.NoError(t, json.Unmarshal(request(t, bobToken, http.MethodPost, "/interest-groups", `{"name":"Bob interests"}`, http.StatusCreated), &bobGroup))
	request(t, bobToken, http.MethodPost, "/interest-groups/"+bobGroup.ID+"/products", fmt.Sprintf(`{"productId":%q}`, product.ID.Hex()), http.StatusCreated)

	t.Cleanup(func() {
		bg := context.Background()
		for _, id := range []string{aliceGroup.ID, bobGroup.ID} {
			groupID, err := bson.ObjectIDFromHex(id)
			if err != nil {
				continue
			}
			_, _ = db.Collection("interest_group_items").DeleteMany(bg, bson.M{"group_id": groupID})
			_, _ = db.Collection("interest_groups").DeleteOne(bg, bson.M{"_id": groupID})
			_, _ = db.Collection("monitoring_audit").DeleteMany(bg, bson.M{"entity_id": groupID})
		}
	})

	// Each owner lists only their own group.
	var aliceGroups, bobGroups []groupResponse
	require.NoError(t, json.Unmarshal(request(t, aliceToken, http.MethodGet, "/interest-groups", "", http.StatusOK), &aliceGroups))
	require.NoError(t, json.Unmarshal(request(t, bobToken, http.MethodGet, "/interest-groups", "", http.StatusOK), &bobGroups))
	require.Len(t, aliceGroups, 1)
	require.Len(t, bobGroups, 1)
	require.Equal(t, aliceGroup.ID, aliceGroups[0].ID)
	require.Equal(t, bobGroup.ID, bobGroups[0].ID)

	// The cross-owner read and delete deny the request and reveal no content.
	missing := request(t, bobToken, http.MethodGet, "/interest-groups/"+aliceGroup.ID, "", http.StatusNotFound)
	denied := request(t, bobToken, http.MethodDelete, "/interest-groups/"+aliceGroup.ID, "", http.StatusNotFound)
	require.JSONEq(t, string(missing), string(denied))

	// The owner sees the catalog item inside the group.
	var detail groupResponse
	require.NoError(t, json.Unmarshal(request(t, aliceToken, http.MethodGet, "/interest-groups/"+aliceGroup.ID, "", http.StatusOK), &detail))
	require.Equal(t, 1, detail.ItemCount)
	require.Len(t, detail.Items, 1)
	require.Equal(t, product.ID.Hex(), detail.Items[0].ProductID)

	// A group deletion keeps every catalog record and removes only the group.
	request(t, aliceToken, http.MethodDelete, "/interest-groups/"+aliceGroup.ID, "", http.StatusNoContent)
	require.NoError(t, products.FindOne(t.Context(), bson.M{"_id": product.ID}).Err(), "the catalog product must remain")
	request(t, aliceToken, http.MethodGet, "/interest-groups/"+aliceGroup.ID, "", http.StatusNotFound)
}

//go:build integration

package integration

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// The runner supplies a disposable Compose project and owns its cleanup.
func TestStackRecoveryAndPersistence(t *testing.T) {
	dir := requiredSetting(t, "STACK_DIR")
	project := os.Getenv("COMPOSE_PROJECT_NAME")
	require.True(t, strings.HasPrefix(project, "price-crawler-integration-"), "refusing to control a non-integration project")
	compose := func(args ...string) {
		t.Helper()
		base := []string{"compose", "--env-file", filepath.Join(dir, ".env.example"), "--project-directory", dir, "-p", project, "-f", filepath.Join(dir, "docker-compose.yaml")}
		cmd := exec.CommandContext(t.Context(), "docker", append(base, args...)...)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "isolated Compose operation failed: %s", out)
	}
	kc := newKeycloakFixture(t)
	user := kc.provisionUser(t)
	kc.appRoles(t).assignOnly(t, user, "entrepreneur")
	token := kc.signIn(t, user)
	api := loopbackURL(t, "API_URL")
	endpoint := api.JoinPath("api", "v1", "me").String()
	base := api.JoinPath("api", "v1").String()
	before, err := requestProfile(t.Context(), kc.client, endpoint, token)
	require.NoError(t, err)
	db := monitoringDatabase(t)
	var products []struct {
		ID bson.ObjectID `bson:"_id"`
	}
	cursor, err := db.Collection("product_identities").Find(t.Context(), bson.D{})
	require.NoError(t, err)
	require.NoError(t, cursor.All(t.Context(), &products))
	require.GreaterOrEqual(t, len(products), 2)
	request := func(method, path, body string, expected int) []byte {
		t.Helper()
		status, _, data, err := monitoringRequest(t.Context(), kc.client, base, token, method, path, body)
		require.NoError(t, err)
		require.Equal(t, expected, status, "%s %s", method, path)
		return data
	}
	var retained, deleted monitoringResponse
	require.NoError(t, json.Unmarshal(request("POST", "/monitorings", fmt.Sprintf(`{"productId":%q}`, products[0].ID.Hex()), 201), &retained))
	require.NoError(t, json.Unmarshal(request("POST", "/monitorings", fmt.Sprintf(`{"productId":%q}`, products[1].ID.Hex()), 201), &deleted))
	path := "/monitorings/" + retained.ID
	var changed monitoringResponse
	require.NoError(t, json.Unmarshal(request("PATCH", path, `{"active":false}`, 200), &changed))
	request("DELETE", "/monitorings/"+deleted.ID, "", 204)

	compose("stop", "mongodb")
	request("PATCH", path, `{"active":true}`, http.StatusServiceUnavailable)
	compose("up", "-d", "--wait", "--wait-timeout", "120", "mongodb")
	// The API reconnects after a bounded failed operation.
	require.Eventually(t, func() bool {
		status, _, _, err := monitoringRequest(t.Context(), kc.client, base, token, "GET", path, "")
		return err == nil && status == 200
	}, 30*time.Second, time.Second)
	var recovered monitoringResponse
	require.NoError(t, json.Unmarshal(request("GET", path, "", 200), &recovered))
	require.Equal(t, changed, recovered)

	compose("stop", "keycloak")
	client := &http.Client{Timeout: 3 * time.Second}
	_, err = client.Get(kc.issuer.String() + "/.well-known/openid-configuration")
	require.Error(t, err, "identity requests must fail while Keycloak is stopped")
	compose("stop")
	compose("up", "-d", "--wait", "--wait-timeout", "300", "keycloak")
	compose("up", "-d", "--wait", "--wait-timeout", "300", "api")
	token = kc.signIn(t, user)
	after, err := requestProfile(t.Context(), kc.client, endpoint, token)
	require.NoError(t, err)
	require.Equal(t, before, after)
	require.NoError(t, json.Unmarshal(request("GET", path, "", 200), &recovered))
	require.Equal(t, changed, recovered)
	request("GET", "/monitorings/"+deleted.ID, "", 404)
	request("POST", "/monitorings", fmt.Sprintf(`{"productId":%q}`, products[0].ID.Hex()), 409)
	count, err := db.Collection("user_profiles").CountDocuments(t.Context(), bson.M{"keycloak_subject": user.subject})
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	owner, err := bson.ObjectIDFromHex(before.ID)
	require.NoError(t, err)
	count, err = db.Collection("monitorings").CountDocuments(t.Context(), bson.M{"owner_id": owner})
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	require.NoError(t, db.Collection("product_identities").FindOne(t.Context(), bson.M{"_id": products[1].ID}).Err())
}

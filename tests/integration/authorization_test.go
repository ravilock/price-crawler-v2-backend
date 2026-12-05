//go:build integration

package integration

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"path"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestLiveProfileAuthorization(t *testing.T) {
	kc := newKeycloakFixture(t)
	endpoint := loopbackURL(t, "API_URL").JoinPath("api", "v1", "me").String()
	for _, header := range []string{"", "Bearer malformed-token"} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, endpoint, nil)
		require.NoError(t, err)
		if header != "" {
			req.Header.Set("Authorization", header)
		}
		resp, err := kc.client.Do(req)
		require.NoError(t, err)
		body, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		require.NoError(t, err)
		require.Equal(t, http.StatusUnauthorized, resp.StatusCode)
		require.Equal(t, "Bearer", resp.Header.Get("WWW-Authenticate"))
		require.Equal(t, "no-store", resp.Header.Get("Cache-Control"))
		require.Contains(t, resp.Header.Get("Content-Type"), "application/json")
		require.True(t, json.Valid(body), "expected a JSON denial")
		var denial map[string]string
		require.True(t, json.Unmarshal(body, &denial) == nil, "expected safe denial fields")
		require.Equal(t, map[string]string{"code": "http_401", "message": "Unauthorized"}, denial)
	}

	roles := kc.appRoles(t)

	owners := make(map[string]bool)
	for _, role := range []string{"end_user", "entrepreneur", "manager", "admin"} {
		t.Run(role, func(t *testing.T) {
			user := kc.provisionUser(t)
			roles.assignOnly(t, user, role)
			got, err := requestProfile(t.Context(), kc.client, endpoint, kc.signIn(t, user))
			require.NoError(t, err)
			_, err = bson.ObjectIDFromHex(got.ID)
			require.NoError(t, err)
			require.False(t, owners[got.ID], "fixture users must have distinct profiles")
			owners[got.ID] = true
			require.Equal(t, "Profile Fixture", got.Name)
			require.True(t, got.Email == user.email, "profile email should match the signed-in fixture")
			require.Equal(t, []string{role}, got.Roles)
		})
	}

	t.Run("promotion with fresh sign-in", func(t *testing.T) {
		user := kc.provisionUser(t)
		beforeToken := kc.signIn(t, user)
		before, err := requestProfile(t.Context(), kc.client, endpoint, beforeToken)
		require.NoError(t, err)
		require.Equal(t, []string{"end_user"}, before.Roles)

		kc.grantAppRole(t, roles.token, roles.apiClient, roles.mappings(user), "entrepreneur")

		oldSession, err := requestProfile(t.Context(), kc.client, endpoint, beforeToken)
		require.NoError(t, err)
		require.Equal(t, []string{"end_user"}, oldSession.Roles)
		after, err := requestProfile(t.Context(), kc.client, endpoint, kc.signIn(t, user))
		require.NoError(t, err)
		require.Equal(t, before.ID, after.ID)
		require.Equal(t, []string{"end_user", "entrepreneur"}, after.Roles)
	})
}

func TestLiveOperationsReviewAuthorization(t *testing.T) {
	kc := newKeycloakFixture(t)
	endpoint := loopbackURL(t, "API_URL").JoinPath("api", "v1", "operations", "catalog", "reviews").String()
	roles := kc.appRoles(t)

	anonymous, err := http.NewRequestWithContext(t.Context(), http.MethodGet, endpoint, nil)
	require.NoError(t, err)
	anonymousResponse, err := kc.client.Do(anonymous)
	require.NoError(t, err)
	_ = anonymousResponse.Body.Close()
	require.Equal(t, http.StatusUnauthorized, anonymousResponse.StatusCode)
	require.Equal(t, "Bearer", anonymousResponse.Header.Get("WWW-Authenticate"))

	for _, tc := range []struct {
		role   string
		status int
	}{
		{role: "end_user", status: http.StatusForbidden},
		{role: "entrepreneur", status: http.StatusForbidden},
		{role: "manager", status: http.StatusOK},
		{role: "admin", status: http.StatusOK},
	} {
		t.Run(tc.role, func(t *testing.T) {
			user := kc.provisionUser(t)
			roles.assignOnly(t, user, tc.role)
			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, endpoint, nil)
			require.NoError(t, err)
			req.Header.Set("Authorization", "Bearer "+kc.signIn(t, user))
			resp, err := kc.client.Do(req)
			require.NoError(t, err)
			defer func() { _ = resp.Body.Close() }()
			require.Equal(t, tc.status, resp.StatusCode)
			require.Equal(t, "no-store", resp.Header.Get("Cache-Control"))
		})
	}
}

type appRoleFixture struct {
	kc                  keycloakFixture
	token               string
	adminURL, apiClient *url.URL
	defaultRole         fixtureRole
}

func (kc keycloakFixture) appRoles(t *testing.T) appRoleFixture {
	t.Helper()
	token := kc.adminToken(t)
	adminURL := kc.issuer.ResolveReference(&url.URL{Path: "/admin/realms/" + path.Base(kc.issuer.Path)})
	var clients []struct{ ID string }
	clientURL := adminURL.JoinPath("clients")
	clientURL.RawQuery = url.Values{"clientId": {"price-crawler-api"}}.Encode()
	kc.adminRequest(t, token, http.MethodGet, clientURL, nil, &clients)
	require.Len(t, clients, 1)
	require.NotEmpty(t, clients[0].ID)
	apiClient := adminURL.JoinPath("clients", clients[0].ID)

	var defaultRole fixtureRole
	kc.adminRequest(t, token, http.MethodGet, adminURL.JoinPath("roles", "default-roles-price-crawler"), nil, &defaultRole)
	require.NotEmpty(t, defaultRole.ID)

	return appRoleFixture{kc: kc, token: token, adminURL: adminURL, apiClient: apiClient, defaultRole: defaultRole}
}

func (f appRoleFixture) mappings(user fixtureUser) *url.URL {
	return f.adminURL.JoinPath("users", user.subject, "role-mappings")
}

func (f appRoleFixture) assignOnly(t *testing.T, user fixtureUser, role string) {
	t.Helper()
	if role == "end_user" {
		return
	}
	mappings := f.mappings(user)
	f.kc.adminRequest(t, f.token, http.MethodDelete, mappings.JoinPath("realm"), []fixtureRole{f.defaultRole}, nil)
	f.kc.grantAppRole(t, f.token, f.apiClient, mappings, role)
}

type fixtureRole struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

func (kc keycloakFixture) grantAppRole(t *testing.T, token string, apiClient, mappings *url.URL, name string) {
	t.Helper()
	var role fixtureRole
	kc.adminRequest(t, token, http.MethodGet, apiClient.JoinPath("roles", name), nil, &role)
	require.NotEmpty(t, role.ID)
	require.Equal(t, name, role.Name)
	kc.adminRequest(t, token, http.MethodPost, mappings.JoinPath("clients", path.Base(apiClient.Path)), []fixtureRole{role}, nil)
}

func (kc keycloakFixture) adminRequest(t *testing.T, token, method string, endpoint *url.URL, payload, result any) {
	t.Helper()
	require.True(t, sameOrigin(endpoint, kc.issuer), "fixture admin calls must stay on the Keycloak origin")
	var body io.Reader
	if payload != nil {
		data, err := json.Marshal(payload)
		require.True(t, err == nil, "cannot encode the Keycloak fixture admin request")
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, endpoint.String(), body)
	require.True(t, err == nil, "cannot construct Keycloak fixture admin request")
	req.Header.Set("Authorization", "Bearer "+token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := kc.client.Do(req)
	require.True(t, err == nil, "Keycloak fixture admin request failed")
	defer func() { _ = resp.Body.Close() }()
	if result == nil {
		require.Equal(t, http.StatusNoContent, resp.StatusCode, "change fixture role mapping")
		return
	}
	require.Equal(t, http.StatusOK, resp.StatusCode, "read fixture roles or client")
	require.True(t, json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(result) == nil,
		"cannot decode Keycloak fixture admin response")
}

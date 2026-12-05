//go:build integration

package integration

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/net/html"
	"golang.org/x/net/html/atom"
)

type keycloakFixture struct {
	issuer, redirect *url.URL
	clientID         string
	client           *http.Client
}

type fixtureUser struct {
	subject, email, password string
}

func requiredSetting(t testing.TB, suffix string) string {
	t.Helper()
	name := "INTEGRATION_TEST_" + suffix
	value := os.Getenv(name)
	require.NotEmptyf(t, value, "%s is required for the isolated integration stack", name)
	return value
}

func loopbackURL(t testing.TB, suffix string) *url.URL {
	t.Helper()
	u, err := url.Parse(requiredSetting(t, suffix))
	require.Truef(t, err == nil, "INTEGRATION_TEST_%s must be a valid URL", suffix)
	require.Truef(t, u.Scheme == "http" && u.User == nil && u.Port() != "" &&
		net.ParseIP(u.Hostname()).IsLoopback() && u.RawQuery == "" && u.Fragment == "",
		"INTEGRATION_TEST_%s must be an isolated loopback HTTP URL", suffix)
	return u
}

func newKeycloakFixture(t *testing.T) keycloakFixture {
	t.Helper()
	issuer := loopbackURL(t, "KEYCLOAK_ISSUER")
	realm, ok := strings.CutPrefix(issuer.Path, "/realms/")
	require.True(t, ok && realm != "" && !strings.Contains(realm, "/") && issuer.EscapedPath() == issuer.Path,
		"expected an exact isolated Keycloak realm issuer")
	return keycloakFixture{
		issuer: issuer, redirect: loopbackURL(t, "OIDC_REDIRECT_URI"),
		clientID: requiredSetting(t, "OIDC_CLIENT_ID"),
		client: &http.Client{
			Timeout:       10 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

func (kc keycloakFixture) adminToken(t *testing.T) string {
	t.Helper()
	file := requiredSetting(t, "KEYCLOAK_ADMIN_FILE")
	info, err := os.Stat(file)
	require.True(t, err == nil, "cannot stat Keycloak fixture credentials file")
	require.True(t, info.Mode().IsRegular() && info.Mode().Perm()&0o077 == 0,
		"expected an owner-only Keycloak fixture credentials file")
	data, err := os.ReadFile(file)
	require.True(t, err == nil, "cannot read Keycloak fixture credentials file")
	var admin struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	require.True(t, json.Unmarshal(data, &admin) == nil && admin.Username != "" && admin.Password != "",
		"expected username and password in the Keycloak fixture credentials file")
	token, err := exchange(kc.client, kc.issuer.ResolveReference(&url.URL{Path: "/realms/master/protocol/openid-connect/token"}).String(), url.Values{
		"grant_type": {"password"}, "client_id": {"admin-cli"},
		"username": {admin.Username}, "password": {admin.Password},
	})
	require.NoError(t, err, "Keycloak fixture administrator sign-in")
	return token
}

func (kc keycloakFixture) provisionUser(t *testing.T) fixtureUser {
	t.Helper()
	token := kc.adminToken(t)

	user := fixtureUser{email: "profile-" + strings.ToLower(randomURLValue(t, 16)) + "@example.test", password: randomURLValue(t, 32)}
	body, err := json.Marshal(map[string]any{
		"username": user.email, "email": user.email, "firstName": "Profile", "lastName": "Fixture",
		"enabled":     true,
		"credentials": []map[string]any{{"type": "password", "value": user.password, "temporary": false}},
	})
	require.True(t, err == nil, "cannot encode Keycloak fixture account")
	adminPath := "/admin/realms/" + path.Base(kc.issuer.Path) + "/users"
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost,
		kc.issuer.ResolveReference(&url.URL{Path: adminPath}).String(), bytes.NewReader(body))
	require.True(t, err == nil, "cannot create Keycloak fixture request")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := kc.client.Do(req)
	require.True(t, err == nil, "Keycloak fixture account request failed")
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusCreated, resp.StatusCode, "create Keycloak fixture account")
	location, err := resp.Location()
	require.True(t, err == nil && strings.HasPrefix(location.Path, adminPath+"/"),
		"Keycloak did not return the fixture account location")
	user.subject = strings.TrimPrefix(location.Path, adminPath+"/")
	require.True(t, user.subject != "" && !strings.Contains(user.subject, "/"),
		"Keycloak did not return the fixture account ID")
	return user
}

func (kc keycloakFixture) signIn(t *testing.T, user fixtureUser) string {
	t.Helper()
	jar, err := cookiejar.New(nil)
	require.True(t, err == nil, "cannot start hosted sign-in cookie jar")
	client := &http.Client{
		Jar: jar, Timeout: 10 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 || !sameOrigin(req.URL, kc.issuer) {
				return http.ErrUseLastResponse
			}
			if matchingCallback(req.URL, kc.redirect) {
				return http.ErrUseLastResponse
			}
			return nil
		},
	}
	state, verifier := randomURLValue(t, 32), randomURLValue(t, 32)
	challenge := sha256.Sum256([]byte(verifier))
	query := url.Values{
		"client_id": {kc.clientID}, "redirect_uri": {kc.redirect.String()},
		"response_type": {"code"}, "scope": {"openid"}, "state": {state},
		"code_challenge_method": {"S256"}, "code_challenge": {base64.RawURLEncoding.EncodeToString(challenge[:])},
	}
	resp, err := client.Get(kc.issuer.String() + "/protocol/openid-connect/auth?" + query.Encode())
	require.True(t, err == nil, "hosted sign-in authorization request failed")
	action, err := hostedLoginAction(resp, kc.issuer)
	require.NoError(t, err, "hosted sign-in form")
	resp, err = client.PostForm(action.String(), url.Values{
		"username": {user.email}, "password": {user.password},
	})
	require.True(t, err == nil, "hosted sign-in submission failed")
	defer func() { _ = resp.Body.Close() }()
	callback, err := resp.Location()
	require.True(t, err == nil && matchingCallback(callback, kc.redirect) && callback.Fragment == "" &&
		(resp.StatusCode == http.StatusFound || resp.StatusCode == http.StatusSeeOther),
		"hosted sign-in did not return the configured SPA callback")
	params, err := url.ParseQuery(callback.RawQuery)
	require.True(t, err == nil && len(params["state"]) == 1 && params.Get("state") == state &&
		!params.Has("error") && len(params["code"]) == 1 && params.Get("code") != "",
		"hosted sign-in callback has invalid OAuth state or code")
	token, err := exchange(kc.client, kc.issuer.String()+"/protocol/openid-connect/token", url.Values{
		"grant_type": {"authorization_code"}, "client_id": {kc.clientID},
		"redirect_uri": {kc.redirect.String()}, "code": {params.Get("code")}, "code_verifier": {verifier},
	})
	require.NoError(t, err, "hosted sign-in token exchange")
	return token
}

func hostedLoginAction(resp *http.Response, issuer *url.URL) (*url.URL, error) {
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("login page returned HTTP %d", resp.StatusCode)
	}
	page, err := html.Parse(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, errors.New("cannot parse the hosted login page")
	}
	for node := range page.Descendants() {
		if node.Type != html.ElementNode || node.DataAtom != atom.Form {
			continue
		}
		fields := map[string]string{}
		for _, attr := range node.Attr {
			fields[attr.Key] = attr.Val
		}
		if fields["id"] != "kc-form-login" {
			continue
		}
		action, err := resp.Request.URL.Parse(fields["action"])
		if err != nil || fields["action"] == "" || !strings.EqualFold(fields["method"], "POST") ||
			!sameOrigin(action, issuer) || !strings.HasPrefix(action.Path, issuer.Path+"/login-actions/") {
			return nil, errors.New("login form action is outside the configured Keycloak login endpoint")
		}
		return action, nil
	}
	return nil, errors.New("hosted login form is missing")
}

func sameOrigin(u, origin *url.URL) bool {
	return u.Scheme == origin.Scheme && u.Host == origin.Host && u.User == nil
}

func matchingCallback(u, redirect *url.URL) bool {
	return sameOrigin(u, redirect) && u.EscapedPath() == redirect.EscapedPath()
}

func exchange(client *http.Client, endpoint string, form url.Values) (string, error) {
	resp, err := client.PostForm(endpoint, form)
	if err != nil {
		return "", errors.New("token endpoint request failed")
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("token endpoint returned HTTP %d", resp.StatusCode)
	}
	var token struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&token); err != nil || token.AccessToken == "" {
		return "", errors.New("token endpoint returned no usable access token")
	}
	return token.AccessToken, nil
}

func randomURLValue(t *testing.T, size int) string {
	t.Helper()
	data := make([]byte, size)
	_, err := rand.Read(data)
	require.NoError(t, err, "generate random fixture data")
	return base64.RawURLEncoding.EncodeToString(data)
}

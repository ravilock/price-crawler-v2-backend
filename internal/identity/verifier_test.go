package identity

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"
)

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestVerifierUsesTrustedRealmKeys(t *testing.T) {
	const issuer = "http://identity.test/realms/price-crawler"
	const audience = "price-crawler-api"
	const jwksURL = "http://internal.test/realms/price-crawler" + JWKSPath
	firstKey := signingKeyForTest(t)
	secondKey := signingKeyForTest(t)

	keyset := []signingJWK{testJWK("first", &firstKey.PublicKey)}
	calls := 0
	unavailable := false
	client := &http.Client{Transport: transportFunc(func(req *http.Request) (*http.Response, error) {
		calls++
		require.Equal(t, http.MethodGet, req.Method)
		require.Equal(t, jwksURL, req.URL.String())
		if unavailable {
			return nil, errors.New("fixture outage")
		}
		body, err := json.Marshal(map[string]any{"keys": keyset})
		require.NoError(t, err)
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(string(body)))}, nil
	})}
	verifier := NewVerifier(client, issuer, audience, jwksURL)

	claims := jwt.MapClaims{
		"iss": issuer, "aud": []string{"account", audience}, "exp": time.Now().Add(time.Minute).Unix(), "typ": "Bearer",
		"sub": "stable-id", "name": "Fixture Name", "email": "fixture@example.test",
		"realm_access": map[string]any{"roles": []string{"admin"}},
		"resource_access": map[string]any{
			audience: map[string]any{"roles": []string{"unapproved", "manager", "end_user", "manager"}},
			"other":  map[string]any{"roles": []string{"entrepreneur"}},
		},
	}
	sign := func(id string, method jwt.SigningMethod, key any) string {
		token := jwt.NewWithClaims(method, claims)
		token.Header["kid"] = id
		token.Header["jku"] = "http://untrusted.test/keys"
		signed, err := token.SignedString(key)
		require.NoError(t, err)
		return signed
	}
	verify := func(token string, success bool) {
		t.Helper()
		got, err := verifier.Verify(t.Context(), token)
		if !success {
			require.ErrorIs(t, err, errInvalidToken)
			return
		}
		require.NoError(t, err)
		require.Equal(t, Claims{
			Subject: "stable-id", Name: "Fixture Name", Email: "fixture@example.test", Roles: []string{"unapproved", "manager", "end_user", "manager"},
		}, got)
	}
	first := sign("first", jwt.SigningMethodRS256, firstKey)
	second := sign("second", jwt.SigningMethodRS256, secondKey)
	verify(sign("first", jwt.SigningMethodHS256, []byte("fixture")), false)
	require.Zero(t, calls, "unapproved algorithm must skip the key lookup")
	require.NoError(t, verifier.CheckKeys(t.Context()))
	verify(first, true)
	verify(sign("first", jwt.SigningMethodRS256, secondKey), false)
	verify(second, false)
	require.Equal(t, 1, calls, "unknown key should respect the refresh cooldown")
	unavailable = true
	verifier.refreshed = time.Time{}
	verifier.nextFetch = time.Time{}
	verify(first, true)
	verify(second, false)
	unavailable = false
	verifier.nextFetch = time.Time{}
	keyset = []signingJWK{testJWK("second", &secondKey.PublicKey)}
	verify(second, true)
	verify(first, false)

	for _, invalid := range []struct {
		claim string
		value any
	}{
		{"exp", time.Now().Add(-time.Minute).Unix()},
		{"iss", "http://other.test/realms/price-crawler"},
		{"aud", []string{"account", "different-api"}},
	} {
		original := claims[invalid.claim]
		claims[invalid.claim] = invalid.value
		verify(sign("second", jwt.SigningMethodRS256, secondKey), false)
		claims[invalid.claim] = original
	}

	claims["nbf"] = time.Now().Add(time.Minute).Unix()
	verify(sign("second", jwt.SigningMethodRS256, secondKey), false)
	delete(claims, "nbf")
	claims["typ"] = "ID"
	verify(sign("second", jwt.SigningMethodRS256, secondKey), false)
	claims["typ"] = "Bearer"
	claims["name"] = 42
	verify(sign("second", jwt.SigningMethodRS256, secondKey), false)
}

func signingKeyForTest(t *testing.T) *rsa.PrivateKey {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	return key
}

func testJWK(id string, key *rsa.PublicKey) signingJWK {
	return signingJWK{
		ID: id, Kty: "RSA", Use: "sig", Alg: "RS256",
		N: base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
		E: base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
	}
}

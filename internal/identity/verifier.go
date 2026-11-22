package identity

import (
	"context"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const (
	JWKSPath         = "/protocol/openid-connect/certs"
	keyRefreshAge    = 5 * time.Minute
	keyRetryInterval = 5 * time.Second
)

var errInvalidToken = errors.New("invalid access token")

type Claims struct {
	Subject string
	Name    string
	Email   string
	Roles   []string
}

type accessTokenClaims struct {
	jwt.RegisteredClaims
	Type           string                  `json:"typ"`
	Name           string                  `json:"name"`
	Email          string                  `json:"email"`
	ResourceAccess map[string]clientAccess `json:"resource_access"`
}

type clientAccess struct {
	Roles []string `json:"roles"`
}

type Verifier struct {
	client   *http.Client
	jwksURL  string
	audience string
	parser   *jwt.Parser

	mu        sync.Mutex
	keys      map[string]*rsa.PublicKey
	refreshed time.Time
	nextFetch time.Time
}

func NewVerifier(client *http.Client, issuer, audience, jwksURL string) *Verifier {
	return &Verifier{
		client: client, jwksURL: jwksURL, audience: audience,
		parser: jwt.NewParser(jwt.WithValidMethods([]string{jwt.SigningMethodRS256.Alg()}),
			jwt.WithIssuer(issuer), jwt.WithAudience(audience), jwt.WithExpirationRequired()),
	}
}

func (v *Verifier) Verify(ctx context.Context, raw string) (Claims, error) {
	claims := &accessTokenClaims{}
	token, err := v.parser.ParseWithClaims(raw, claims, func(token *jwt.Token) (any, error) {
		keyID, _ := token.Header["kid"].(string)
		if keyID == "" {
			return nil, errInvalidToken
		}
		return v.signingKey(ctx, keyID)
	})
	if err != nil || !token.Valid || claims.Type != "Bearer" {
		return Claims{}, errInvalidToken
	}
	return Claims{
		Subject: claims.Subject,
		Name:    claims.Name,
		Email:   claims.Email,
		Roles:   projectRoles(claims.ResourceAccess[v.audience].Roles),
	}, nil
}

func projectRoles(grants []string) []string {
	roles := make([]string, 0, 4)
	for _, role := range []string{"end_user", "entrepreneur", "manager", "admin"} {
		if slices.Contains(grants, role) {
			roles = append(roles, role)
		}
	}
	return roles
}

func (v *Verifier) CheckKeys(ctx context.Context) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.refreshKeys(ctx)
}

func (v *Verifier) signingKey(ctx context.Context, id string) (*rsa.PublicKey, error) {
	v.mu.Lock()
	defer v.mu.Unlock()

	now := time.Now()
	if (v.keys[id] == nil || now.Sub(v.refreshed) >= keyRefreshAge) && !now.Before(v.nextFetch) {
		_ = v.refreshKeys(ctx)
	}

	key := v.keys[id]
	if key == nil {
		return nil, errInvalidToken
	}
	return key, nil
}

// The caller holds mu. Keep the last trusted set if the realm cannot serve keys.
func (v *Verifier) refreshKeys(ctx context.Context) error {
	keys, err := v.fetchKeys(ctx)
	finished := time.Now()
	v.nextFetch = finished.Add(keyRetryInterval)
	if err == nil {
		v.keys = keys
		v.refreshed = finished
	}
	return err
}

type signingJWK struct {
	ID  string `json:"kid"`
	Use string `json:"use"`
	Alg string `json:"alg"`
	Kty string `json:"kty"`
	N   string `json:"n"`
	E   string `json:"e"`
}

func (v *Verifier) fetchKeys(ctx context.Context) (map[string]*rsa.PublicKey, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, v.jwksURL, nil)
	if err != nil {
		return nil, errors.New("OIDC signing key endpoint is invalid")
	}
	resp, err := v.client.Do(req)
	if err != nil {
		return nil, errors.New("OIDC signing keys unavailable")
	}
	defer func() { _ = resp.Body.Close() }()
	var jwks struct {
		Keys []signingJWK `json:"keys"`
	}
	if resp.StatusCode != http.StatusOK || json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&jwks) != nil {
		return nil, errors.New("OIDC signing keys unavailable")
	}
	keys := make(map[string]*rsa.PublicKey)
	for _, jwk := range jwks.Keys {
		key := jwk.publicKey()
		if key == nil {
			continue
		}
		if keys[jwk.ID] != nil {
			return nil, errors.New("OIDC signing key IDs are ambiguous")
		}
		keys[jwk.ID] = key
	}
	if len(keys) == 0 {
		return nil, errors.New("OIDC has no usable RS256 signing key")
	}
	return keys, nil
}

func (jwk signingJWK) publicKey() *rsa.PublicKey {
	if jwk.ID == "" || jwk.Kty != "RSA" || jwk.Use != "sig" || jwk.Alg != jwt.SigningMethodRS256.Alg() {
		return nil
	}
	n, nErr := base64.RawURLEncoding.DecodeString(jwk.N)
	e, eErr := base64.RawURLEncoding.DecodeString(jwk.E)
	if nErr != nil || eErr != nil || len(e) == 0 || len(e) > 4 {
		return nil
	}
	modulus := new(big.Int).SetBytes(n)
	exponent := new(big.Int).SetBytes(e).Int64()
	if modulus.BitLen() < 2048 || modulus.Bit(0) == 0 || exponent < 3 || exponent > 1<<31-1 || exponent%2 == 0 {
		return nil
	}
	return &rsa.PublicKey{N: modulus, E: int(exponent)}
}

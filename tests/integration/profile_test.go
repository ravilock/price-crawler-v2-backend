//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type profileResponse struct {
	ID    string   `json:"id"`
	Name  string   `json:"name"`
	Email string   `json:"email"`
	Roles []string `json:"roles"`
}

func TestHostedSignInProvisionsOneProfile(t *testing.T) {
	kc := newKeycloakFixture(t)
	api := loopbackURL(t, "API_URL")
	mongoURI := requiredSetting(t, "MONGO_URI")
	client, err := mongo.Connect(options.Client().ApplyURI(mongoURI).SetTimeout(5 * time.Second))
	require.True(t, err == nil, "isolated MongoDB connection settings are invalid")
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = client.Disconnect(ctx)
	})
	profiles := client.Database("price_crawler").Collection("user_profiles")
	endpoint := api.JoinPath("api", "v1", "me").String()

	for _, tc := range []struct {
		name     string
		requests int
	}{{"first access", 1}, {"concurrent first access", 8}} {
		t.Run(tc.name, func(t *testing.T) {
			user := kc.provisionUser(t)
			token := kc.signIn(t, user)
			filter := bson.M{"keycloak_subject": user.subject}
			count, err := profiles.CountDocuments(t.Context(), filter)
			require.True(t, err == nil, "cannot count profiles before the first application request")
			require.Zero(t, count, "profiles before the first application request")
			type result struct {
				profile profileResponse
				err     error
			}
			start, results := make(chan struct{}), make(chan result, tc.requests)
			for range tc.requests {
				go func() {
					<-start
					got, err := requestProfile(t.Context(), kc.client, endpoint, token)
					results <- result{got, err}
				}()
			}
			close(start)
			var id string
			for range tc.requests {
				result := <-results
				require.NoError(t, result.err)
				if id == "" {
					id = result.profile.ID
				}
				checkProfile(t, result.profile, id, user)
			}
			repeat, err := requestProfile(t.Context(), kc.client, endpoint, kc.signIn(t, user))
			require.NoError(t, err)
			checkProfile(t, repeat, id, user)
			count, err = profiles.CountDocuments(t.Context(), filter)
			require.True(t, err == nil, "cannot count profiles after repeated sign-in")
			require.EqualValues(t, 1, count, "profiles after repeated sign-in")
			var stored struct {
				ID        bson.ObjectID `bson:"_id"`
				Name      string        `bson:"name"`
				Email     string        `bson:"email"`
				CreatedAt time.Time     `bson:"created_at"`
				UpdatedAt time.Time     `bson:"updated_at"`
			}
			err = profiles.FindOne(t.Context(), filter).Decode(&stored)
			require.True(t, err == nil, "cannot read stored profile")
			require.Equal(t, id, stored.ID.Hex())
			require.Equal(t, repeat.Name, stored.Name)
			require.True(t, repeat.Email == stored.Email, "stored email should match the API response")
			require.False(t, stored.CreatedAt.IsZero(), "creation timestamp should be set")
			require.True(t, stored.CreatedAt.Equal(stored.UpdatedAt), "the first write should set both timestamps equally")
		})
	}
}

func checkProfile(t *testing.T, got profileResponse, id string, user fixtureUser) {
	t.Helper()
	_, err := bson.ObjectIDFromHex(id)
	require.NoError(t, err)
	require.Equal(t, id, got.ID, "profile ID should be stable")
	require.Equal(t, "Profile Fixture", got.Name)
	require.True(t, got.Email == user.email, "profile email should match the fixture identity")
	require.Equal(t, []string{"end_user"}, got.Roles)
}

func requestProfile(ctx context.Context, client *http.Client, endpoint, token string) (profileResponse, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return profileResponse{}, errors.New("cannot construct profile request")
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := client.Do(req)
	if err != nil {
		return profileResponse{}, errors.New("profile request failed")
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return profileResponse{}, fmt.Errorf("profile request returned HTTP %d", resp.StatusCode)
	}
	var profile profileResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&profile); err != nil {
		return profileResponse{}, errors.New("cannot decode profile response")
	}
	return profile, nil
}

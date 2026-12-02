package handlers_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/profile"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestCreateMonitoring(t *testing.T) {
	t.Run("provisions the first owner and returns the created record", func(t *testing.T) {
		// Arrange
		f := newMonitoringFixture()
		provisioned := false
		profiles := profileStoreFunc(func(_ context.Context, subject, _, _ string) (profile.Profile, error) {
			require.Equal(t, "verified-subject", subject)
			provisioned = true
			return profile.Profile{ID: f.record.OwnerID}, nil
		})
		service := monitoringServiceStub{create: func(ctx context.Context, owner, product bson.ObjectID) (models.Record, error) {
			require.True(t, provisioned)
			_, bounded := ctx.Deadline()
			require.True(t, bounded)
			require.Equal(t, f.record.OwnerID, owner)
			require.Equal(t, f.record.ProductID, product)
			return f.record, nil
		}}

		// Act
		response := f.request(service, profiles, http.MethodPost, "/api/v1/monitorings", f.createBody())

		// Assert
		require.Equal(t, http.StatusCreated, response.Code)
		require.Equal(t, f.detailPath(), response.Header().Get("Location"))
		require.JSONEq(t, f.recordJSON(), response.Body.String())
	})

	t.Run("returns 404 when the product is missing", func(t *testing.T) {
		f := newMonitoringFixture()
		service := monitoringServiceStub{create: func(_ context.Context, owner, product bson.ObjectID) (models.Record, error) {
			require.Equal(t, f.record.OwnerID, owner)
			require.Equal(t, f.record.ProductID, product)
			return models.Record{}, monitoring.ErrNotFound
		}}

		response := f.request(service, nil, http.MethodPost, "/api/v1/monitorings", f.createBody())

		assertMonitoringMissing(t, response)
	})

	t.Run("returns 409 for a duplicate pair", func(t *testing.T) {
		f := newMonitoringFixture()
		service := monitoringServiceStub{create: func(context.Context, bson.ObjectID, bson.ObjectID) (models.Record, error) {
			return models.Record{}, monitoring.ErrDuplicate
		}}

		response := f.request(service, nil, http.MethodPost, "/api/v1/monitorings", f.createBody())

		require.Equal(t, http.StatusConflict, response.Code)
	})

	t.Run("returns 503 before invoking create if provisioning fails", func(t *testing.T) {
		f := newMonitoringFixture()
		profiles := profileStoreFunc(func(context.Context, string, string, string) (profile.Profile, error) {
			return profile.Profile{}, errors.New("private dependency detail")
		})

		response := f.request(monitoringServiceStub{}, profiles, http.MethodPost, "/api/v1/monitorings", f.createBody())

		require.Equal(t, http.StatusServiceUnavailable, response.Code)
		require.JSONEq(t, `{"code":"http_503","message":"Service Unavailable"}`, response.Body.String())
	})

	t.Run("returns 503 when monitoring storage is unavailable", func(t *testing.T) {
		f := newMonitoringFixture()
		service := monitoringServiceStub{create: func(context.Context, bson.ObjectID, bson.ObjectID) (models.Record, error) {
			return models.Record{}, monitoring.ErrUnavailable
		}}

		response := f.request(service, nil, http.MethodPost, "/api/v1/monitorings", f.createBody())

		require.Equal(t, http.StatusServiceUnavailable, response.Code)
	})

	t.Run("maps wrapped duplicate errors", func(t *testing.T) {
		f := newMonitoringFixture()
		service := monitoringServiceStub{create: func(context.Context, bson.ObjectID, bson.ObjectID) (models.Record, error) {
			return models.Record{}, fmt.Errorf("private detail: %w", monitoring.ErrDuplicate)
		}}
		response := f.request(service, nil, http.MethodPost, "/api/v1/monitorings", f.createBody())
		require.Equal(t, http.StatusConflict, response.Code)
		require.NotContains(t, response.Body.String(), "private detail")
	})
}

func TestCreateMonitoringRejectsInvalidBody(t *testing.T) {
	f := newMonitoringFixture()
	for name, body := range map[string]string{
		"malformed JSON":     "{",
		"missing product ID": "{}",
		"invalid product ID": `{"productId":"unknown"}`,
		"null product ID":    `{"productId":null}`,
		"forged owner":       strings.TrimSuffix(f.createBody(), "}") + `,"ownerId":"other"}`,
		"trailing JSON":      f.createBody() + " {}",
		"oversized JSON":     f.createBody() + strings.Repeat(" ", 4096),
	} {
		t.Run(name, func(t *testing.T) {
			response := f.request(monitoringServiceStub{}, nil, http.MethodPost, "/api/v1/monitorings", body)
			require.Equal(t, http.StatusBadRequest, response.Code)
		})
	}
}

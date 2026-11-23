package handlers_test

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestToggleMonitoringActive(t *testing.T) {
	f := newMonitoringFixture()
	t.Run("deactivates the record with an explicit false", func(t *testing.T) {
		service := monitoringServiceStub{setActive: func(_ context.Context, owner, id bson.ObjectID, active bool) (models.Record, error) {
			require.Equal(t, f.record.OwnerID, owner)
			require.Equal(t, f.record.ID, id)
			require.False(t, active)
			inactive := f.record
			inactive.Active = false
			return inactive, nil
		}}

		response := f.request(service, nil, http.MethodPatch, f.detailPath(), `{"active":false}`)

		require.Equal(t, http.StatusOK, response.Code)
		require.JSONEq(t, strings.Replace(f.recordJSON(), `"active":true`, `"active":false`, 1), response.Body.String())
	})

	t.Run("activates the record with an explicit true", func(t *testing.T) {
		service := monitoringServiceStub{setActive: func(_ context.Context, _, _ bson.ObjectID, active bool) (models.Record, error) {
			require.True(t, active)
			return f.record, nil
		}}

		response := f.request(service, nil, http.MethodPatch, f.detailPath(), `{"active":true}`)

		require.Equal(t, http.StatusOK, response.Code)
		require.JSONEq(t, f.recordJSON(), response.Body.String())
	})
}

func TestToggleMonitoringActiveRejectsInvalidBody(t *testing.T) {
	f := newMonitoringFixture()
	for name, body := range map[string]string{
		"missing flag":   "{}",
		"null flag":      `{"active":null}`,
		"wrong type":     `{"active":"false"}`,
		"wrong case":     `{"Active":false}`,
		"repeated field": `{"active":true,"active":false}`,
		"forged role":    `{"active":false,"roles":["admin"]}`,
	} {
		t.Run(name, func(t *testing.T) {
			response := f.request(monitoringServiceStub{}, nil, http.MethodPatch, f.detailPath(), body)
			require.Equal(t, http.StatusBadRequest, response.Code)
		})
	}
}

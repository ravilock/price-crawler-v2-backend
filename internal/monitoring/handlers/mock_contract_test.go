package handlers_test

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/handlers"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestProductsUsesTheServiceResult(t *testing.T) {
	id := bson.NewObjectID()
	service := handlers.NewMockmonitoringService(t)
	service.EXPECT().Products(mock.Anything).Return([]models.Product{{ID: id, Title: "Product", Variant: "Blue", Packaging: "Box"}}, nil).Once()
	handler := handlers.NewMonitoringHandler(service, slog.New(slog.NewTextHandler(io.Discard, nil)))
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/api/v1/monitoring-products", nil)
	require.NoError(t, handler.Products(echo.New().NewContext(request, recorder)))
	require.Equal(t, http.StatusOK, recorder.Code)
	require.JSONEq(t, `[{"id":"`+id.Hex()+`","title":"Product","variant":"Blue","packaging":"Box"}]`, recorder.Body.String())
}

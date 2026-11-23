package handlers_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/httpapi"
	"github.com/ravilock/price-crawler-v2-backend/internal/identity"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/handlers"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/profile"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMonitoringProducts(t *testing.T) {
	t.Run("assembles the selector fields", func(t *testing.T) {
		f := newMonitoringFixture()
		service := monitoringServiceStub{products: func(context.Context) ([]models.Product, error) {
			return []models.Product{{ID: f.record.ProductID, Title: "Product", Variant: "Original", Packaging: "Single"}}, nil
		}}

		response := f.request(service, nil, http.MethodGet, "/api/v1/monitoring-products", "")

		require.Equal(t, http.StatusOK, response.Code)
		require.JSONEq(t, `[{"id":"`+f.record.ProductID.Hex()+`","title":"Product","variant":"Original","packaging":"Single"}]`, response.Body.String())
	})

	t.Run("returns an empty array", func(t *testing.T) {
		f := newMonitoringFixture()
		service := monitoringServiceStub{products: func(context.Context) ([]models.Product, error) { return nil, nil }}

		response := f.request(service, nil, http.MethodGet, "/api/v1/monitoring-products", "")

		require.Equal(t, http.StatusOK, response.Code)
		require.JSONEq(t, "[]", response.Body.String())
	})
}

func TestListMonitorings(t *testing.T) {
	f := newMonitoringFixture()
	t.Run("returns only the service result for the verified owner", func(t *testing.T) {
		service := monitoringServiceStub{list: func(_ context.Context, owner bson.ObjectID) ([]models.Record, error) {
			require.Equal(t, f.record.OwnerID, owner)
			return []models.Record{f.record}, nil
		}}

		response := f.request(service, nil, http.MethodGet, "/api/v1/monitorings", "")

		require.Equal(t, http.StatusOK, response.Code)
		require.JSONEq(t, "["+f.recordJSON()+"]", response.Body.String())
	})

	t.Run("returns an empty array", func(t *testing.T) {
		service := monitoringServiceStub{list: func(context.Context, bson.ObjectID) ([]models.Record, error) { return nil, nil }}

		response := f.request(service, nil, http.MethodGet, "/api/v1/monitorings", "")

		require.Equal(t, http.StatusOK, response.Code)
		require.JSONEq(t, "[]", response.Body.String())
	})
}

func TestMonitoringDetail(t *testing.T) {
	f := newMonitoringFixture()
	t.Run("loads the requested ID for the verified owner", func(t *testing.T) {
		service := monitoringServiceStub{get: func(_ context.Context, owner, id bson.ObjectID) (models.Record, error) {
			require.Equal(t, f.record.OwnerID, owner)
			require.Equal(t, f.record.ID, id)
			return f.record, nil
		}}

		response := f.request(service, nil, http.MethodGet, f.detailPath(), "")

		require.Equal(t, http.StatusOK, response.Code)
		require.JSONEq(t, f.recordJSON(), response.Body.String())
	})

	t.Run("rejects a malformed path ID", func(t *testing.T) {
		response := f.request(monitoringServiceStub{}, nil, http.MethodGet, "/api/v1/monitorings/bad", "")
		require.Equal(t, http.StatusBadRequest, response.Code)
	})
}

func TestDeleteMonitoring(t *testing.T) {
	f := newMonitoringFixture()
	service := monitoringServiceStub{delete: func(_ context.Context, owner, id bson.ObjectID) error {
		require.Equal(t, f.record.OwnerID, owner)
		require.Equal(t, f.record.ID, id)
		return nil
	}}

	response := f.request(service, nil, http.MethodDelete, f.detailPath(), "")

	require.Equal(t, http.StatusNoContent, response.Code)
	require.Empty(t, response.Body.String())
}

func TestMissingOrForeignMonitoring(t *testing.T) {
	f := newMonitoringFixture()
	service := monitoringServiceStub{
		get: func(context.Context, bson.ObjectID, bson.ObjectID) (models.Record, error) {
			return models.Record{}, monitoring.ErrNotFound
		},
		setActive: func(context.Context, bson.ObjectID, bson.ObjectID, bool) (models.Record, error) {
			return models.Record{}, monitoring.ErrNotFound
		},
		delete: func(context.Context, bson.ObjectID, bson.ObjectID) error { return monitoring.ErrNotFound },
	}
	for _, attempt := range []struct{ method, body string }{
		{http.MethodGet, ""}, {http.MethodPatch, `{"active":false}`}, {http.MethodDelete, ""},
	} {
		t.Run(attempt.method, func(t *testing.T) {
			missing := f.request(service, nil, attempt.method, "/api/v1/monitorings/"+bson.NewObjectID().Hex(), attempt.body)
			foreign := f.request(service, nil, attempt.method, f.detailPath(), attempt.body)

			assertMonitoringMissing(t, missing)
			assertMonitoringMissing(t, foreign)
		})
	}
}

func assertMonitoringMissing(t *testing.T, r *httptest.ResponseRecorder) {
	t.Helper()
	require.Equal(t, http.StatusNotFound, r.Code)
	require.JSONEq(t, `{"code":"http_404","message":"Not Found"}`, r.Body.String())
}

type monitoringFixture struct {
	record models.Record
}

func newMonitoringFixture() monitoringFixture {
	at := time.Date(2026, 11, 22, 9, 30, 0, 0, time.FixedZone("Recife", -3*60*60))
	return monitoringFixture{record: models.Record{
		ID: bson.NewObjectID(), OwnerID: bson.NewObjectID(), ProductID: bson.NewObjectID(),
		Active: true, CreatedAt: at, UpdatedAt: at,
	}}
}

func (f monitoringFixture) createBody() string {
	return `{"productId":"` + f.record.ProductID.Hex() + `"}`
}

func (f monitoringFixture) detailPath() string {
	return "/api/v1/monitorings/" + f.record.ID.Hex()
}

func (f monitoringFixture) recordJSON() string {
	return `{"id":"` + f.record.ID.Hex() + `","productId":"` + f.record.ProductID.Hex() +
		`","active":true,"createdAt":"2026-11-22T12:30:00Z","updatedAt":"2026-11-22T12:30:00Z"}`
}

func (f monitoringFixture) request(service monitoringServiceStub, profiles identity.ProfileStore, method, path, body string) *httptest.ResponseRecorder {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	server := httpapi.New(nil, logger)
	if profiles == nil {
		profiles = profileStoreFunc(func(context.Context, string, string, string) (profile.Profile, error) {
			return profile.Profile{ID: f.record.OwnerID}, nil
		})
	}
	verify := func(context.Context, string) (identity.Claims, error) {
		return identity.Claims{Subject: "verified-subject", Name: "Owner", Email: "owner@example.test", Roles: []string{"entrepreneur"}}, nil
	}
	httpapi.RegisterMonitoringEndpoints(server, verify, profiles, handlers.NewMonitoringHandler(service, logger), logger)
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer test")
	req.Header.Set("Content-Type", "application/json")

	response := httptest.NewRecorder()
	server.ServeHTTP(response, req)
	return response
}

type profileStoreFunc func(context.Context, string, string, string) (profile.Profile, error)

func (f profileStoreFunc) LoadOrCreate(ctx context.Context, subject, name, email string) (profile.Profile, error) {
	return f(ctx, subject, name, email)
}

type monitoringServiceStub struct {
	create    func(context.Context, bson.ObjectID, bson.ObjectID) (models.Record, error)
	products  func(context.Context) ([]models.Product, error)
	list      func(context.Context, bson.ObjectID) ([]models.Record, error)
	get       func(context.Context, bson.ObjectID, bson.ObjectID) (models.Record, error)
	setActive func(context.Context, bson.ObjectID, bson.ObjectID, bool) (models.Record, error)
	delete    func(context.Context, bson.ObjectID, bson.ObjectID) error
}

func (s monitoringServiceStub) Create(ctx context.Context, owner, product bson.ObjectID) (models.Record, error) {
	return s.create(ctx, owner, product)
}

func (s monitoringServiceStub) Products(ctx context.Context) ([]models.Product, error) {
	return s.products(ctx)
}

func (s monitoringServiceStub) List(ctx context.Context, owner bson.ObjectID) ([]models.Record, error) {
	return s.list(ctx, owner)
}

func (s monitoringServiceStub) Get(ctx context.Context, owner, id bson.ObjectID) (models.Record, error) {
	return s.get(ctx, owner, id)
}

func (s monitoringServiceStub) SetActive(ctx context.Context, owner, id bson.ObjectID, active bool) (models.Record, error) {
	return s.setActive(ctx, owner, id, active)
}

func (s monitoringServiceStub) Delete(ctx context.Context, owner, id bson.ObjectID) error {
	return s.delete(ctx, owner, id)
}

package handlers_test

import (
	"context"
	"errors"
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

func TestGroupList(t *testing.T) {
	f := newGroupFixture()
	service := groupServiceStub{list: func(_ context.Context, owner bson.ObjectID) ([]models.GroupView, error) {
		require.Equal(t, f.owner, owner)
		return []models.GroupView{f.view()}, nil
	}}

	response := f.request(service, "entrepreneur", http.MethodGet, f.listPath(), "")

	require.Equal(t, http.StatusOK, response.Code)
	require.Equal(t, "no-store", response.Header().Get("Cache-Control"))
	require.JSONEq(t, "["+f.groupViewJSON()+"]", response.Body.String())
}

func TestGroupCreate(t *testing.T) {
	f := newGroupFixture()
	service := groupServiceStub{create: func(_ context.Context, owner bson.ObjectID, name string) (models.Group, error) {
		require.Equal(t, f.owner, owner)
		require.Equal(t, "Trip", name)
		return f.group, nil
	}}

	response := f.request(service, "entrepreneur", http.MethodPost, f.listPath(), `{"name":"Trip"}`)

	require.Equal(t, http.StatusCreated, response.Code)
	require.Equal(t, f.detailPath(), response.Header().Get("Location"))
	require.JSONEq(t, f.groupJSON(), response.Body.String())
}

func TestGroupCreateRejectsInvalidBody(t *testing.T) {
	f := newGroupFixture()
	for name, body := range map[string]string{
		"missing name":   `{}`,
		"extra field":    `{"name":"Trip","ownerId":"x"}`,
		"wrong type":     `{"name":123}`,
		"null payload":   `null`,
		"trailing JSON":  `{"name":"Trip"} {}`,
		"repeated field": `{"name":"A","name":"B"}`,
	} {
		t.Run(name, func(t *testing.T) {
			response := f.request(groupServiceStub{}, "entrepreneur", http.MethodPost, f.listPath(), body)
			require.Equal(t, http.StatusBadRequest, response.Code)
		})
	}
}

func TestGroupCreateRejectsBlankName(t *testing.T) {
	f := newGroupFixture()
	service := groupServiceStub{create: func(context.Context, bson.ObjectID, string) (models.Group, error) {
		return models.Group{}, monitoring.ErrInvalidInput
	}}

	response := f.request(service, "entrepreneur", http.MethodPost, f.listPath(), `{"name":"   "}`)

	require.Equal(t, http.StatusBadRequest, response.Code)
}

func TestGroupDetailAndRename(t *testing.T) {
	f := newGroupFixture()
	service := groupServiceStub{
		get: func(_ context.Context, owner, id bson.ObjectID) (models.GroupView, error) {
			require.Equal(t, f.owner, owner)
			require.Equal(t, f.group.ID, id)
			return f.view(), nil
		},
		rename: func(_ context.Context, owner, id bson.ObjectID, name string) (models.Group, error) {
			require.Equal(t, f.owner, owner)
			require.Equal(t, f.group.ID, id)
			require.Equal(t, "Renamed", name)
			return f.group, nil
		},
	}

	detail := f.request(service, "entrepreneur", http.MethodGet, f.detailPath(), "")
	require.Equal(t, http.StatusOK, detail.Code)
	require.JSONEq(t, f.detailJSON(), detail.Body.String())

	renamed := f.request(service, "entrepreneur", http.MethodPatch, f.detailPath(), `{"name":"Renamed"}`)
	require.Equal(t, http.StatusOK, renamed.Code)
	require.JSONEq(t, f.groupJSON(), renamed.Body.String())
}

func TestGroupDelete(t *testing.T) {
	f := newGroupFixture()
	service := groupServiceStub{delete: func(_ context.Context, owner, id bson.ObjectID) error {
		require.Equal(t, f.owner, owner)
		require.Equal(t, f.group.ID, id)
		return nil
	}}

	response := f.request(service, "entrepreneur", http.MethodDelete, f.detailPath(), "")

	require.Equal(t, http.StatusNoContent, response.Code)
}

func TestGroupMissingOrForeign(t *testing.T) {
	f := newGroupFixture()
	service := groupServiceStub{
		get: func(context.Context, bson.ObjectID, bson.ObjectID) (models.GroupView, error) {
			return models.GroupView{}, monitoring.ErrNotFound
		},
		rename: func(context.Context, bson.ObjectID, bson.ObjectID, string) (models.Group, error) {
			return models.Group{}, monitoring.ErrNotFound
		},
		delete: func(context.Context, bson.ObjectID, bson.ObjectID) error {
			return monitoring.ErrNotFound
		},
		removeProduct: func(context.Context, bson.ObjectID, bson.ObjectID, bson.ObjectID) error {
			return monitoring.ErrNotFound
		},
	}
	for name, attempt := range map[string]struct{ method, path, body string }{
		"detail":         {http.MethodGet, f.detailPath(), ""},
		"rename":         {http.MethodPatch, f.detailPath(), `{"name":"X"}`},
		"delete":         {http.MethodDelete, f.detailPath(), ""},
		"remove product": {http.MethodDelete, f.productPath(), ""},
	} {
		t.Run(name, func(t *testing.T) {
			response := f.request(service, "entrepreneur", attempt.method, attempt.path, attempt.body)
			require.Equal(t, http.StatusNotFound, response.Code)
			require.JSONEq(t, `{"code":"http_404","message":"Not Found"}`, response.Body.String())
		})
	}
}

func TestGroupAddProduct(t *testing.T) {
	f := newGroupFixture()
	service := groupServiceStub{addProduct: func(_ context.Context, owner, groupID, productID bson.ObjectID) (models.GroupItemView, error) {
		require.Equal(t, f.owner, owner)
		require.Equal(t, f.group.ID, groupID)
		require.Equal(t, f.item.ProductID, productID)
		return f.item, nil
	}}

	response := f.request(service, "entrepreneur", http.MethodPost, f.productsPath(),
		`{"productId":"`+f.item.ProductID.Hex()+`"}`)

	require.Equal(t, http.StatusCreated, response.Code)
	require.Equal(t, f.productPath(), response.Header().Get("Location"))
	require.JSONEq(t, f.itemJSON(), response.Body.String())
}

func TestGroupAddProductErrors(t *testing.T) {
	f := newGroupFixture()
	product := f.item.ProductID.Hex()
	for name, tc := range map[string]struct {
		body    string
		service groupServiceStub
		status  int
	}{
		"invalid id":    {`{"productId":"nope"}`, groupServiceStub{}, http.StatusBadRequest},
		"missing field": {`{}`, groupServiceStub{}, http.StatusBadRequest},
		"duplicate": {`{"productId":"` + product + `"}`, groupServiceStub{addProduct: func(context.Context, bson.ObjectID, bson.ObjectID, bson.ObjectID) (models.GroupItemView, error) {
			return models.GroupItemView{}, monitoring.ErrGroupDuplicate
		}}, http.StatusConflict},
		"missing product": {`{"productId":"` + product + `"}`, groupServiceStub{addProduct: func(context.Context, bson.ObjectID, bson.ObjectID, bson.ObjectID) (models.GroupItemView, error) {
			return models.GroupItemView{}, monitoring.ErrNotFound
		}}, http.StatusNotFound},
	} {
		t.Run(name, func(t *testing.T) {
			response := f.request(tc.service, "entrepreneur", http.MethodPost, f.productsPath(), tc.body)
			require.Equal(t, tc.status, response.Code)
		})
	}
}

func TestGroupWriteErrorsDoNotLeakSecrets(t *testing.T) {
	f := newGroupFixture()
	service := groupServiceStub{list: func(context.Context, bson.ObjectID) ([]models.GroupView, error) {
		return nil, errors.New("private database detail")
	}}
	response := f.request(service, "entrepreneur", http.MethodGet, f.listPath(), "")
	require.Equal(t, http.StatusInternalServerError, response.Code)
	require.NotContains(t, response.Body.String(), "private database detail")

	unavailable := groupServiceStub{create: func(context.Context, bson.ObjectID, string) (models.Group, error) {
		return models.Group{}, monitoring.ErrUnavailable
	}}
	response = f.request(unavailable, "entrepreneur", http.MethodPost, f.listPath(), `{"name":"Trip"}`)
	require.Equal(t, http.StatusServiceUnavailable, response.Code)
	require.NotContains(t, response.Body.String(), "storage")
}

func TestGroupRoutesRequireEntrepreneur(t *testing.T) {
	f := newGroupFixture()
	for _, role := range []string{"end_user", "manager", "admin"} {
		t.Run(role, func(t *testing.T) {
			response := f.request(groupServiceStub{}, role, http.MethodGet, f.listPath(), "")
			require.Equal(t, http.StatusForbidden, response.Code)
		})
	}
}

type groupFixture struct {
	group models.Group
	item  models.GroupItemView
	owner bson.ObjectID
}

func newGroupFixture() groupFixture {
	at := time.Date(2026, 12, 3, 12, 10, 0, 0, time.UTC)
	group := models.Group{ID: bson.NewObjectID(), OwnerID: bson.NewObjectID(), Name: "3D Printing", CreatedAt: at, UpdatedAt: at}
	item := models.GroupItemView{ProductID: bson.NewObjectID(), Title: "PLA Filament 1kg", Variant: "Black", Packaging: "1 spool", AddedAt: at}
	return groupFixture{group: group, item: item, owner: group.OwnerID}
}

func (f groupFixture) view() models.GroupView {
	return models.GroupView{Group: f.group, ItemCount: 1, Items: []models.GroupItemView{f.item}}
}

func (f groupFixture) listPath() string     { return "/api/v1/interest-groups" }
func (f groupFixture) detailPath() string   { return f.listPath() + "/" + f.group.ID.Hex() }
func (f groupFixture) productsPath() string { return f.detailPath() + "/products" }
func (f groupFixture) productPath() string  { return f.productsPath() + "/" + f.item.ProductID.Hex() }

func (f groupFixture) groupJSON() string {
	return `{"id":"` + f.group.ID.Hex() + `","name":"3D Printing","itemCount":0,` +
		`"createdAt":"2026-12-03T12:10:00Z","updatedAt":"2026-12-03T12:10:00Z"}`
}

func (f groupFixture) groupViewJSON() string {
	return `{"id":"` + f.group.ID.Hex() + `","name":"3D Printing","itemCount":1,` +
		`"createdAt":"2026-12-03T12:10:00Z","updatedAt":"2026-12-03T12:10:00Z"}`
}

func (f groupFixture) detailJSON() string {
	return `{"id":"` + f.group.ID.Hex() + `","name":"3D Printing","itemCount":1,` +
		`"createdAt":"2026-12-03T12:10:00Z","updatedAt":"2026-12-03T12:10:00Z","items":[` + f.itemJSON() + `]}`
}

func (f groupFixture) itemJSON() string {
	return `{"productId":"` + f.item.ProductID.Hex() + `","title":"PLA Filament 1kg","variant":"Black",` +
		`"packaging":"1 spool","addedAt":"2026-12-03T12:10:00Z"}`
}

func (f groupFixture) request(service groupServiceStub, role, method, path, body string) *httptest.ResponseRecorder {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	server := httpapi.New(nil, logger)
	profiles := profileStoreFunc(func(context.Context, string, string, string) (profile.Profile, error) {
		return profile.Profile{ID: f.owner}, nil
	})
	verify := func(context.Context, string) (identity.Claims, error) {
		return identity.Claims{Subject: "verified-subject", Name: "Owner", Email: "owner@example.test", Roles: []string{role}}, nil
	}
	handler := handlers.NewGroupHandler(service, logger)
	authenticate := identity.AuthenticateToken(verify)
	authorize := identity.AuthorizeProfile(profiles, logger, "entrepreneur")
	server.GET(f.listPath(), handler.List, authenticate, authorize)
	server.POST(f.listPath(), handler.Create, authenticate, authorize)
	server.GET("/api/v1/interest-groups/:groupId", handler.Detail, authenticate, authorize)
	server.PATCH("/api/v1/interest-groups/:groupId", handler.Rename, authenticate, authorize)
	server.DELETE("/api/v1/interest-groups/:groupId", handler.Delete, authenticate, authorize)
	server.POST("/api/v1/interest-groups/:groupId/products", handler.AddProduct, authenticate, authorize)
	server.DELETE("/api/v1/interest-groups/:groupId/products/:productId", handler.RemoveProduct, authenticate, authorize)
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer test")
	req.Header.Set("Content-Type", "application/json")

	response := httptest.NewRecorder()
	server.ServeHTTP(response, req)
	return response
}

type groupServiceStub struct {
	list          func(context.Context, bson.ObjectID) ([]models.GroupView, error)
	create        func(context.Context, bson.ObjectID, string) (models.Group, error)
	get           func(context.Context, bson.ObjectID, bson.ObjectID) (models.GroupView, error)
	rename        func(context.Context, bson.ObjectID, bson.ObjectID, string) (models.Group, error)
	delete        func(context.Context, bson.ObjectID, bson.ObjectID) error
	addProduct    func(context.Context, bson.ObjectID, bson.ObjectID, bson.ObjectID) (models.GroupItemView, error)
	removeProduct func(context.Context, bson.ObjectID, bson.ObjectID, bson.ObjectID) error
}

func (s groupServiceStub) List(ctx context.Context, owner bson.ObjectID) ([]models.GroupView, error) {
	if s.list == nil {
		return nil, nil
	}
	return s.list(ctx, owner)
}

func (s groupServiceStub) Create(ctx context.Context, owner bson.ObjectID, name string) (models.Group, error) {
	if s.create == nil {
		return models.Group{}, monitoring.ErrInvalidInput
	}
	return s.create(ctx, owner, name)
}

func (s groupServiceStub) Get(ctx context.Context, owner, id bson.ObjectID) (models.GroupView, error) {
	if s.get == nil {
		return models.GroupView{}, monitoring.ErrNotFound
	}
	return s.get(ctx, owner, id)
}

func (s groupServiceStub) Rename(ctx context.Context, owner, id bson.ObjectID, name string) (models.Group, error) {
	if s.rename == nil {
		return models.Group{}, monitoring.ErrNotFound
	}
	return s.rename(ctx, owner, id, name)
}

func (s groupServiceStub) Delete(ctx context.Context, owner, id bson.ObjectID) error {
	if s.delete == nil {
		return monitoring.ErrNotFound
	}
	return s.delete(ctx, owner, id)
}

func (s groupServiceStub) AddProduct(ctx context.Context, owner, groupID, productID bson.ObjectID) (models.GroupItemView, error) {
	if s.addProduct == nil {
		return models.GroupItemView{}, monitoring.ErrNotFound
	}
	return s.addProduct(ctx, owner, groupID, productID)
}

func (s groupServiceStub) RemoveProduct(ctx context.Context, owner, groupID, productID bson.ObjectID) error {
	if s.removeProduct == nil {
		return monitoring.ErrNotFound
	}
	return s.removeProduct(ctx, owner, groupID, productID)
}

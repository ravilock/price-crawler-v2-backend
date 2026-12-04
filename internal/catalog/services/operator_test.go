package services

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type productRepositoryStub struct {
	OperatorRepository
	insert func(context.Context, catalog.ProductRecord) error
	find   func(context.Context, bson.ObjectID) (catalog.ProductRecord, error)
}

func (s productRepositoryStub) InsertProduct(ctx context.Context, record catalog.ProductRecord) error {
	return s.insert(ctx, record)
}

func (s productRepositoryStub) FindProduct(ctx context.Context, id bson.ObjectID) (catalog.ProductRecord, error) {
	return s.find(ctx, id)
}

func TestCreateProductDuplicate(t *testing.T) {
	id := bson.NewObjectID()
	input := catalog.ProductInput{Title: "Example", Variant: catalog.Variant{Description: "blue"}, Packaging: catalog.Packaging{Description: "box", UnitCount: 1}}
	saved, fields := prepareProduct(input)
	require.Empty(t, fields)
	saved.ID = id
	repo := productRepositoryStub{
		insert: func(context.Context, catalog.ProductRecord) error {
			return fmt.Errorf("wrapped: %w", catalog.ErrDuplicateProduct)
		},
		find: func(_ context.Context, got bson.ObjectID) (catalog.ProductRecord, error) {
			require.Equal(t, id, got)
			return saved, nil
		},
	}
	service := NewOperator(repo)
	product, created, err := service.CreateProduct(t.Context(), id.Hex(), input)
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, id.Hex(), product.ID)
	input.Packaging.UnitCount = 2
	_, _, err = service.CreateProduct(t.Context(), id.Hex(), input)
	require.ErrorIs(t, err, catalog.ErrProductConflict)
}

type dashboardRepositoryStub struct {
	OperatorRepository
	counts catalog.DashboardCounts
	err    error
	domain string
}

func (s *dashboardRepositoryStub) DashboardCounts(_ context.Context, domain string, _ time.Time) (catalog.DashboardCounts, error) {
	s.domain = domain
	return s.counts, s.err
}

func TestOperatorDashboardAllCounts(t *testing.T) {
	repository := &dashboardRepositoryStub{counts: catalog.DashboardCounts{FreshOffers: 1, ExpiredOffers: 2, FailedCollections: 3, PendingReviews: 4}}
	service := NewOperator(repository)
	dashboard, err := service.Dashboard(t.Context(), "", "")
	require.NoError(t, err)
	require.NotEmpty(t, dashboard.AsOf)
	require.Equal(t, int64(1), dashboard.FreshOffers.Count)
	require.Equal(t, int64(2), dashboard.ExpiredOffers.Count)
	require.Equal(t, int64(3), dashboard.FailedCollections.Count)
	require.Equal(t, int64(4), dashboard.PendingReviews.Count)
	require.Equal(t, "/api/v1/operations/catalog/offers?freshness=current", dashboard.FreshOffers.DetailPath)
	require.Equal(t, "/api/v1/operations/catalog/jobs?operation=product_retrieval&status=failed", dashboard.FailedCollections.DetailPath)
}

func TestOperatorDashboardStatusSelection(t *testing.T) {
	repository := &dashboardRepositoryStub{counts: catalog.DashboardCounts{FreshOffers: 1, ExpiredOffers: 2, FailedCollections: 3, PendingReviews: 4}}
	service := NewOperator(repository)
	dashboard, err := service.Dashboard(t.Context(), "", "pending")
	require.NoError(t, err)
	require.Nil(t, dashboard.FreshOffers)
	require.Nil(t, dashboard.ExpiredOffers)
	require.Nil(t, dashboard.FailedCollections)
	require.NotNil(t, dashboard.PendingReviews)
	require.Equal(t, int64(4), dashboard.PendingReviews.Count)
}

func TestOperatorDashboardDomainDetailPath(t *testing.T) {
	repository := &dashboardRepositoryStub{}
	service := NewOperator(repository)
	dashboard, err := service.Dashboard(t.Context(), "Store.Example", "")
	require.NoError(t, err)
	require.Equal(t, "store.example", repository.domain)
	require.Contains(t, dashboard.FreshOffers.DetailPath, "domain=store.example")
	require.Contains(t, dashboard.PendingReviews.DetailPath, "status=pending&domain=store.example")
}

func TestOperatorDashboardInvalidStatus(t *testing.T) {
	service := NewOperator(&dashboardRepositoryStub{})
	_, err := service.Dashboard(t.Context(), "", "unknown")
	require.ErrorIs(t, err, catalog.ErrInvalidInput)
}

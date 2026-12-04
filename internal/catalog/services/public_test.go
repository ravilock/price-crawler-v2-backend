package services

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type publicRepositoryStub struct {
	rows []models.ComparisonRow
	err  error
}

func (s publicRepositoryStub) ListProducts(context.Context, catalog.CatalogQuery) (catalog.ProductPage, error) {
	return catalog.ProductPage{}, s.err
}

func (s publicRepositoryStub) ListStores(context.Context, catalog.StoreQuery) (catalog.StorePage, error) {
	return catalog.StorePage{}, s.err
}

func (s publicRepositoryStub) History(context.Context, string, catalog.HistoryQuery) (catalog.HistoryPage, error) {
	return catalog.HistoryPage{}, s.err
}

func (s publicRepositoryStub) ComparisonRows(context.Context, bson.ObjectID) ([]models.ComparisonRow, error) {
	return s.rows, s.err
}

func TestPublicForwardsCatalogAndStoreQueries(t *testing.T) {
	store := NewMockPublicRepository(t)
	query := catalog.CatalogQuery{Limit: 10, Q: "filamento", Brand: "Marca", Store: "robocore",
		Availability: "available", Sort: "best_price"}
	expected := catalog.ProductPage{Items: []catalog.CatalogProduct{{OfferCount: 2, EligibleOfferCount: 1}}}
	store.EXPECT().ListProducts(mock.Anything, query).Return(expected, nil).Once()
	page, err := NewPublic(store).ListProducts(t.Context(), query)
	require.NoError(t, err)
	require.Equal(t, expected, page)

	stores := catalog.StorePage{Items: []catalog.StoreSummary{{ID: "robocore", Name: "RoboCore"}}}
	store.EXPECT().ListStores(mock.Anything, catalog.StoreQuery{Limit: 5}).Return(stores, nil).Once()
	page2, err := NewPublic(store).ListStores(t.Context(), catalog.StoreQuery{Limit: 5})
	require.NoError(t, err)
	require.Equal(t, stores, page2)
}

func TestPublicForwardsHistoryQuery(t *testing.T) {
	store := NewMockPublicRepository(t)
	id := bson.NewObjectID().Hex()
	from := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	to := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)
	query := catalog.HistoryQuery{Limit: 25, OfferID: bson.NewObjectID().Hex(), From: &from, To: &to,
		Store: "robocore", Availability: "available"}
	expected := catalog.HistoryPage{Items: []catalog.HistoryEntry{}}
	store.EXPECT().History(mock.Anything, id, query).Return(expected, nil).Once()
	page, err := NewPublic(store).History(t.Context(), id, query)
	require.NoError(t, err)
	require.Equal(t, expected, page)
}

func TestCompareErrors(t *testing.T) {
	id := bson.NewObjectID().Hex()
	outage := errors.New("storage failure")
	for _, tc := range []struct {
		name string
		id   string
		repo publicRepositoryStub
		want error
	}{
		{name: "invalid ID", id: "invalid", want: catalog.ErrInvalidInput},
		{name: "missing product", id: id, want: catalog.ErrNotFound},
		{name: "storage error", id: id, repo: publicRepositoryStub{err: outage}, want: outage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewPublic(tc.repo).Compare(t.Context(), tc.id, time.Now())
			require.ErrorIs(t, err, tc.want)
		})
	}
}

func TestCompareUsesRepositoryRows(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	product, offer := bson.NewObjectID(), bson.NewObjectID()
	price := int64(250)
	store := NewMockPublicRepository(t)
	store.EXPECT().ComparisonRows(mock.Anything, product).Return([]models.ComparisonRow{{
		ProductID: product.Hex(), OfferID: offer, CollectedAt: now.Add(-time.Hour), Availability: "available", PriceCents: &price, CurrentSource: true,
	}}, nil).Once()
	result, err := NewPublic(store).Compare(t.Context(), product.Hex(), now)
	require.NoError(t, err)
	require.Equal(t, product.Hex(), result.Product.ID)
	require.Equal(t, []string{offer.Hex()}, result.BestOfferIDs)
}

func TestComparePublishedRows(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	price := int64(100)
	first, second := bson.NewObjectID(), bson.NewObjectID()
	row := func(id bson.ObjectID, when time.Time, status string, amount *int64) models.ComparisonRow {
		var r models.ComparisonRow
		r.OfferID = id
		r.CollectedAt = when
		r.Availability = status
		r.PriceCents = amount
		r.PaymentCondition = "pix"
		r.CurrentSource = true
		return r
	}
	result := compareRows([]models.ComparisonRow{
		row(first, now.Add(-time.Hour), "available", &price),
		row(first, now.Add(-2*time.Hour), "available", &price),
		row(second, now.Add(-time.Hour), "available", &price),
	}, now)
	require.Len(t, result.Offers, 2)
	require.Equal(t, []string{first.Hex(), second.Hex()}, result.BestOfferIDs)

	result = compareRows([]models.ComparisonRow{
		row(first, now.Add(-24*time.Hour), "available", &price),
		row(second, now.Add(-time.Hour), "unknown", &price),
	}, now)
	require.Empty(t, result.BestOfferIDs)
	require.Equal(t, "expired", result.Offers[0].Freshness)
	require.False(t, result.Offers[1].Eligible)
}

func TestCompareExcludesHistoryOnlySourceFromBestPrice(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	price := int64(100)
	offer := bson.NewObjectID()
	// The observation is fresh and available, but a history-only approval
	// removes it from the current price selection.
	historyOnly := models.ComparisonRow{
		OfferID: offer, CollectedAt: now.Add(-time.Hour), Availability: "available", PriceCents: &price, CurrentSource: false,
	}
	result := compareRows([]models.ComparisonRow{historyOnly}, now)
	require.Empty(t, result.BestOfferIDs)
	require.Equal(t, "current", result.Offers[0].Freshness)
	require.False(t, result.Offers[0].Eligible)
}

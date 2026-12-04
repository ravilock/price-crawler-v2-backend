package services

import (
	"context"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/assemblers"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/repositories"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type PublicRepository interface {
	ListProducts(context.Context, catalog.CatalogQuery) (catalog.ProductPage, error)
	ListStores(context.Context, catalog.StoreQuery) (catalog.StorePage, error)
	History(context.Context, string, catalog.HistoryQuery) (catalog.HistoryPage, error)
	ComparisonRows(context.Context, bson.ObjectID) ([]models.ComparisonRow, error)
}

type Public struct{ repository PublicRepository }

func NewPublic(repository PublicRepository) *Public { return &Public{repository: repository} }

func (s *Public) ListProducts(ctx context.Context, query catalog.CatalogQuery) (catalog.ProductPage, error) {
	return s.repository.ListProducts(ctx, query)
}

func (s *Public) ListStores(ctx context.Context, query catalog.StoreQuery) (catalog.StorePage, error) {
	return s.repository.ListStores(ctx, query)
}

func (s *Public) History(ctx context.Context, product string, query catalog.HistoryQuery) (catalog.HistoryPage, error) {
	return s.repository.History(ctx, product, query)
}

func (s *Public) Compare(ctx context.Context, product string, now time.Time) (catalog.Comparison, error) {
	id, err := bson.ObjectIDFromHex(product)
	if err != nil {
		return catalog.Comparison{}, catalog.ErrInvalidInput
	}
	rows, err := s.repository.ComparisonRows(ctx, id)
	if err != nil {
		return catalog.Comparison{}, err
	}
	if len(rows) == 0 {
		return catalog.Comparison{}, catalog.ErrNotFound
	}
	return compareRows(rows, now), nil
}

func compareRows(rows []models.ComparisonRow, now time.Time) catalog.Comparison {
	result := catalog.Comparison{Offers: []catalog.OfferSummary{}, BestOfferIDs: []string{}}
	if len(rows) == 0 {
		return result
	}
	result.Product = assemblers.Product(rows[0])
	for _, row := range rows {
		if row.OfferImage != nil {
			result.Product.Image = assemblers.ProductImage(row.OfferImage)
			break
		}
	}
	seen := make(map[bson.ObjectID]bool)
	var lowest int64
	for _, row := range rows {
		if seen[row.OfferID] {
			continue
		}
		seen[row.OfferID] = true
		evaluation := repositories.CurrentPriceEvaluation{
			CurrentSource: row.CurrentSource,
			CollectedAt:   row.CollectedAt.UTC(),
			Availability:  row.Availability,
			PriceCents:    row.PriceCents,
		}
		freshness, eligible := evaluation.Freshness(now), evaluation.Eligible(now)
		offer := assemblers.Offer(row, freshness, eligible)
		result.Offers = append(result.Offers, offer)
		if !eligible {
			continue
		}
		if len(result.BestOfferIDs) == 0 || offer.Price.AmountCents < lowest {
			lowest = offer.Price.AmountCents
			result.BestOfferIDs = []string{offer.ID}
		} else if offer.Price.AmountCents == lowest {
			result.BestOfferIDs = append(result.BestOfferIDs, offer.ID)
		}
	}
	return result
}

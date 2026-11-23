package assemblers

import (
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/responses"
)

func AssembleProductsResponse(products []models.Product) []responses.Product {
	response := make([]responses.Product, 0, len(products))
	for _, product := range products {
		response = append(response, responses.Product{
			ID: product.ID.Hex(), Title: product.Title, Variant: product.Variant, Packaging: product.Packaging,
		})
	}
	return response
}

func AssembleMonitoringResponse(record models.Record) responses.Monitoring {
	return responses.Monitoring{
		ID: record.ID.Hex(), ProductID: record.ProductID.Hex(), Active: record.Active,
		CreatedAt: record.CreatedAt.UTC(), UpdatedAt: record.UpdatedAt.UTC(),
	}
}

func AssembleMonitoringsResponse(records []models.Record) []responses.Monitoring {
	response := make([]responses.Monitoring, 0, len(records))
	for _, record := range records {
		response = append(response, AssembleMonitoringResponse(record))
	}
	return response
}

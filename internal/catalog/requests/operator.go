package requests

import (
	"strings"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
)

var operatorOfferStatuses = map[string]bool{"active": true, "inactive": true, "paused": true}
var operatorFreshness = map[string]bool{"current": true, "expired": true}
var dashboardStatuses = map[string]bool{"current": true, "expired": true, "failed": true, "pending": true}
var operatorJobOperations = map[string]bool{"category_discovery": true, "store_wide_discovery": true, "product_retrieval": true}
var operatorJobStatuses = map[string]bool{"pending": true, "processing": true, "retry_wait": true, "completed": true, "failed": true}

// BindOperatorOfferQuery reads the operator offer list parameters.
func BindOperatorOfferQuery(c *echo.Context) (catalog.OperatorOfferQuery, error) {
	limit, err := BindLimit(c)
	if err != nil {
		return catalog.OperatorOfferQuery{}, err
	}
	cursor, err := BindCursor(c)
	if err != nil {
		return catalog.OperatorOfferQuery{}, err
	}
	query := catalog.OperatorOfferQuery{Limit: limit, Cursor: cursor}
	if query.Q, _, err = singleQueryValue(c, "q"); err != nil {
		return catalog.OperatorOfferQuery{}, err
	}
	domain, _, err := singleQueryValue(c, "domain")
	if err != nil {
		return catalog.OperatorOfferQuery{}, err
	}
	query.Domain = strings.ToLower(domain)
	status, exists, err := singleQueryValue(c, "status")
	if err != nil {
		return catalog.OperatorOfferQuery{}, err
	}
	if exists {
		status = strings.ToLower(status)
		if !operatorOfferStatuses[status] {
			return catalog.OperatorOfferQuery{}, catalog.ErrInvalidInput
		}
		query.Status = status
	}
	freshness, exists, err := singleQueryValue(c, "freshness")
	if err != nil {
		return catalog.OperatorOfferQuery{}, err
	}
	if exists {
		freshness = strings.ToLower(freshness)
		if !operatorFreshness[freshness] {
			return catalog.OperatorOfferQuery{}, catalog.ErrInvalidInput
		}
		query.Freshness = freshness
	}
	return query, nil
}

// BindOperatorProductQuery reads the operator product list parameters.
func BindOperatorProductQuery(c *echo.Context) (catalog.OperatorProductQuery, error) {
	limit, err := BindLimit(c)
	if err != nil {
		return catalog.OperatorProductQuery{}, err
	}
	cursor, err := BindCursor(c)
	if err != nil {
		return catalog.OperatorProductQuery{}, err
	}
	query := catalog.OperatorProductQuery{Limit: limit, Cursor: cursor}
	if query.Q, _, err = singleQueryValue(c, "q"); err != nil {
		return catalog.OperatorProductQuery{}, err
	}
	return query, nil
}

// BindJobListQuery reads the operator job list parameters.
func BindJobListQuery(c *echo.Context) (catalog.JobListQuery, error) {
	limit, err := BindLimit(c)
	if err != nil {
		return catalog.JobListQuery{}, err
	}
	cursor, err := BindCursor(c)
	if err != nil {
		return catalog.JobListQuery{}, err
	}
	query := catalog.JobListQuery{Limit: limit, Cursor: cursor}
	domain, _, err := singleQueryValue(c, "domain")
	if err != nil {
		return catalog.JobListQuery{}, err
	}
	query.Domain = strings.ToLower(domain)
	status, exists, err := singleQueryValue(c, "status")
	if err != nil {
		return catalog.JobListQuery{}, err
	}
	if exists {
		if !operatorJobStatuses[status] {
			return catalog.JobListQuery{}, catalog.ErrInvalidInput
		}
		query.Status = status
	}
	operation, exists, err := singleQueryValue(c, "operation")
	if err != nil {
		return catalog.JobListQuery{}, err
	}
	if exists {
		if !operatorJobOperations[operation] {
			return catalog.JobListQuery{}, catalog.ErrInvalidInput
		}
		query.Operation = operation
	}
	return query, nil
}

// BindDashboardQuery reads the dashboard domain and status parameters.
func BindDashboardQuery(c *echo.Context) (string, string, error) {
	domain, _, err := singleQueryValue(c, "domain")
	if err != nil {
		return "", "", err
	}
	status, exists, err := singleQueryValue(c, "status")
	if err != nil {
		return "", "", err
	}
	if exists {
		status = strings.ToLower(status)
		if !dashboardStatuses[status] {
			return "", "", catalog.ErrInvalidInput
		}
	}
	return strings.ToLower(domain), status, nil
}

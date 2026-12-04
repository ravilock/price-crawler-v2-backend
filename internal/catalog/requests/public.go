package requests

import (
	"strings"
	"time"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
)

var publicAvailabilityValues = map[string]bool{"available": true, "unavailable": true, "unknown": true}

// singleQueryValue reads one optional query parameter. A repeated parameter or
// a blank value is invalid input.
func singleQueryValue(c *echo.Context, name string) (string, bool, error) {
	values, exists := c.QueryParams()[name]
	if !exists {
		return "", false, nil
	}
	if len(values) != 1 {
		return "", false, catalog.ErrInvalidInput
	}
	value := strings.TrimSpace(values[0])
	if value == "" {
		return "", false, catalog.ErrInvalidInput
	}
	return value, true, nil
}

func bindAvailability(c *echo.Context) (string, error) {
	value, exists, err := singleQueryValue(c, "availability")
	if err != nil || !exists {
		return "", err
	}
	value = strings.ToLower(value)
	if !publicAvailabilityValues[value] {
		return "", catalog.ErrInvalidInput
	}
	return value, nil
}

// BindCatalogQuery reads the public catalog list parameters.
func BindCatalogQuery(c *echo.Context) (catalog.CatalogQuery, error) {
	limit, err := BindLimit(c)
	if err != nil {
		return catalog.CatalogQuery{}, err
	}
	cursor, err := BindCursor(c)
	if err != nil {
		return catalog.CatalogQuery{}, err
	}
	query := catalog.CatalogQuery{Limit: limit, Cursor: cursor}
	if query.Q, _, err = singleQueryValue(c, "q"); err != nil {
		return catalog.CatalogQuery{}, err
	}
	if query.Brand, _, err = singleQueryValue(c, "brand"); err != nil {
		return catalog.CatalogQuery{}, err
	}
	if query.Store, _, err = singleQueryValue(c, "store"); err != nil {
		return catalog.CatalogQuery{}, err
	}
	if query.Availability, err = bindAvailability(c); err != nil {
		return catalog.CatalogQuery{}, err
	}
	sort, exists, err := singleQueryValue(c, "sort")
	if err != nil {
		return catalog.CatalogQuery{}, err
	}
	if exists {
		switch strings.ToLower(sort) {
		case "title":
			query.Sort = ""
		case "best_price":
			query.Sort = "best_price"
		default:
			return catalog.CatalogQuery{}, catalog.ErrInvalidInput
		}
	}
	return query, nil
}

// BindStoreQuery reads the public store list parameters.
func BindStoreQuery(c *echo.Context) (catalog.StoreQuery, error) {
	limit, err := BindLimit(c)
	if err != nil {
		return catalog.StoreQuery{}, err
	}
	cursor, err := BindCursor(c)
	if err != nil {
		return catalog.StoreQuery{}, err
	}
	return catalog.StoreQuery{Limit: limit, Cursor: cursor}, nil
}

// BindHistoryQuery reads the published history parameters.
func BindHistoryQuery(c *echo.Context) (catalog.HistoryQuery, error) {
	limit, err := BindLimit(c)
	if err != nil {
		return catalog.HistoryQuery{}, err
	}
	cursor, err := BindCursor(c)
	if err != nil {
		return catalog.HistoryQuery{}, err
	}
	query := catalog.HistoryQuery{Limit: limit, Cursor: cursor}
	if offer, exists, err := singleQueryValue(c, "offerId"); err != nil {
		return catalog.HistoryQuery{}, err
	} else if exists {
		if !objectIDValue.MatchString(offer) {
			return catalog.HistoryQuery{}, catalog.ErrInvalidInput
		}
		query.OfferID = offer
	}
	if query.Store, _, err = singleQueryValue(c, "store"); err != nil {
		return catalog.HistoryQuery{}, err
	}
	if query.Availability, err = bindAvailability(c); err != nil {
		return catalog.HistoryQuery{}, err
	}
	if query.From, err = bindTime(c, "from"); err != nil {
		return catalog.HistoryQuery{}, err
	}
	if query.To, err = bindTime(c, "to"); err != nil {
		return catalog.HistoryQuery{}, err
	}
	if query.From != nil && query.To != nil && !query.From.Before(*query.To) {
		return catalog.HistoryQuery{}, catalog.ErrInvalidInput
	}
	return query, nil
}

func bindTime(c *echo.Context, name string) (*time.Time, error) {
	value, exists, err := singleQueryValue(c, name)
	if err != nil || !exists {
		return nil, err
	}
	parsed, parseErr := time.Parse(time.RFC3339, value)
	if parseErr != nil {
		return nil, catalog.ErrInvalidInput
	}
	utc := parsed.UTC()
	return &utc, nil
}

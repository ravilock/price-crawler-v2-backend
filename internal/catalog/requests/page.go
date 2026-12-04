package requests

import (
	"encoding/base64"
	"encoding/json"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
)

type Limit struct {
	Value int `query:"limit" validate:"gte=1,lte=100"`
}

type Cursor struct {
	Value string `query:"cursor"`
}

func BindLimit(c *echo.Context) (int, error) {
	request := Limit{Value: 25}
	values, exists := c.QueryParams()["limit"]
	if exists {
		if len(values) != 1 || values[0] == "" {
			return 0, catalog.ErrInvalidInput
		}
		if err := echo.BindQueryParams(c, &request); err != nil {
			return 0, catalog.ErrInvalidInput
		}
	}
	if err := c.Validate(&request); err != nil {
		return 0, catalog.ErrInvalidInput
	}
	return request.Value, nil
}

func BindCursor(c *echo.Context) (string, error) {
	values, exists := c.QueryParams()["cursor"]
	if !exists {
		return "", nil
	}
	if len(values) != 1 || values[0] == "" {
		return "", catalog.ErrInvalidInput
	}
	var request Cursor
	if err := echo.BindQueryParams(c, &request); err != nil {
		return "", catalog.ErrInvalidInput
	}
	if err := c.Validate(&request); err != nil {
		return "", catalog.ErrInvalidInput
	}
	return request.Value, nil
}

// CursorScope is the query identity bound into one opaque cursor. A cursor is
// accepted only for the same route, product, filters, sort order, and
// evaluation time that produced it. An empty scope field means the default
// query, so a legacy cursor stays valid for unchanged default reads.
type CursorScope struct {
	Route   string
	Product string
	Filters string
	Sort    string
	AsOf    time.Time
}

// CursorPosition is the sort position of the last item on a page. A route uses
// the fields it needs and leaves the others empty.
type CursorPosition struct {
	Title string
	ID    string
	Time  time.Time
	// Price is the numeric sort price for a best-price page. It is nil for the
	// default title order.
	Price *int64
	// AsOf is the evaluation time carried by the cursor. A continuation reuses
	// it so freshness stays fixed across pages.
	AsOf time.Time
}

// cursorToken is the on-the-wire cursor form. The tags keep the initial cursor
// format readable: route, product, title, ID, and time. The filter, sort,
// evaluation-time, and price fields extend that format for the new query reads.
type cursorToken struct {
	Route   string    `json:"r"`
	Product string    `json:"p,omitempty"`
	Title   string    `json:"t,omitempty"`
	ID      string    `json:"i"`
	Time    time.Time `json:"d"`
	Price   *int64    `json:"pr,omitempty"`
	Filters string    `json:"f,omitempty"`
	Sort    string    `json:"s,omitempty"`
	AsOf    time.Time `json:"a"`
}

var objectIDValue = regexp.MustCompile(`^[0-9a-f]{24}$`)
var observationIDValue = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// EncodeCursor returns the opaque token for a scope and position. The token
// carries its scope, so a later decode can reject a cursor from another query.
func EncodeCursor(scope CursorScope, position CursorPosition) *string {
	data, _ := json.Marshal(cursorToken{
		Route: scope.Route, Product: scope.Product, Filters: scope.Filters, Sort: scope.Sort, AsOf: scope.AsOf,
		Title: position.Title, ID: position.ID, Time: position.Time, Price: position.Price,
	})
	encoded := base64.RawURLEncoding.EncodeToString(data)
	return &encoded
}

// DecodeCursor parses an opaque token and checks it against the expected
// scope. A token from a different route, product, filter set, or sort order
// returns catalog.ErrInvalidInput. The expected AsOf pins the evaluation time;
// a zero expected AsOf accepts the token time, so a continuation keeps the
// time from its first page. A legacy token without the new fields stays valid
// for an unchanged default query.
func DecodeCursor(value string, expected CursorScope) (CursorPosition, error) {
	var token cursorToken
	data, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil || json.Unmarshal(data, &token) != nil {
		return CursorPosition{}, catalog.ErrInvalidInput
	}
	if token.Route != expected.Route || token.Product != expected.Product {
		return CursorPosition{}, catalog.ErrInvalidInput
	}
	if token.Filters != expected.Filters || token.Sort != expected.Sort {
		return CursorPosition{}, catalog.ErrInvalidInput
	}
	if !expected.AsOf.IsZero() && !token.AsOf.Equal(expected.AsOf) {
		return CursorPosition{}, catalog.ErrInvalidInput
	}
	if !validCursorID(token.Route, token.ID, token.Time) || (needsTitle(token.Route) && token.Title == "") {
		return CursorPosition{}, catalog.ErrInvalidInput
	}
	return CursorPosition{Title: token.Title, ID: token.ID, Time: token.Time, Price: token.Price, AsOf: token.AsOf}, nil
}

// CanonicalFilters returns a stable representation of the query filters. It
// trims each value, drops empty values, sorts by key, and joins the pairs. An
// empty result means the default query.
func CanonicalFilters(values map[string]string) string {
	keys := make([]string, 0, len(values))
	for key, value := range values {
		if strings.TrimSpace(value) != "" {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	pairs := make([]string, 0, len(keys))
	for _, key := range keys {
		pairs = append(pairs, key+"="+strings.TrimSpace(values[key]))
	}
	return strings.Join(pairs, "&")
}

// NormalizeSort returns the canonical sort value for one request.
func NormalizeSort(value string) string {
	return strings.TrimSpace(strings.ToLower(value))
}

func needsTitle(route string) bool {
	switch route {
	case "products", "operator_products", "catalog_products", "catalog_stores":
		return true
	default:
		return false
	}
}

func validCursorID(route, id string, at time.Time) bool {
	switch route {
	case "products", "operator_products", "operator_offers":
		return objectIDValue.MatchString(id)
	case "operator_sources":
		return strings.TrimSpace(id) != ""
	case "history", "reviews":
		return !at.IsZero() && observationIDValue.MatchString(id)
	default:
		return strings.TrimSpace(id) != ""
	}
}

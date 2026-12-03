package handlers

import (
	"net/http"
	"regexp"
	"time"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/httpresponse"
)

var catalogErrorCodes = map[string]struct {
	status  int
	message string
}{
	"invalid_input":           {http.StatusBadRequest, "Correct the input"},
	"url_not_approved":        {http.StatusBadRequest, "Use an approved URL"},
	"discovery_not_approved":  {http.StatusBadRequest, "Use an approved discovery mode and entry URL"},
	"identity_mismatch":       {http.StatusBadRequest, "The identity does not match"},
	"product_not_found":       {http.StatusNotFound, "The product does not exist"},
	"offer_not_found":         {http.StatusNotFound, "The offer does not exist"},
	"collection_not_found":    {http.StatusNotFound, "The collection does not exist"},
	"review_not_found":        {http.StatusNotFound, "The review does not exist"},
	"review_conflict":         {http.StatusConflict, "The review already has a different final decision"},
	"duplicate_offer":         {http.StatusConflict, "The offer already exists"},
	"product_conflict":        {http.StatusConflict, "Product differs from the saved product"},
	"offer_limit_reached":     {http.StatusConflict, "The source has the maximum number of offers"},
	"link_conflict":           {http.StatusConflict, "The offer has a different link"},
	"link_required":           {http.StatusConflict, "Link the offer first"},
	"request_key_conflict":    {http.StatusConflict, "The request key belongs to another offer"},
	"source_paused":           {http.StatusConflict, "The source is paused"},
	"source_cooldown":         {http.StatusTooManyRequests, "Wait before a new request"},
	"source_busy":             {http.StatusTooManyRequests, "The source is busy"},
	"source_unreachable":      {http.StatusBadGateway, "The source is unavailable"},
	"source_data_invalid":     {http.StatusBadGateway, "The source data is invalid"},
	"temporarily_unavailable": {http.StatusServiceUnavailable, "The service is temporarily unavailable"},
}

var catalogFieldNames = map[string]bool{
	"title": true, "brand": true, "model": true, "gtin": true,
	"variant.description": true, "packaging.description": true, "packaging.unitCount": true,
	"sourceId": true, "url": true, "productId": true, "evidenceMethod": true,
	"evidenceReference": true, "observedGtin": true, "observedBrand": true, "observedModel": true,
	"observedVariant.description": true, "observedPackaging.description": true,
	"observedPackaging.unitCount": true, "limit": true, "cursor": true, "Idempotency-Key": true,
	"body": true,
}

var catalogFieldMessages = map[string]string{
	"required": "Enter a value", "type": "Use the correct value type",
	"format": "Use the correct format", "unit_count": "Enter a positive whole number",
	"empty_body": "Use an empty body",
}

var objectIDPattern = regexp.MustCompile(`^[0-9a-f]{24}$`)

type catalogErrorResponse struct {
	Code            string            `json:"code"`
	Message         string            `json:"message"`
	FieldErrors     map[string]string `json:"fieldErrors,omitempty"`
	ExistingOfferID string            `json:"existingOfferId,omitempty"`
	RetryAt         *time.Time        `json:"retryAt,omitempty"`
}

// writeCatalogError constructs messages from known codes and field issues.
func writeCatalogError(c *echo.Context, code string, fields map[string]string, existingOfferID string, retryAt *time.Time) error {
	definition, ok := catalogErrorCodes[code]
	if !ok {
		code = "temporarily_unavailable"
		definition = catalogErrorCodes[code]
	}
	response := catalogErrorResponse{Code: code, Message: definition.message}
	for field, issue := range fields {
		message, known := catalogFieldMessages[issue]
		if catalogFieldNames[field] && known {
			if response.FieldErrors == nil {
				response.FieldErrors = make(map[string]string)
			}
			response.FieldErrors[field] = message
		}
	}
	if code == "duplicate_offer" && objectIDPattern.MatchString(existingOfferID) {
		response.ExistingOfferID = existingOfferID
	}
	if (code == "source_cooldown" || code == "source_busy" || code == "source_paused") && retryAt != nil {
		utc := retryAt.UTC()
		response.RetryAt = &utc
	}
	c.Response().Header().Set("Cache-Control", "no-store")
	return &httpresponse.Error{Status: definition.status, Body: response}
}

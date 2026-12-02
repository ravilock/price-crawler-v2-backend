package services

import (
	"regexp"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
)

type CollectionResult = catalog.CollectionResult
type CollectionError = catalog.CollectionError
type sourceDocument = models.SourceRecord
type offerDocument = models.OfferRecord
type productDocument = models.ProductRecord
type offerLink = models.LinkRecord

var ErrInvalidInput = catalog.ErrInvalidInput
var ErrURLNotApproved = catalog.ErrURLNotApproved
var observationID = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func normalizeOfferURL(source sourceDocument, raw string) (string, error) {
	return catalog.NormalizeOfferURL(source, raw)
}

func normalizeText(value string) string { return catalog.NormalizeText(value) }
func validGTIN(value string) bool       { return catalog.ValidGTIN(value) }

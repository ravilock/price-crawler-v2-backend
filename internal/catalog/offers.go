package catalog

import (
	"errors"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
)

var (
	ErrIdentityMismatch = errors.New("identity mismatch")
	ErrOfferNotFound    = errors.New("offer not found")
	ErrLinkConflict     = errors.New("link conflict")
)

type LinkInput struct {
	ProductID         string    `json:"productId"`
	EvidenceMethod    string    `json:"evidenceMethod"`
	EvidenceReference string    `json:"evidenceReference"`
	ObservedGTIN      string    `json:"observedGtin"`
	ObservedBrand     string    `json:"observedBrand"`
	ObservedModel     string    `json:"observedModel"`
	ObservedVariant   Variant   `json:"observedVariant"`
	ObservedPackaging Packaging `json:"observedPackaging"`
}

type LinkRecord = models.LinkRecord

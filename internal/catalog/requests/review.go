package requests

import (
	"strings"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
)

// ReviewDecision is the typed input for one manual identity or anomaly
// decision. It validates the decision value and converts to a service input.
type ReviewDecision struct {
	Decision          string            `json:"decision" validate:"required,oneof=approve reject"`
	Reason            string            `json:"reason" validate:"required"`
	ProductID         string            `json:"productId"`
	EvidenceMethod    string            `json:"evidenceMethod"`
	EvidenceReference string            `json:"evidenceReference"`
	ObservedGTIN      string            `json:"observedGtin"`
	ObservedBrand     string            `json:"observedBrand"`
	ObservedModel     string            `json:"observedModel"`
	ObservedVariant   catalog.Variant   `json:"observedVariant"`
	ObservedPackaging catalog.Packaging `json:"observedPackaging"`
}

// Input converts the request to the service input.
func (r ReviewDecision) Input() catalog.ReviewDecisionInput {
	return catalog.ReviewDecisionInput{
		Decision: r.Decision, Reason: r.Reason, ProductID: r.ProductID,
		EvidenceMethod: r.EvidenceMethod, EvidenceReference: r.EvidenceReference,
		ObservedGTIN: r.ObservedGTIN, ObservedBrand: r.ObservedBrand, ObservedModel: r.ObservedModel,
		ObservedVariant: r.ObservedVariant, ObservedPackaging: r.ObservedPackaging,
	}
}

// BindReviewDecision reads and validates one decision body.
func BindReviewDecision(c *echo.Context) (catalog.ReviewDecisionInput, error) {
	var request ReviewDecision
	if err := BindBody(c, &request); err != nil {
		return catalog.ReviewDecisionInput{}, err
	}
	return request.Input(), nil
}

// ReviewFilter is the typed input for the review list query.
type ReviewFilter struct {
	Kind   string `query:"kind" validate:"omitempty,oneof=identity anomaly"`
	Status string `query:"status" validate:"omitempty,oneof=pending approved rejected"`
	Domain string `query:"domain" validate:"omitempty"`
}

// BindReviewFilter reads and validates the optional kind, status, and domain
// filters.
func BindReviewFilter(c *echo.Context) (string, string, string, error) {
	values := c.QueryParams()
	if len(values["kind"]) > 1 || len(values["status"]) > 1 || len(values["domain"]) > 1 {
		return "", "", "", catalog.ErrInvalidInput
	}
	var filter ReviewFilter
	if err := echo.BindQueryParams(c, &filter); err != nil {
		return "", "", "", catalog.ErrInvalidInput
	}
	if err := c.Validate(&filter); err != nil {
		return "", "", "", catalog.ErrInvalidInput
	}
	return filter.Kind, filter.Status, strings.ToLower(strings.TrimSpace(filter.Domain)), nil
}

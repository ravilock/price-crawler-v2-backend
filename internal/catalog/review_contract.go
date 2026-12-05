package catalog

import (
	"errors"
	"time"
)

const (
	ReviewKindIdentity = "identity"
	ReviewKindAnomaly  = "anomaly"

	ReviewStatusPending  = "pending"
	ReviewStatusApproved = "approved"
	ReviewStatusRejected = "rejected"

	ReviewDecisionApprove = "approve"
	ReviewDecisionReject  = "reject"
)

// ErrReviewConflict reports a second, different final review decision.
var ErrReviewConflict = errors.New("review already has a different final decision")

// Review is the safe operational view of one identity or anomaly review.
type Review struct {
	ID                 string              `json:"id"`
	Kind               string              `json:"kind"`
	OfferID            string              `json:"offerId"`
	OfferURL           string              `json:"offerUrl,omitempty"`
	StoreName          string              `json:"storeName,omitempty"`
	ObservedTitle      string              `json:"observedTitle,omitempty"`
	Status             string              `json:"status"`
	Reason             string              `json:"reason"`
	ProductID          string              `json:"productId,omitempty"`
	ObservationID      string              `json:"observationId,omitempty"`
	CollectedAt        *time.Time          `json:"collectedAt,omitempty"`
	DecidedAt          *time.Time          `json:"decidedAt,omitempty"`
	PublicationEffect  string              `json:"publicationEffect,omitempty"`
	ObservationPreview *ObservationPreview `json:"observationPreview,omitempty"`
}

// ObservationPreview is the bounded saved observation summary for a review
// detail. It never includes actor identifiers, raw evidence, or credentials.
// A missing section is omitted.
type ObservationPreview struct {
	Identity     *ObservationIdentity `json:"identity,omitempty"`
	CollectedAt  *time.Time           `json:"collectedAt,omitempty"`
	Availability string               `json:"availability,omitempty"`
	Price        *Price               `json:"price,omitempty"`
}

// ObservationIdentity is the saved identity evidence a review preview shows.
// A missing variant or package is omitted.
type ObservationIdentity struct {
	Title     string     `json:"title,omitempty"`
	GTIN      string     `json:"gtin,omitempty"`
	Brand     string     `json:"brand,omitempty"`
	Model     string     `json:"model,omitempty"`
	Variant   *Variant   `json:"variant,omitempty"`
	Packaging *Packaging `json:"packaging,omitempty"`
}

// ReviewPage is one page of private reviews.
type ReviewPage struct {
	Items      []Review `json:"items"`
	NextCursor *string  `json:"nextCursor"`
}

// ReviewDecisionInput is one manual identity or anomaly decision. An identity
// approval also supplies the identity evidence.
type ReviewDecisionInput struct {
	Decision          string    `json:"decision" validate:"required"`
	Reason            string    `json:"reason" validate:"required"`
	ProductID         string    `json:"productId,omitempty"`
	EvidenceMethod    string    `json:"evidenceMethod,omitempty"`
	EvidenceReference string    `json:"evidenceReference,omitempty"`
	ObservedGTIN      string    `json:"observedGtin,omitempty"`
	ObservedBrand     string    `json:"observedBrand,omitempty"`
	ObservedModel     string    `json:"observedModel,omitempty"`
	ObservedVariant   Variant   `json:"observedVariant,omitempty"`
	ObservedPackaging Packaging `json:"observedPackaging,omitempty"`
}

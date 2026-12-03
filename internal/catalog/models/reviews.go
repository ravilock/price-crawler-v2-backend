package models

import (
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	ReviewKindIdentity = "identity"
	ReviewKindAnomaly  = "anomaly"

	ReviewStatusPending  = "pending"
	ReviewStatusApproved = "approved"
	ReviewStatusRejected = "rejected"

	PublicationEffectCurrent     = "current"
	PublicationEffectHistoryOnly = "history_only"
	PublicationEffectNone        = "none"

	PublicationDecisionPublished = "published"
	PublicationDecisionHeld      = "held"
)

// ObservedIdentity holds the identity facts one decision supplies for an
// identity review. Variant and package use the exact observed values.
type ObservedIdentity struct {
	GTIN      string `bson:"gtin,omitempty"`
	Brand     string `bson:"brand,omitempty"`
	Model     string `bson:"model,omitempty"`
	Variant   string `bson:"variant,omitempty"`
	Packaging string `bson:"packaging,omitempty"`
	UnitCount int32  `bson:"unit_count,omitempty"`
}

// ReviewRecord is one identity or anomaly review. A pending review holds the
// saved observation. A final manual decision updates the same record once.
type ReviewRecord struct {
	ID                string            `bson:"_id"`
	Kind              string            `bson:"kind"`
	OfferID           bson.ObjectID     `bson:"offer_id"`
	ObservationID     string            `bson:"observation_id"`
	ProductID         *bson.ObjectID    `bson:"product_id,omitempty"`
	Status            string            `bson:"status"`
	Reason            string            `bson:"reason"`
	Actor             string            `bson:"actor,omitempty"`
	CollectedAt       time.Time         `bson:"collected_at,omitempty"`
	CreatedAt         time.Time         `bson:"created_at"`
	DecidedAt         time.Time         `bson:"decided_at,omitempty"`
	EvidenceMethod    string            `bson:"evidence_method,omitempty"`
	EvidenceReference string            `bson:"evidence_reference,omitempty"`
	Observed          *ObservedIdentity `bson:"observed,omitempty"`
	PublicationEffect string            `bson:"publication_effect,omitempty"`
	// Pending keeps the exact state the decision changed. The audit uses it,
	// so a repaired audit still shows the original before values.
	Pending *PendingReview `bson:"pending,omitempty"`
}

// PendingReview is the immutable snapshot of a review at creation.
type PendingReview struct {
	Reason      string         `bson:"reason"`
	ProductID   *bson.ObjectID `bson:"product_id,omitempty"`
	CollectedAt time.Time      `bson:"collected_at,omitempty"`
}

// ReviewAuditRecord keeps the actor, action, entity, time, and before and
// after values for one final review decision. It outlives raw evidence.
type ReviewAuditRecord struct {
	ID     string        `bson:"_id"`
	Actor  string        `bson:"actor"`
	Action string        `bson:"action"`
	Entity ReviewEntity  `bson:"entity"`
	Time   time.Time     `bson:"time"`
	Before *ReviewRecord `bson:"before"`
	After  ReviewRecord  `bson:"after"`
}

// ReviewEntity identifies the record a review audit entry changed.
type ReviewEntity struct {
	Type string `bson:"type"`
	ID   string `bson:"id"`
}

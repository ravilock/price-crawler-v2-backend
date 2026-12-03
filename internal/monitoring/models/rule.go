package models

import (
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

type RuleType string

const (
	RuleTypeTargetPrice RuleType = "target_price"
	RuleTypeAnyDrop     RuleType = "any_drop"
)

type Rule struct {
	ID                  bson.ObjectID        `bson:"_id"`
	MonitoringID        bson.ObjectID        `bson:"monitoring_id"`
	OwnerID             bson.ObjectID        `bson:"owner_id"`
	ProductID           bson.ObjectID        `bson:"product_id"`
	Type                RuleType             `bson:"type"`
	TargetPriceCents    *int64               `bson:"target_price_cents,omitempty"`
	Armed               bool                 `bson:"armed"`
	MonitoringActive    bool                 `bson:"monitoring_active"`
	LifecycleVersion    int64                `bson:"lifecycle_version"`
	InitialEvalPending  bool                 `bson:"initial_eval_pending"`
	DeletedAt           *time.Time           `bson:"deleted_at,omitempty"`
	LastEffectiveAt     *time.Time           `bson:"last_effective_at,omitempty"`
	LastCollectedAt     *time.Time           `bson:"last_collected_at,omitempty"`
	LastEventID         string               `bson:"last_event_id,omitempty"`
	ReferencePriceCents *int64               `bson:"reference_price_cents,omitempty"`
	ReferenceAt         *time.Time           `bson:"reference_at,omitempty"`
	EligibleUntil       *time.Time           `bson:"eligible_until,omitempty"`
	LastNotifiedAt      *time.Time           `bson:"last_notified_at,omitempty"`
	PendingNotification *PendingNotification `bson:"pending_notification,omitempty"`
	PendingAudits       []PendingAudit       `bson:"pending_audits,omitempty"`
	PeriodStartedAt     time.Time            `bson:"period_started_at"`
	CreatedAt           time.Time            `bson:"created_at"`
	UpdatedAt           time.Time            `bson:"updated_at"`
}

// PendingAudit is one audit change saved on the entity that owns it. A
// recovery pass flushes it to monitoring_audit by unique event_key.
type PendingAudit struct {
	EventKey   string        `bson:"event_key"`
	Action     string        `bson:"action"`
	ActorID    bson.ObjectID `bson:"actor_id"`
	EntityID   bson.ObjectID `bson:"entity_id"`
	EntityType string        `bson:"entity_type"`
	Time       time.Time     `bson:"time"`
	Before     *bson.M       `bson:"before,omitempty"`
	After      bson.M        `bson:"after,omitempty"`
}

type PendingNotification struct {
	EventKey               string          `bson:"event_key"`
	NotificationID         bson.ObjectID   `bson:"notification_id"`
	StagedLifecycleVersion int64           `bson:"staged_lifecycle_version"`
	RuleCommitted          bool            `bson:"rule_committed"`
	ObservationID          string          `bson:"observation_id,omitempty"`
	OccurredAt             time.Time       `bson:"occurred_at"`
	BestPriceCents         int64           `bson:"best_price_cents"`
	TargetPriceCents       *int64          `bson:"target_price_cents,omitempty"`
	PreviousPriceCents     *int64          `bson:"previous_price_cents,omitempty"`
	CauseOfferID           bson.ObjectID   `bson:"cause_offer_id"`
	TiedOfferIDs           []bson.ObjectID `bson:"tied_offer_ids"`
}

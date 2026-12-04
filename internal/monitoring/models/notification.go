package models

import (
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

type NotificationStatus string

const (
	NotificationStatusStaging NotificationStatus = "staging"
	NotificationStatusVisible NotificationStatus = "visible"
)

type Notification struct {
	ID                 bson.ObjectID      `bson:"_id"`
	RuleID             bson.ObjectID      `bson:"rule_id"`
	MonitoringID       bson.ObjectID      `bson:"monitoring_id"`
	OwnerID            bson.ObjectID      `bson:"owner_id"`
	ProductID          bson.ObjectID      `bson:"product_id"`
	RuleType           RuleType           `bson:"rule_type"`
	EventKey           string             `bson:"event_key"`
	ObservationID      string             `bson:"observation_id,omitempty"`
	Status             NotificationStatus `bson:"status"`
	CauseOfferID       bson.ObjectID      `bson:"cause_offer_id"`
	TiedOfferIDs       []bson.ObjectID    `bson:"tied_offer_ids"`
	BestPriceCents     int64              `bson:"best_price_cents"`
	TargetPriceCents   *int64             `bson:"target_price_cents,omitempty"`
	PreviousPriceCents *int64             `bson:"previous_price_cents,omitempty"`
	OccurredAt         time.Time          `bson:"occurred_at"`
	ReadAt             *time.Time         `bson:"read_at,omitempty"`
	CreatedAt          time.Time          `bson:"created_at"`
	// ProductTitle and StoreName are response-only labels. The service resolves
	// them after the owner and visibility filters, so they are not stored on the
	// notification document.
	ProductTitle string `bson:"-"`
	StoreName    string `bson:"-"`
}

// NotificationFilter is one notification list request. Cursor is the opaque
// value returned as NextCursor by the previous page.
type NotificationFilter struct {
	UnreadOnly bool
	Cursor     string
	Limit      int
}

// NotificationPage is one page of owner notifications ordered by event time
// then notification ID, both descending. NextCursor is nil on the last page.
type NotificationPage struct {
	Items      []Notification
	NextCursor *string
}

type PublicationEventStatus string

const (
	PublicationEventStatusPending    PublicationEventStatus = "pending"
	PublicationEventStatusProcessing PublicationEventStatus = "processing"
	PublicationEventStatusCompleted  PublicationEventStatus = "completed"
)

type PublicationDispatchState string

const (
	PublicationDispatchPending  PublicationDispatchState = "pending"
	PublicationDispatchClaiming PublicationDispatchState = "claiming"
	PublicationDispatchSent     PublicationDispatchState = "sent"
)

type PublicationEvent struct {
	ID                     string                   `bson:"_id"`
	OfferID                bson.ObjectID            `bson:"offer_id"`
	ProductID              bson.ObjectID            `bson:"product_id"`
	CollectedAt            time.Time                `bson:"collected_at"`
	VisibleAt              time.Time                `bson:"visible_at"`
	EffectiveAt            time.Time                `bson:"effective_at"`
	Status                 PublicationEventStatus   `bson:"status"`
	DispatchState          PublicationDispatchState `bson:"dispatch_state"`
	DispatchClaimToken     string                   `bson:"dispatch_claim_token,omitempty"`
	DispatchLeaseExpiresAt *time.Time               `bson:"dispatch_lease_expires_at,omitempty"`
	ClaimToken             string                   `bson:"claim_token,omitempty"`
	LeaseExpiresAt         *time.Time               `bson:"lease_expires_at,omitempty"`
	CreatedAt              time.Time                `bson:"created_at"`
	UpdatedAt              time.Time                `bson:"updated_at"`
	CompletedAt            *time.Time               `bson:"completed_at,omitempty"`
}

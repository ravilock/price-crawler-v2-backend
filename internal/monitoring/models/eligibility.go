package models

import (
	"sort"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// EventPoint identifies one point in the ordered publication stream.
// EffectiveAt is the later of collection time and publication or approval time.
type EventPoint struct {
	EffectiveAt   time.Time
	CollectedAt   time.Time
	ObservationID string
	OfferID       bson.ObjectID
}

// PriceOption is one eligible offer in the point-in-time price set S(E).
type PriceOption struct {
	OfferID       bson.ObjectID
	ObservationID string
	CollectedAt   time.Time
	PriceCents    int64
}

// PriceSet is the usable price state for one product at one event time.
// TiedOfferIDs holds the lowest offers in ascending order.
type PriceSet struct {
	Options        []PriceOption
	BestPriceCents int64
	TiedOfferIDs   []bson.ObjectID
	EligibleUntil  time.Time
}

func (s PriceSet) Empty() bool {
	return len(s.Options) == 0
}

// BuildPriceSet computes the best price, tied offers, and product-level
// eligibility end from the eligible offers. Tied offer IDs sort ascending.
func BuildPriceSet(options []PriceOption) PriceSet {
	set := PriceSet{Options: options}
	if len(options) == 0 {
		return set
	}
	set.BestPriceCents = options[0].PriceCents
	set.EligibleUntil = options[0].CollectedAt.Add(24 * time.Hour)
	for _, option := range options[1:] {
		if option.PriceCents < set.BestPriceCents {
			set.BestPriceCents = option.PriceCents
		}
		until := option.CollectedAt.Add(24 * time.Hour)
		if until.After(set.EligibleUntil) {
			set.EligibleUntil = until
		}
	}
	for _, option := range options {
		if option.PriceCents == set.BestPriceCents {
			set.TiedOfferIDs = append(set.TiedOfferIDs, option.OfferID)
		}
	}
	sort.Slice(set.TiedOfferIDs, func(i, j int) bool {
		return set.TiedOfferIDs[i].Hex() < set.TiedOfferIDs[j].Hex()
	})
	return set
}

// RuleEvaluation is the complete next rule state after one event. Delivery
// stores the cursor and the optional notification draft in one rule update.
type RuleEvaluation struct {
	Armed               bool
	ReferencePriceCents *int64
	ReferenceAt         *time.Time
	EligibleUntil       *time.Time
	LastNotifiedAt      *time.Time
	InitialEvalPending  bool
	LastEffectiveAt     time.Time
	LastCollectedAt     time.Time
	LastEventID         string
	Notification        *NotificationDraft
}

// NotificationDraft carries the facts recovery needs to recreate a staging
// notification from the rule.
type NotificationDraft struct {
	EventKey           string
	OccurredAt         time.Time
	BestPriceCents     int64
	TargetPriceCents   *int64
	PreviousPriceCents *int64
	CauseOfferID       bson.ObjectID
	TiedOfferIDs       []bson.ObjectID
	ObservationID      string
}

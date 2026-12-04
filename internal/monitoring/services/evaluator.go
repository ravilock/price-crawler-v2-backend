package services

import (
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// Clock supplies the evaluation time. Tests use a controlled clock.
type Clock interface {
	Now() time.Time
}

// SystemClock returns the current UTC time truncated to milliseconds.
type SystemClock struct{}

func (SystemClock) Now() time.Time {
	return time.Now().UTC().Truncate(time.Millisecond)
}

const anyDropCooldown = 6 * time.Hour

// EventObservationExpired reports whether the triggering observation already
// passed the strict 24-hour window at its effective time. Such an observation
// must not start an evaluation (FR-004).
func EventObservationExpired(point models.EventPoint) bool {
	return !point.EffectiveAt.Before(point.CollectedAt.Add(24 * time.Hour))
}

// Evaluator applies one ordered event to one rule without persistence.
type Evaluator struct {
	clock Clock
}

func NewEvaluator(clock Clock) *Evaluator {
	if clock == nil {
		clock = SystemClock{}
	}
	return &Evaluator{clock: clock}
}

// Now returns the evaluator clock value.
func (e *Evaluator) Now() time.Time {
	return e.clock.Now()
}

// EventIsNewer reports whether the event tuple follows the saved rule cursor.
func EventIsNewer(rule models.Rule, point models.EventPoint) bool {
	if rule.LastEffectiveAt == nil {
		return true
	}
	if point.EffectiveAt.After(*rule.LastEffectiveAt) {
		return true
	}
	if point.EffectiveAt.Before(*rule.LastEffectiveAt) {
		return false
	}
	if rule.LastCollectedAt == nil || point.CollectedAt.After(*rule.LastCollectedAt) {
		return true
	}
	if point.CollectedAt.Before(*rule.LastCollectedAt) {
		return false
	}
	return point.ObservationID > rule.LastEventID
}

// EventAtOrAfterPeriodStart enforces the evaluation period boundary.
func EventAtOrAfterPeriodStart(rule models.Rule, point models.EventPoint) bool {
	return !point.EffectiveAt.Before(rule.PeriodStartedAt)
}

// Evaluate applies one event to one rule. eventKey identifies the durable
// notification key. triggerOfferID is the offer that caused a publication.
func (e *Evaluator) Evaluate(rule models.Rule, point models.EventPoint, set models.PriceSet, eventKey string, triggerOfferID bson.ObjectID) models.RuleEvaluation {
	result := models.RuleEvaluation{
		Armed: rule.Armed, ReferencePriceCents: rule.ReferencePriceCents,
		ReferenceAt: rule.ReferenceAt, EligibleUntil: rule.EligibleUntil,
		LastNotifiedAt: rule.LastNotifiedAt, InitialEvalPending: false,
		LastEffectiveAt: point.EffectiveAt, LastCollectedAt: point.CollectedAt,
		LastEventID: point.ObservationID,
	}
	if rule.Type == models.RuleTypeTargetPrice {
		e.evaluateTarget(rule, point, set, eventKey, triggerOfferID, &result)
		return result
	}
	e.evaluateAnyDrop(rule, point, set, eventKey, &result)
	return result
}

func (e *Evaluator) evaluateTarget(rule models.Rule, point models.EventPoint, set models.PriceSet, eventKey string, trigger bson.ObjectID, result *models.RuleEvaluation) {
	if set.Empty() || rule.TargetPriceCents == nil {
		return
	}
	if set.BestPriceCents > *rule.TargetPriceCents {
		result.Armed = true
		return
	}
	if !rule.Armed {
		return
	}
	result.Armed = false
	target := *rule.TargetPriceCents
	result.Notification = notificationDraft(eventKey, point, set, trigger, &target, nil)
}

func (e *Evaluator) evaluateAnyDrop(rule models.Rule, point models.EventPoint, set models.PriceSet, eventKey string, result *models.RuleEvaluation) {
	if set.Empty() {
		result.ReferencePriceCents = nil
		result.ReferenceAt = nil
		result.EligibleUntil = nil
		return
	}
	nextEligibleUntil := set.EligibleUntil
	continuous := rule.EligibleUntil != nil && point.EffectiveAt.Before(*rule.EligibleUntil)
	if !continuous || rule.ReferencePriceCents == nil {
		reference := set.BestPriceCents
		at := point.EffectiveAt
		until := nextEligibleUntil
		result.ReferencePriceCents = &reference
		result.ReferenceAt = &at
		result.EligibleUntil = &until
		return
	}
	if set.BestPriceCents < *rule.ReferencePriceCents {
		outsideCooldown := rule.LastNotifiedAt == nil || !point.EffectiveAt.Before(rule.LastNotifiedAt.Add(anyDropCooldown))
		if outsideCooldown {
			at := point.EffectiveAt
			previous := *rule.ReferencePriceCents
			result.LastNotifiedAt = &at
			result.Notification = notificationDraft(eventKey, point, set, point.OfferID, nil, &previous)
		}
	}
	reference := set.BestPriceCents
	at := point.EffectiveAt
	until := nextEligibleUntil
	result.ReferencePriceCents = &reference
	result.ReferenceAt = &at
	result.EligibleUntil = &until
}

func notificationDraft(eventKey string, point models.EventPoint, set models.PriceSet, cause bson.ObjectID, target, previous *int64) *models.NotificationDraft {
	tied := append([]bson.ObjectID(nil), set.TiedOfferIDs...)
	return &models.NotificationDraft{
		EventKey: eventKey, OccurredAt: point.EffectiveAt, BestPriceCents: set.BestPriceCents,
		TargetPriceCents: target, PreviousPriceCents: previous,
		CauseOfferID: pickCauseOffer(tied, cause), TiedOfferIDs: tied,
		ObservationID: point.ObservationID,
	}
}

// pickCauseOffer uses the publication trigger or the first tied offer at creation.
func pickCauseOffer(tied []bson.ObjectID, trigger bson.ObjectID) bson.ObjectID {
	if !trigger.IsZero() {
		return trigger
	}
	if len(tied) == 0 {
		return bson.NilObjectID
	}
	return tied[0]
}

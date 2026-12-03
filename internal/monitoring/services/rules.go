package services

import (
	"context"
	"errors"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// ruleStore is the durable rule and monitoring data the rule service owns.
type ruleStore interface {
	Get(context.Context, bson.ObjectID, bson.ObjectID) (models.Record, error)
	ListRules(context.Context, bson.ObjectID, bson.ObjectID) ([]models.Rule, error)
	GetRule(context.Context, bson.ObjectID, bson.ObjectID, bson.ObjectID) (models.Rule, error)
	InsertRule(context.Context, models.Rule) error
	DeleteRule(context.Context, bson.ObjectID, bson.ObjectID, bson.ObjectID, time.Time) (models.Rule, error)
	FlushRulePendingAudits(context.Context, bson.ObjectID) error
	SyncRuleLifecycle(context.Context, bson.ObjectID, bool, int64, *time.Time, time.Time) error
	EligiblePrices(context.Context, bson.ObjectID, models.EventPoint) (models.PriceSet, error)
}

// RuleInput is one validated immutable rule request.
type RuleInput struct {
	Type             models.RuleType
	TargetPriceCents *int64
}

// RuleService creates, lists, reads, and deletes immutable alert rules.
type RuleService struct {
	store     ruleStore
	evaluator *Evaluator
	delivery  *DeliveryChannel
	clock     Clock
}

func NewRuleService(store ruleStore, evaluator *Evaluator, delivery *DeliveryChannel) *RuleService {
	if evaluator == nil {
		evaluator = NewEvaluator(SystemClock{})
	}
	return &RuleService{store: store, evaluator: evaluator, delivery: delivery, clock: evaluator}
}

// SetClock replaces the rule service clock in tests.
func (s *RuleService) SetClock(clock Clock) {
	if clock != nil {
		s.clock = clock
	}
}

// List returns the owner rules of one monitoring.
func (s *RuleService) List(ctx context.Context, owner, monitoringID bson.ObjectID) ([]models.Rule, error) {
	if _, err := s.store.Get(ctx, owner, monitoringID); err != nil {
		return nil, err
	}
	return s.store.ListRules(ctx, owner, monitoringID)
}

// Get returns one live owner rule.
func (s *RuleService) Get(ctx context.Context, owner, monitoringID, ruleID bson.ObjectID) (models.Rule, error) {
	if _, err := s.store.Get(ctx, owner, monitoringID); err != nil {
		return models.Rule{}, err
	}
	return s.store.GetRule(ctx, owner, monitoringID, ruleID)
}

// Create saves an immutable rule, flushes its audit, and evaluates it once for
// an active monitoring. An inactive monitoring waits for reactivation.
func (s *RuleService) Create(ctx context.Context, owner, monitoringID bson.ObjectID, input RuleInput) (models.Rule, error) {
	if err := validateRuleInput(input); err != nil {
		return models.Rule{}, err
	}
	monitoringRecord, err := s.store.Get(ctx, owner, monitoringID)
	if err != nil {
		return models.Rule{}, err
	}
	now := s.clock.Now()
	ruleID := bson.NewObjectID()
	rule := models.Rule{
		ID: ruleID, MonitoringID: monitoringID, OwnerID: owner, ProductID: monitoringRecord.ProductID,
		Type: input.Type, TargetPriceCents: input.TargetPriceCents, Armed: true,
		MonitoringActive: monitoringRecord.Active, LifecycleVersion: monitoringRecord.LifecycleVersion,
		InitialEvalPending: monitoringRecord.Active, PeriodStartedAt: now,
		CreatedAt: now, UpdatedAt: now,
		PendingAudits: []models.PendingAudit{ruleCreateAudit(ruleID, owner, monitoringID, monitoringRecord.ProductID, input, now)},
	}
	if err := s.store.InsertRule(ctx, rule); err != nil {
		return models.Rule{}, err
	}
	if err := s.healCreation(ctx, &rule, owner, monitoringID, now); err != nil {
		return models.Rule{}, err
	}
	if err := s.store.FlushRulePendingAudits(ctx, ruleID); err != nil {
		return models.Rule{}, err
	}
	if rule.InitialEvalPending {
		if err := s.evaluateCreation(ctx, rule); err != nil && !errors.Is(err, monitoring.ErrConflict) {
			return models.Rule{}, err
		}
	}
	saved, err := s.store.GetRule(ctx, owner, monitoringID, ruleID)
	if errors.Is(err, monitoring.ErrNotFound) {
		return models.Rule{}, err
	}
	if err != nil {
		return models.Rule{}, err
	}
	return saved, nil
}

// Delete stops one live rule and flushes its deletion audit.
func (s *RuleService) Delete(ctx context.Context, owner, monitoringID, ruleID bson.ObjectID) error {
	now := s.clock.Now()
	if _, err := s.store.DeleteRule(ctx, owner, monitoringID, ruleID, now); err != nil {
		return err
	}
	return s.store.FlushRulePendingAudits(ctx, ruleID)
}

// healCreation re-reads the monitoring after insert. A newer lifecycle state
// wins; a deleted monitoring stops the new rule.
func (s *RuleService) healCreation(ctx context.Context, rule *models.Rule, owner, monitoringID bson.ObjectID, now time.Time) error {
	current, err := s.store.Get(ctx, owner, monitoringID)
	if errors.Is(err, monitoring.ErrNotFound) {
		if _, deleteErr := s.store.DeleteRule(ctx, owner, monitoringID, rule.ID, now); deleteErr != nil && !errors.Is(deleteErr, monitoring.ErrNotFound) {
			return deleteErr
		}
		_ = s.store.FlushRulePendingAudits(ctx, rule.ID)
		return monitoring.ErrNotFound
	}
	if err != nil {
		return err
	}
	if current.LifecycleVersion != rule.LifecycleVersion || current.Active != rule.MonitoringActive {
		if err := s.store.SyncRuleLifecycle(ctx, rule.ID, current.Active, current.LifecycleVersion, current.PeriodStartedAt, now); err != nil {
			return err
		}
		rule.MonitoringActive = current.Active
		rule.LifecycleVersion = current.LifecycleVersion
		// The rule period must never start before the rule existed (FR-020). A
		// reactivation at or after created_at means the rule entered a new period
		// and waits for the first valid price. A reactivation strictly before
		// created_at leaves the new rule in an ongoing period, so it evaluates
		// immediately at created_at.
		reactivatedAfterCreation := current.PeriodStartedAt != nil && !current.PeriodStartedAt.Before(rule.CreatedAt)
		if reactivatedAfterCreation {
			rule.PeriodStartedAt = current.PeriodStartedAt.UTC()
		} else {
			rule.PeriodStartedAt = rule.CreatedAt
		}
		rule.InitialEvalPending = current.Active && !reactivatedAfterCreation
		rule.Armed = true
		rule.ReferencePriceCents = nil
		rule.ReferenceAt = nil
		rule.EligibleUntil = nil
		rule.LastNotifiedAt = nil
		rule.LastEffectiveAt = nil
		rule.LastCollectedAt = nil
		rule.LastEventID = ""
	}
	return nil
}

func (s *RuleService) evaluateCreation(ctx context.Context, rule models.Rule) error {
	point := models.EventPoint{EffectiveAt: rule.CreatedAt, CollectedAt: rule.CreatedAt}
	set, err := s.store.EligiblePrices(ctx, rule.ProductID, point)
	if err != nil {
		return err
	}
	evaluation := s.evaluator.Evaluate(rule, point, set, RuleCreateEventKey(rule.ID), bson.NilObjectID)
	return s.delivery.Deliver(ctx, rule, point, evaluation)
}

// RuleCreateEventKey is the stable notification and audit key of one rule
// creation evaluation.
func RuleCreateEventKey(ruleID bson.ObjectID) string {
	return "rule_create:" + ruleID.Hex()
}

func validateRuleInput(input RuleInput) error {
	switch input.Type {
	case models.RuleTypeTargetPrice:
		if input.TargetPriceCents == nil || *input.TargetPriceCents <= 0 {
			return monitoring.ErrInvalidInput
		}
	case models.RuleTypeAnyDrop:
		if input.TargetPriceCents != nil {
			return monitoring.ErrInvalidInput
		}
	default:
		return monitoring.ErrInvalidInput
	}
	return nil
}

func ruleCreateAudit(ruleID, owner, monitoringID, product bson.ObjectID, input RuleInput, now time.Time) models.PendingAudit {
	after := bson.M{"type": input.Type, "monitoring_id": monitoringID, "product_id": product}
	if input.TargetPriceCents != nil {
		after["target_price_cents"] = *input.TargetPriceCents
	}
	return models.PendingAudit{
		EventKey: RuleCreateEventKey(ruleID), Action: models.AuditActionRuleCreate,
		ActorID: owner, EntityID: ruleID, EntityType: models.AuditEntityAlertRule,
		Time: now, After: after,
	}
}

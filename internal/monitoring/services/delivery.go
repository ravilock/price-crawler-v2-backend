package services

import (
	"context"
	"errors"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// deliveryStore is the durable fence and notification storage for one alert.
type deliveryStore interface {
	ApplyRuleEvaluation(context.Context, models.Rule, models.RuleEvaluation) (bool, error)
	StageRuleNotification(context.Context, models.Rule, models.RuleEvaluation, models.PendingNotification) (bool, error)
	UpsertNotification(context.Context, models.Notification) (models.Notification, error)
	MonitoringByID(context.Context, bson.ObjectID) (models.Record, error)
	MarkRuleCommitted(context.Context, bson.ObjectID, string) (bool, error)
	AddCommittedNotification(context.Context, bson.ObjectID, int64, bson.ObjectID) (bool, error)
	MakeNotificationVisible(context.Context, bson.ObjectID) (models.Notification, error)
	RemoveCommittedNotification(context.Context, bson.ObjectID, bson.ObjectID) error
	ClearPendingNotification(context.Context, bson.ObjectID, string, bson.ObjectID) error
	RemoveStagingNotification(context.Context, bson.ObjectID, bson.ObjectID, string) error
	RepairRuleLifecycle(context.Context, bson.ObjectID, bson.ObjectID, string, bool, int64, *time.Time, time.Time) error
}

// DeliveryChannel commits one rule result and makes its notification visible.
type DeliveryChannel struct {
	store deliveryStore
	clock Clock
}

func NewDeliveryChannel(store deliveryStore) *DeliveryChannel {
	return &DeliveryChannel{store: store, clock: SystemClock{}}
}

// SetClock replaces the delivery clock in tests.
func (d *DeliveryChannel) SetClock(clock Clock) {
	if clock != nil {
		d.clock = clock
	}
}

// Deliver stores one evaluation. A notification uses the rule and monitoring
// commit fences; a visible record or saved commit ID proves completion.
func (d *DeliveryChannel) Deliver(ctx context.Context, rule models.Rule, point models.EventPoint, evaluation models.RuleEvaluation) error {
	if evaluation.Notification == nil {
		matched, err := d.store.ApplyRuleEvaluation(ctx, rule, evaluation)
		if err != nil {
			return err
		}
		if !matched {
			return monitoring.ErrConflict
		}
		return nil
	}
	now := d.clock.Now()
	notificationID := bson.NewObjectID()
	pending := pendingNotification(notificationID, rule, evaluation.Notification)
	matched, err := d.store.StageRuleNotification(ctx, rule, evaluation, pending)
	if err != nil {
		return err
	}
	if !matched {
		return monitoring.ErrConflict
	}

	notification := notificationRecord(notificationID, rule, evaluation.Notification, now)
	saved, err := d.store.UpsertNotification(ctx, notification)
	if err != nil {
		return err
	}
	if saved.Status == models.NotificationStatusVisible {
		return d.cleanupVisible(ctx, rule, saved.ID, pending.EventKey)
	}
	monitoringRecord, err := d.store.MonitoringByID(ctx, rule.MonitoringID)
	if err != nil {
		return err
	}
	if hasCommitProof(monitoringRecord, saved.ID) {
		return d.makeVisibleAndCleanup(ctx, rule, saved.ID, pending.EventKey)
	}

	committed, err := d.store.MarkRuleCommitted(ctx, rule.ID, pending.EventKey)
	if err != nil {
		return err
	}
	if !committed {
		// Rule deletion won. Remove only the uncommitted staging record.
		_ = d.store.RemoveStagingNotification(ctx, saved.ID, rule.ID, pending.EventKey)
		_ = d.store.ClearPendingNotification(ctx, rule.ID, pending.EventKey, saved.ID)
		return nil
	}

	added, err := d.store.AddCommittedNotification(ctx, rule.MonitoringID, rule.LifecycleVersion, saved.ID)
	if err != nil {
		// Keep the staged record and the commit ID for recovery.
		return err
	}
	if !added {
		return d.repairFailedCommit(ctx, rule, saved.ID, pending.EventKey)
	}
	return d.makeVisibleAndCleanup(ctx, rule, saved.ID, pending.EventKey)
}

func (d *DeliveryChannel) repairFailedCommit(ctx context.Context, rule models.Rule, notificationID bson.ObjectID, eventKey string) error {
	monitoringRecord, err := d.store.MonitoringByID(ctx, rule.MonitoringID)
	if err != nil {
		return err
	}
	if hasCommitProof(monitoringRecord, notificationID) {
		return d.makeVisibleAndCleanup(ctx, rule, notificationID, eventKey)
	}
	_ = d.store.RemoveStagingNotification(ctx, notificationID, rule.ID, eventKey)
	now := d.clock.Now()
	if err := d.store.RepairRuleLifecycle(ctx, rule.ID, notificationID, eventKey, monitoringRecord.Active, monitoringRecord.LifecycleVersion, monitoringRecord.PeriodStartedAt, now); err != nil {
		return err
	}
	return nil
}

func (d *DeliveryChannel) makeVisibleAndCleanup(ctx context.Context, rule models.Rule, notificationID bson.ObjectID, eventKey string) error {
	if _, err := d.store.MakeNotificationVisible(ctx, notificationID); err != nil {
		return err
	}
	return d.cleanupVisible(ctx, rule, notificationID, eventKey)
}

func (d *DeliveryChannel) cleanupVisible(ctx context.Context, rule models.Rule, notificationID bson.ObjectID, eventKey string) error {
	if !rule.MonitoringID.IsZero() {
		if err := d.store.RemoveCommittedNotification(ctx, rule.MonitoringID, notificationID); err != nil && !errors.Is(err, monitoring.ErrNotFound) {
			return err
		}
	}
	if !rule.ID.IsZero() {
		if err := d.store.ClearPendingNotification(ctx, rule.ID, eventKey, notificationID); err != nil {
			return err
		}
	}
	return nil
}

func pendingNotification(id bson.ObjectID, rule models.Rule, draft *models.NotificationDraft) models.PendingNotification {
	return models.PendingNotification{
		EventKey: draft.EventKey, NotificationID: id, StagedLifecycleVersion: rule.LifecycleVersion,
		RuleCommitted: false, ObservationID: draft.ObservationID, OccurredAt: draft.OccurredAt,
		BestPriceCents: draft.BestPriceCents, TargetPriceCents: draft.TargetPriceCents,
		PreviousPriceCents: draft.PreviousPriceCents, CauseOfferID: draft.CauseOfferID,
		TiedOfferIDs: draft.TiedOfferIDs,
	}
}

func notificationRecord(id bson.ObjectID, rule models.Rule, draft *models.NotificationDraft, now time.Time) models.Notification {
	return models.Notification{
		ID: id, RuleID: rule.ID, MonitoringID: rule.MonitoringID, OwnerID: rule.OwnerID,
		ProductID: rule.ProductID, RuleType: rule.Type, EventKey: draft.EventKey,
		ObservationID: draft.ObservationID, Status: models.NotificationStatusStaging,
		CauseOfferID: draft.CauseOfferID, TiedOfferIDs: draft.TiedOfferIDs,
		BestPriceCents: draft.BestPriceCents, TargetPriceCents: draft.TargetPriceCents,
		PreviousPriceCents: draft.PreviousPriceCents, OccurredAt: draft.OccurredAt, CreatedAt: now,
	}
}

func hasCommitProof(record models.Record, notificationID bson.ObjectID) bool {
	for _, id := range record.CommittedNotificationIDs {
		if id == notificationID {
			return true
		}
	}
	return false
}

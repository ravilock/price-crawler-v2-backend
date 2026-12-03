package repositories

import (
	"context"
	"errors"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// RuleDeleteAuditEventKey is stable for one rule, so a repeated stop does not
// create a second audit entry.
func RuleDeleteAuditEventKey(ruleID bson.ObjectID) string {
	return "rule_delete:" + ruleID.Hex()
}

// SyncRulesDeactivated blocks new commits for every live rule. It updates only
// older rule versions, so a delayed request cannot overwrite a newer lifecycle.
func (s *Store) SyncRulesDeactivated(ctx context.Context, monitoringID bson.ObjectID, lifecycleVersion int64, now time.Time) error {
	_, err := s.rules.UpdateMany(ctx, bson.M{
		"monitoring_id": monitoringID, "deleted_at": nil, "lifecycle_version": bson.M{"$lt": lifecycleVersion},
	}, bson.M{"$set": bson.M{
		"monitoring_active": false, "lifecycle_version": lifecycleVersion, "updated_at": now,
	}})
	if err != nil {
		return monitoring.ErrUnavailable
	}
	return nil
}

// ResetRulesReactivated starts a new evaluation period and clears cooldown.
// It updates only older rule versions, so a delayed request cannot win. The
// period never starts before a rule's own created_at, so a worker cannot
// evaluate an event from before the rule existed (FR-020).
func (s *Store) ResetRulesReactivated(ctx context.Context, monitoringID bson.ObjectID, lifecycleVersion int64, periodStartedAt, now time.Time) error {
	update := bson.M{
		"monitoring_active": true, "lifecycle_version": lifecycleVersion,
		"period_started_at":    bson.M{"$max": bson.A{"$created_at", periodStartedAt}},
		"initial_eval_pending": bson.M{"$gt": bson.A{"$created_at", periodStartedAt}}, "armed": true,
		"reference_price_cents": nil, "reference_at": nil, "eligible_until": nil, "last_notified_at": nil,
		"last_effective_at": nil, "last_collected_at": nil, "last_event_id": "",
		"updated_at": now,
	}
	_, err := s.rules.UpdateMany(ctx, bson.M{
		"monitoring_id": monitoringID, "deleted_at": nil, "lifecycle_version": bson.M{"$lt": lifecycleVersion},
	}, mongo.Pipeline{bson.D{{Key: "$set", Value: update}}})
	if err != nil {
		return monitoring.ErrUnavailable
	}
	return nil
}

// StopLiveRules stops each live rule and saves its deletion audit in the same
// update. A concurrent rule deletion wins, so the loop skips it.
func (s *Store) StopLiveRules(ctx context.Context, monitoringID, actorID bson.ObjectID, now time.Time) error {
	cursor, err := s.rules.Find(ctx,
		bson.M{"monitoring_id": monitoringID, "deleted_at": nil},
		options.Find().SetProjection(bson.M{"_id": 1}))
	if err != nil {
		return monitoring.ErrUnavailable
	}
	var live []struct {
		ID bson.ObjectID `bson:"_id"`
	}
	if err := cursor.All(ctx, &live); err != nil {
		return monitoring.ErrUnavailable
	}
	for _, rule := range live {
		update := bson.M{
			"$set": bson.M{"deleted_at": now, "monitoring_active": false, "updated_at": now},
			"$push": bson.M{"pending_audits": models.PendingAudit{
				EventKey:   RuleDeleteAuditEventKey(rule.ID),
				Action:     models.AuditActionRuleDelete,
				ActorID:    actorID,
				EntityID:   rule.ID,
				EntityType: models.AuditEntityAlertRule,
				Time:       now,
				Before:     &bson.M{"deleted_at": nil},
				After:      bson.M{"deleted_at": now},
			}},
		}
		_, err := s.rules.UpdateOne(ctx, bson.M{"_id": rule.ID, "deleted_at": nil}, update)
		if err != nil && !mongo.IsDuplicateKeyError(err) {
			return monitoring.ErrUnavailable
		}
	}
	return nil
}

// RuleCreateAuditEventKey is stable for one rule, so a repeated flush records
// one creation audit entry.
func RuleCreateAuditEventKey(ruleID bson.ObjectID) string {
	return "rule_create:" + ruleID.Hex()
}

// InsertRule saves one immutable rule with its creation audit pending entry.
func (s *Store) InsertRule(ctx context.Context, rule models.Rule) error {
	_, err := s.rules.InsertOne(ctx, rule)
	return storageError(err)
}

// ListRules returns the owner rules of one monitoring, newest first.
func (s *Store) ListRules(ctx context.Context, owner, monitoringID bson.ObjectID) ([]models.Rule, error) {
	cursor, err := s.rules.Find(ctx, bson.M{
		"owner_id": owner, "monitoring_id": monitoringID, "deleted_at": nil,
	}, options.Find().SetSort(bson.D{{Key: "created_at", Value: -1}, {Key: "_id", Value: -1}}))
	if err != nil {
		return nil, monitoring.ErrUnavailable
	}
	var rules []models.Rule
	if err := cursor.All(ctx, &rules); err != nil {
		return nil, monitoring.ErrUnavailable
	}
	return rules, nil
}

// GetRule returns one live rule of the owner monitoring.
func (s *Store) GetRule(ctx context.Context, owner, monitoringID, ruleID bson.ObjectID) (models.Rule, error) {
	var rule models.Rule
	err := s.rules.FindOne(ctx, bson.M{
		"_id": ruleID, "owner_id": owner, "monitoring_id": monitoringID, "deleted_at": nil,
	}).Decode(&rule)
	return rule, storageError(err)
}

// DeleteRule stops one live rule and saves its deletion audit in one update.
func (s *Store) DeleteRule(ctx context.Context, owner, monitoringID, ruleID bson.ObjectID, now time.Time) (models.Rule, error) {
	var rule models.Rule
	err := s.rules.FindOneAndUpdate(ctx,
		bson.M{"_id": ruleID, "owner_id": owner, "monitoring_id": monitoringID, "deleted_at": nil},
		bson.M{
			"$set": bson.M{"deleted_at": now, "monitoring_active": false, "updated_at": now},
			"$push": bson.M{"pending_audits": models.PendingAudit{
				EventKey:   RuleDeleteAuditEventKey(ruleID),
				Action:     models.AuditActionRuleDelete,
				ActorID:    owner,
				EntityID:   ruleID,
				EntityType: models.AuditEntityAlertRule,
				Time:       now,
				Before:     &bson.M{"deleted_at": nil},
				After:      bson.M{"deleted_at": now},
			}},
		},
		options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&rule)
	return rule, storageError(err)
}

// FlushRulePendingAudits saves each pending audit entry by unique event_key
// and pulls only the entry it saved. A repeated flush is safe.
func (s *Store) FlushRulePendingAudits(ctx context.Context, ruleID bson.ObjectID) error {
	var rule struct {
		PendingAudits []models.PendingAudit `bson:"pending_audits"`
	}
	err := s.rules.FindOne(ctx, bson.M{"_id": ruleID},
		options.FindOne().SetProjection(bson.M{"pending_audits": 1})).Decode(&rule)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return monitoring.ErrNotFound
	}
	if err != nil {
		return monitoring.ErrUnavailable
	}
	for _, pending := range rule.PendingAudits {
		record := models.AuditRecord{
			ID: bson.NewObjectID(), EventKey: pending.EventKey, ActorID: pending.ActorID,
			Action: pending.Action, EntityID: pending.EntityID, EntityType: pending.EntityType,
			Time: pending.Time, Before: pending.Before, After: pending.After,
		}
		if err := s.audits.Record(ctx, record); err != nil {
			return err
		}
		_, err := s.rules.UpdateOne(ctx, bson.M{"_id": ruleID},
			bson.M{"$pull": bson.M{"pending_audits": bson.M{"event_key": pending.EventKey}}})
		if err != nil {
			return monitoring.ErrUnavailable
		}
	}
	return nil
}

// SyncRuleLifecycle heals a creation that raced a monitoring transition. It
// writes only a newer lifecycle version. A reactivated rule starts a new period
// and resets its cursor, cooldown, and reference state. The period never starts
// before the rule's created_at.
func (s *Store) SyncRuleLifecycle(ctx context.Context, ruleID bson.ObjectID, active bool, version int64, periodStartedAt *time.Time, now time.Time) error {
	update := bson.M{"monitoring_active": active, "lifecycle_version": version, "updated_at": now}
	if active {
		period := now
		if periodStartedAt != nil {
			period = periodStartedAt.UTC()
		}
		update["period_started_at"] = bson.M{"$max": bson.A{"$created_at", period}}
		update["initial_eval_pending"] = bson.M{"$gt": bson.A{"$created_at", period}}
		update["armed"] = true
		update["reference_price_cents"] = nil
		update["reference_at"] = nil
		update["eligible_until"] = nil
		update["last_notified_at"] = nil
		update["last_effective_at"] = nil
		update["last_collected_at"] = nil
		update["last_event_id"] = ""
	}
	_, err := s.rules.UpdateOne(ctx,
		bson.M{"_id": ruleID, "deleted_at": nil, "lifecycle_version": bson.M{"$lt": version}},
		mongo.Pipeline{bson.D{{Key: "$set", Value: update}}})
	if err != nil {
		return monitoring.ErrUnavailable
	}
	return nil
}

// ApplyRuleEvaluation saves the cursor and the non-notification rule state in
// one fenced update. A lifecycle or cursor change makes the update lose.
func (s *Store) ApplyRuleEvaluation(ctx context.Context, rule models.Rule, evaluation models.RuleEvaluation) (bool, error) {
	return s.applyEvaluation(ctx, rule, evaluation, nil)
}

// StageRuleNotification saves the cursor, rule state, and the pending
// notification in one fenced update.
func (s *Store) StageRuleNotification(ctx context.Context, rule models.Rule, evaluation models.RuleEvaluation, pending models.PendingNotification) (bool, error) {
	return s.applyEvaluation(ctx, rule, evaluation, &pending)
}

func (s *Store) applyEvaluation(ctx context.Context, rule models.Rule, evaluation models.RuleEvaluation, pending *models.PendingNotification) (bool, error) {
	state := bson.M{
		"armed": evaluation.Armed, "initial_eval_pending": evaluation.InitialEvalPending,
		"reference_price_cents": evaluation.ReferencePriceCents, "reference_at": evaluation.ReferenceAt,
		"eligible_until": evaluation.EligibleUntil, "last_notified_at": evaluation.LastNotifiedAt,
		"last_effective_at": evaluation.LastEffectiveAt, "last_collected_at": evaluation.LastCollectedAt,
		"last_event_id": evaluation.LastEventID, "updated_at": time.Now().UTC().Truncate(time.Millisecond),
	}
	if pending != nil {
		state["pending_notification"] = pending
	}
	filter := bson.M{
		"_id": rule.ID, "deleted_at": nil, "monitoring_active": true,
		"lifecycle_version": rule.LifecycleVersion, "period_started_at": rule.PeriodStartedAt,
		"pending_notification": nil, "last_effective_at": rule.LastEffectiveAt,
		"last_collected_at": rule.LastCollectedAt,
	}
	if rule.LastEventID == "" {
		// New rules omit the field. Match both an absent field and an empty
		// string so the first evaluation can commit.
		filter["last_event_id"] = bson.M{"$in": bson.A{nil, ""}}
	} else {
		filter["last_event_id"] = rule.LastEventID
	}
	result, err := s.rules.UpdateOne(ctx, filter, bson.M{"$set": state})
	if err != nil {
		return false, monitoring.ErrUnavailable
	}
	return result.MatchedCount == 1, nil
}

// UpsertNotification saves one staging notification by unique rule and event
// key. The store returns an existing record unchanged.
func (s *Store) UpsertNotification(ctx context.Context, notification models.Notification) (models.Notification, error) {
	if notification.ID.IsZero() {
		notification.ID = bson.NewObjectID()
	}
	filter := bson.M{"rule_id": notification.RuleID, "event_key": notification.EventKey}
	update := bson.M{"$setOnInsert": notification}
	opts := options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After)
	var saved models.Notification
	err := s.notifications.FindOneAndUpdate(ctx, filter, update, opts).Decode(&saved)
	if mongo.IsDuplicateKeyError(err) {
		err = s.notifications.FindOne(ctx, filter).Decode(&saved)
	}
	if err != nil {
		return models.Notification{}, monitoring.ErrUnavailable
	}
	return saved, nil
}

// MonitoringByID reads the lifecycle authority for one monitoring.
func (s *Store) MonitoringByID(ctx context.Context, monitoringID bson.ObjectID) (models.Record, error) {
	var record models.Record
	err := s.records.FindOne(ctx, bson.M{"_id": monitoringID}).Decode(&record)
	return record, storageError(err)
}

// MarkRuleCommitted records the rule-side commit fence.
func (s *Store) MarkRuleCommitted(ctx context.Context, ruleID bson.ObjectID, eventKey string) (bool, error) {
	result, err := s.rules.UpdateOne(ctx,
		bson.M{"_id": ruleID, "deleted_at": nil, "pending_notification.event_key": eventKey},
		bson.M{"$set": bson.M{"pending_notification.rule_committed": true}})
	if err != nil {
		return false, monitoring.ErrUnavailable
	}
	return result.MatchedCount == 1, nil
}

// AddCommittedNotification records the monitoring-side commit proof only for
// the expected lifecycle version and an active, non-deleting record. An older
// record may omit lifecycle_version, which the data model treats as 0.
func (s *Store) AddCommittedNotification(ctx context.Context, monitoringID bson.ObjectID, lifecycleVersion int64, notificationID bson.ObjectID) (bool, error) {
	var version any = lifecycleVersion
	if lifecycleVersion == 0 {
		version = bson.M{"$in": bson.A{nil, int64(0)}}
	}
	result, err := s.records.UpdateOne(ctx,
		bson.M{"_id": monitoringID, "active": true, "deleting": bson.M{"$ne": true}, "lifecycle_version": version},
		bson.M{"$addToSet": bson.M{"committed_notification_ids": notificationID}})
	if err != nil {
		return false, monitoring.ErrUnavailable
	}
	return result.MatchedCount == 1, nil
}

// ClearPendingNotification clears only the matching pending notification.
func (s *Store) ClearPendingNotification(ctx context.Context, ruleID bson.ObjectID, eventKey string, notificationID bson.ObjectID) error {
	_, err := s.rules.UpdateOne(ctx,
		bson.M{
			"_id": ruleID, "pending_notification.event_key": eventKey,
			"pending_notification.notification_id": notificationID,
		},
		bson.M{"$set": bson.M{"pending_notification": nil}})
	if err != nil {
		return monitoring.ErrUnavailable
	}
	return nil
}

// RemoveStagingNotification removes one hidden staging record. A visible
// record never matches the filter.
func (s *Store) RemoveStagingNotification(ctx context.Context, notificationID, ruleID bson.ObjectID, eventKey string) error {
	_, err := s.notifications.DeleteOne(ctx,
		bson.M{"_id": notificationID, "rule_id": ruleID, "event_key": eventKey, "status": models.NotificationStatusStaging})
	if err != nil {
		return monitoring.ErrUnavailable
	}
	return nil
}

// RepairRuleLifecycle aligns a rule with the current monitoring state after a
// failed commit and clears the matching pending notification. It writes lifecycle
// state only for an older stored version, but always clears the pending entry so
// a later evaluation can proceed. A reactivated rule starts a new period and
// resets its cursor, cooldown, and reference state.
func (s *Store) RepairRuleLifecycle(ctx context.Context, ruleID, notificationID bson.ObjectID, eventKey string, active bool, lifecycleVersion int64, periodStartedAt *time.Time, now time.Time) error {
	update := bson.M{"monitoring_active": active, "lifecycle_version": lifecycleVersion, "updated_at": now}
	if active {
		period := now
		if periodStartedAt != nil {
			period = periodStartedAt.UTC()
		}
		update["period_started_at"] = bson.M{"$max": bson.A{"$created_at", period}}
		update["initial_eval_pending"] = bson.M{"$gt": bson.A{"$created_at", period}}
		update["armed"] = true
		update["reference_price_cents"] = nil
		update["reference_at"] = nil
		update["eligible_until"] = nil
		update["last_notified_at"] = nil
		update["last_effective_at"] = nil
		update["last_collected_at"] = nil
		update["last_event_id"] = ""
	}
	// Align lifecycle state only when the stored version is older. Keep a
	// lifecycle update that already reached this version.
	if _, err := s.rules.UpdateOne(ctx,
		bson.M{"_id": ruleID, "deleted_at": nil, "lifecycle_version": bson.M{"$lt": lifecycleVersion}},
		mongo.Pipeline{bson.D{{Key: "$set", Value: update}}}); err != nil {
		return monitoring.ErrUnavailable
	}
	// Always clear the matching pending notification after state alignment,
	// even when the lifecycle update already reached this version.
	_, err := s.rules.UpdateOne(ctx,
		bson.M{
			"_id": ruleID, "pending_notification.event_key": eventKey,
			"pending_notification.notification_id": notificationID,
		},
		bson.M{"$set": bson.M{"pending_notification": nil, "updated_at": now}})
	if err != nil {
		return monitoring.ErrUnavailable
	}
	return nil
}

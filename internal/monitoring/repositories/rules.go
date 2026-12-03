package repositories

import (
	"context"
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
// It updates only older rule versions, so a delayed request cannot win.
func (s *Store) ResetRulesReactivated(ctx context.Context, monitoringID bson.ObjectID, lifecycleVersion int64, periodStartedAt, now time.Time) error {
	_, err := s.rules.UpdateMany(ctx, bson.M{
		"monitoring_id": monitoringID, "deleted_at": nil, "lifecycle_version": bson.M{"$lt": lifecycleVersion},
	}, bson.M{"$set": bson.M{
		"monitoring_active": true, "lifecycle_version": lifecycleVersion, "period_started_at": periodStartedAt,
		"initial_eval_pending": false, "armed": true,
		"reference_price_cents": nil, "reference_at": nil, "eligible_until": nil, "last_notified_at": nil,
		"last_effective_at": nil, "last_collected_at": nil, "last_event_id": "",
		"updated_at": now,
	}})
	if err != nil {
		return monitoring.ErrUnavailable
	}
	return nil
}

// StopLiveRules stops each live rule and saves its deletion audit in the same
// update. A concurrent rule deletion wins and is skipped.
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

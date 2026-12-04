package services

import (
	"context"
	"errors"
	"time"

	catalogmodels "github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/repositories"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type PublicationRecorder interface {
	RecordPublication(context.Context, catalogmodels.PublicationDecision) error
}

// AlertReconciler repairs interrupted monitoring changes.
type AlertReconciler struct {
	db       *mongo.Database
	store    *repositories.Store
	recorder PublicationRecorder
}

func NewAlertReconciler(db *mongo.Database, recorders ...PublicationRecorder) *AlertReconciler {
	r := &AlertReconciler{db: db, store: repositories.NewStore(db)}
	if len(recorders) > 0 {
		r.recorder = recorders[0]
	}
	return r
}

// Reconcile resumes lifecycle and audit operations after a stopped process.
func (r *AlertReconciler) Reconcile(ctx context.Context) error {
	if err := r.recoverMonitorings(ctx); err != nil {
		return err
	}
	if err := r.recoverRules(ctx); err != nil {
		return err
	}
	if err := r.recoverStagingNotifications(ctx); err != nil {
		return err
	}
	if err := r.recoverVisibleCommitIDs(ctx); err != nil {
		return err
	}
	if err := r.recoverGroupAudits(ctx); err != nil {
		return err
	}
	cursor, err := r.db.Collection("alert_rules").Find(ctx, bson.M{"deleted_at": nil}, options.Find().SetProjection(bson.M{"product_id": 1}))
	if err != nil {
		return monitoring.ErrUnavailable
	}
	defer func() { _ = cursor.Close(ctx) }()
	products := make(map[bson.ObjectID]bool)
	for cursor.Next(ctx) {
		var rule models.Rule
		if err := cursor.Decode(&rule); err != nil {
			return monitoring.ErrUnavailable
		}
		products[rule.ProductID] = true
	}
	if cursor.Err() != nil {
		return monitoring.ErrUnavailable
	}
	for product := range products {
		if err := r.ReconcileProduct(ctx, product); err != nil {
			return err
		}
	}
	if dispatcher, ok := r.recorder.(interface {
		Dispatch(context.Context, string) error
	}); ok {
		events := repositories.NewPublicationEventRepository(r.db)
		ids, err := events.RecoverableDispatches(ctx, time.Now().UTC(), 100)
		if err != nil {
			return err
		}
		for _, id := range ids {
			if err := dispatcher.Dispatch(ctx, id); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *AlertReconciler) recoverMonitorings(ctx context.Context) error {
	cursor, err := r.db.Collection("monitorings").Find(ctx, bson.M{})
	if err != nil {
		return monitoring.ErrUnavailable
	}
	defer func() { _ = cursor.Close(ctx) }()
	for cursor.Next(ctx) {
		var record models.Record
		if err := cursor.Decode(&record); err != nil {
			return monitoring.ErrUnavailable
		}
		now := time.Now().UTC().Truncate(time.Millisecond)
		if record.Deleting {
			for _, id := range record.CommittedNotificationIDs {
				if _, err := r.store.MakeNotificationVisible(ctx, id); err != nil {
					return err
				}
				if err := r.store.RemoveCommittedNotification(ctx, record.ID, id); err != nil {
					return err
				}
			}
			if err := r.store.StopLiveRules(ctx, record.ID, record.OwnerID, now); err != nil {
				return err
			}
			if err := r.store.FinishDeletion(ctx, record.ID); err != nil && !errors.Is(err, monitoring.ErrNotFound) {
				return err
			}
		} else if record.Active {
			period := record.CreatedAt
			if record.PeriodStartedAt != nil {
				period = *record.PeriodStartedAt
			}
			if err := r.store.ResetRulesReactivated(ctx, record.ID, record.LifecycleVersion, period, now); err != nil {
				return err
			}
		} else if err := r.store.SyncRulesDeactivated(ctx, record.ID, record.LifecycleVersion, now); err != nil {
			return err
		}
	}
	if cursor.Err() != nil {
		return monitoring.ErrUnavailable
	}
	return nil
}

func (r *AlertReconciler) recoverRules(ctx context.Context) error {
	cursor, err := r.db.Collection("alert_rules").Find(ctx, bson.M{})
	if err != nil {
		return monitoring.ErrUnavailable
	}
	defer func() { _ = cursor.Close(ctx) }()
	delivery := NewDeliveryChannel(r.store)
	for cursor.Next(ctx) {
		var rule models.Rule
		if err := cursor.Decode(&rule); err != nil {
			return monitoring.ErrUnavailable
		}
		if rule.PendingNotification != nil {
			if err := delivery.RecoverPending(ctx, rule, time.Now().UTC().Truncate(time.Millisecond)); err != nil {
				return err
			}
		}
		if rule.DeletedAt == nil {
			record, err := r.store.MonitoringByID(ctx, rule.MonitoringID)
			if errors.Is(err, monitoring.ErrNotFound) {
				if _, err = r.store.DeleteRule(ctx, rule.OwnerID, rule.MonitoringID, rule.ID, time.Now().UTC().Truncate(time.Millisecond)); err != nil && !errors.Is(err, monitoring.ErrNotFound) {
					return err
				}
			} else if err != nil {
				return err
			} else if record.Active && !record.Deleting && record.LifecycleVersion == rule.LifecycleVersion && rule.InitialEvalPending {
				fresh, err := r.store.GetRule(ctx, rule.OwnerID, rule.MonitoringID, rule.ID)
				if err != nil && !errors.Is(err, monitoring.ErrNotFound) {
					return err
				}
				if err == nil && fresh.InitialEvalPending {
					service := NewRuleService(r.store, NewEvaluator(nil), NewDeliveryChannel(r.store))
					if err := service.evaluateCreation(ctx, fresh); err != nil && !errors.Is(err, monitoring.ErrConflict) {
						return err
					}
				}
			}
		}
		if err := r.store.FlushRulePendingAudits(ctx, rule.ID); err != nil && !errors.Is(err, monitoring.ErrNotFound) {
			return err
		}
	}
	if cursor.Err() != nil {
		return monitoring.ErrUnavailable
	}
	return nil
}

// recoverStagingNotifications finishes or removes a staging notification whose
// rule lost its pending entry. A saved commit ID keeps the notification visible;
// any other staging record is removed so it cannot linger invisible.
func (r *AlertReconciler) recoverStagingNotifications(ctx context.Context) error {
	cursor, err := r.db.Collection("alert_notifications").Find(ctx, bson.M{"status": models.NotificationStatusStaging})
	if err != nil {
		return monitoring.ErrUnavailable
	}
	defer func() { _ = cursor.Close(ctx) }()
	for cursor.Next(ctx) {
		var notification models.Notification
		if err := cursor.Decode(&notification); err != nil {
			return monitoring.ErrUnavailable
		}
		// A rule with a pending entry is handled by recoverRules. Skip it here.
		var rule struct {
			Pending *models.PendingNotification `bson:"pending_notification"`
		}
		err := r.db.Collection("alert_rules").FindOne(ctx, bson.M{"_id": notification.RuleID},
			options.FindOne().SetProjection(bson.M{"pending_notification": 1})).Decode(&rule)
		if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
			return monitoring.ErrUnavailable
		}
		if rule.Pending != nil {
			continue
		}
		record, err := r.store.MonitoringByID(ctx, notification.MonitoringID)
		if err == nil && hasCommitProof(record, notification.ID) {
			if _, err := r.store.MakeNotificationVisible(ctx, notification.ID); err != nil {
				return err
			}
			if err := r.store.RemoveCommittedNotification(ctx, notification.MonitoringID, notification.ID); err != nil && !errors.Is(err, monitoring.ErrNotFound) {
				return err
			}
			continue
		}
		if err != nil && !errors.Is(err, monitoring.ErrNotFound) {
			return err
		}
		if err := r.store.RemoveStagingNotification(ctx, notification.ID, notification.RuleID, notification.EventKey); err != nil {
			return err
		}
	}
	if cursor.Err() != nil {
		return monitoring.ErrUnavailable
	}
	return nil
}

// recoverVisibleCommitIDs removes a saved commit ID once its notification is
// visible and its rule has no pending entry. A visible record is the proof of
// completion, so the commit ID must not linger. recoverRules clears a rule that
// still has a pending entry, so this pass skips such a rule (T089).
func (r *AlertReconciler) recoverVisibleCommitIDs(ctx context.Context) error {
	cursor, err := r.db.Collection("monitorings").Find(ctx, bson.M{
		"committed_notification_ids": bson.M{"$exists": true, "$ne": bson.A{}},
	})
	if err != nil {
		return monitoring.ErrUnavailable
	}
	defer func() { _ = cursor.Close(ctx) }()
	for cursor.Next(ctx) {
		var record models.Record
		if err := cursor.Decode(&record); err != nil {
			return monitoring.ErrUnavailable
		}
		for _, id := range record.CommittedNotificationIDs {
			var notification models.Notification
			err := r.db.Collection("alert_notifications").FindOne(ctx, bson.M{"_id": id}).Decode(&notification)
			if errors.Is(err, mongo.ErrNoDocuments) {
				continue
			}
			if err != nil {
				return monitoring.ErrUnavailable
			}
			if notification.Status != models.NotificationStatusVisible {
				continue
			}
			var rule struct {
				Pending *models.PendingNotification `bson:"pending_notification"`
			}
			err = r.db.Collection("alert_rules").FindOne(ctx, bson.M{"_id": notification.RuleID},
				options.FindOne().SetProjection(bson.M{"pending_notification": 1})).Decode(&rule)
			switch {
			case errors.Is(err, mongo.ErrNoDocuments):
				// The rule is gone; the visible notification is the proof.
			case err != nil:
				return monitoring.ErrUnavailable
			case rule.Pending != nil && rule.Pending.NotificationID == id:
				// recoverRules clears this pending entry and the commit ID.
				continue
			}
			if err := r.store.RemoveCommittedNotification(ctx, record.ID, id); err != nil && !errors.Is(err, monitoring.ErrNotFound) {
				return err
			}
		}
	}
	if cursor.Err() != nil {
		return monitoring.ErrUnavailable
	}
	return nil
}

// recoverGroupAudits finishes interrupted group and item mutations. It flushes
// each pending audit entry by unique event key before it removes a tombstone.
func (r *AlertReconciler) recoverGroupAudits(ctx context.Context) error {
	groups := repositories.NewGroupRepository(r.db)
	if err := r.recoverGroupItems(ctx, groups); err != nil {
		return err
	}
	cursor, err := r.db.Collection("interest_groups").Find(ctx, bson.M{"$or": bson.A{
		bson.M{"pending_audits": bson.M{"$exists": true, "$ne": bson.A{}}},
		bson.M{"deleted_at": bson.M{"$ne": nil}},
	}})
	if err != nil {
		return monitoring.ErrUnavailable
	}
	defer func() { _ = cursor.Close(ctx) }()
	for cursor.Next(ctx) {
		var group models.Group
		if err := cursor.Decode(&group); err != nil {
			return monitoring.ErrUnavailable
		}
		if group.DeletedAt != nil {
			if err := groups.StopGroupItems(ctx, group.OwnerID, group.ID, *group.DeletedAt); err != nil {
				return err
			}
			if err := groups.FlushGroupItemAudits(ctx, group.OwnerID, group.ID); err != nil {
				return err
			}
			if err := groups.RemoveGroupItemTombstones(ctx, group.OwnerID, group.ID); err != nil {
				return err
			}
		}
		if err := groups.FlushGroupAudits(ctx, group.OwnerID, group.ID); err != nil && !errors.Is(err, monitoring.ErrNotFound) {
			return err
		}
		if group.DeletedAt != nil {
			if err := groups.RemoveGroupTombstone(ctx, group.OwnerID, group.ID); err != nil {
				return err
			}
		}
	}
	if cursor.Err() != nil {
		return monitoring.ErrUnavailable
	}
	// A product added during a group deletion can leave a live item whose group
	// is gone. Save its audits and remove it so no live item lacks a live group.
	return r.recoverOrphanedItems(ctx, groups)
}

// recoverOrphanedItems removes every live item whose group is missing or
// deleted. It flushes each pending item audit before the removal.
func (r *AlertReconciler) recoverOrphanedItems(ctx context.Context, groups *repositories.GroupRepository) error {
	items, err := groups.ListOrphanedItems(ctx)
	if err != nil {
		return err
	}
	for _, item := range items {
		if err := groups.FlushItemAudits(ctx, item.OwnerID, item.ID); err != nil && !errors.Is(err, monitoring.ErrNotFound) {
			return err
		}
		if err := groups.DeleteItem(ctx, item.OwnerID, item.ID); err != nil {
			return err
		}
	}
	return nil
}

func (r *AlertReconciler) recoverGroupItems(ctx context.Context, groups *repositories.GroupRepository) error {
	cursor, err := r.db.Collection("interest_group_items").Find(ctx, bson.M{
		"$or": bson.A{
			bson.M{"pending_audits": bson.M{"$exists": true, "$ne": bson.A{}}},
			bson.M{"deleted_at": bson.M{"$ne": nil}},
		},
	})
	if err != nil {
		return monitoring.ErrUnavailable
	}
	defer func() { _ = cursor.Close(ctx) }()
	for cursor.Next(ctx) {
		var item models.GroupItem
		if err := cursor.Decode(&item); err != nil {
			return monitoring.ErrUnavailable
		}
		if err := groups.FlushItemAudits(ctx, item.OwnerID, item.ID); err != nil && !errors.Is(err, monitoring.ErrNotFound) {
			return err
		}
		if item.DeletedAt != nil {
			if err := groups.RemoveItemTombstone(ctx, item.OwnerID, item.ID); err != nil {
				return err
			}
		}
	}
	if cursor.Err() != nil {
		return monitoring.ErrUnavailable
	}
	return nil
}

// ReconcileProduct restores saved events before the worker claims a product.
func (r *AlertReconciler) ReconcileProduct(ctx context.Context, productID bson.ObjectID) error {
	if r.recorder == nil {
		return nil
	}
	var floor struct {
		Period time.Time `bson:"period_started_at"`
	}
	err := r.db.Collection("alert_rules").FindOne(ctx, bson.M{"product_id": productID, "deleted_at": nil}, options.FindOne().SetSort(bson.D{{Key: "period_started_at", Value: 1}})).Decode(&floor)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil
	}
	if err != nil {
		return monitoring.ErrUnavailable
	}
	// A current identity approval may have stopped before it saved its offer
	// link. Repair the link first so the offer enters the reconciliation scan
	// and its publication reaches the rule (T091).
	if err := r.recoverIdentityApprovalLinks(ctx, productID); err != nil {
		return err
	}
	offers, err := r.db.Collection("catalog_offers").Find(ctx, bson.M{"link.product_id": productID})
	if err != nil {
		return monitoring.ErrUnavailable
	}
	defer func() { _ = offers.Close(ctx) }()
	for offers.Next(ctx) {
		var offer struct {
			ID bson.ObjectID `bson:"_id"`
		}
		if err := offers.Decode(&offer); err != nil {
			return monitoring.ErrUnavailable
		}
		if err := r.reconcileOffer(ctx, offer.ID, floor.Period); err != nil {
			return err
		}
	}
	if offers.Err() != nil {
		return monitoring.ErrUnavailable
	}
	return nil
}

// recoverIdentityApprovalLinks repairs the offer link for every current
// identity approval of one product. A stopped service may have saved the
// approval without its link, so the offer stays outside the linked-offer scan
// and its publication never reaches a rule (T091, FR-019).
func (r *AlertReconciler) recoverIdentityApprovalLinks(ctx context.Context, productID bson.ObjectID) error {
	cursor, err := r.db.Collection("catalog_reviews").Find(ctx, bson.M{
		"kind": catalogmodels.ReviewKindIdentity, "status": catalogmodels.ReviewStatusApproved,
		"publication_effect": catalogmodels.PublicationEffectCurrent, "product_id": productID,
	})
	if err != nil {
		return monitoring.ErrUnavailable
	}
	defer func() { _ = cursor.Close(ctx) }()
	for cursor.Next(ctx) {
		var review catalogmodels.ReviewRecord
		if err := cursor.Decode(&review); err != nil {
			return monitoring.ErrUnavailable
		}
		link := identityLink(review, productID)
		_, err := r.db.Collection("catalog_offers").UpdateOne(ctx,
			bson.M{"_id": review.OfferID, "link": bson.M{"$exists": false}},
			bson.M{"$set": bson.M{"link": link, "updated_at": link.VerifiedAt}})
		if err != nil {
			return monitoring.ErrUnavailable
		}
	}
	if cursor.Err() != nil {
		return monitoring.ErrUnavailable
	}
	return nil
}

// identityLink rebuilds the offer link one current identity approval holds.
func identityLink(review catalogmodels.ReviewRecord, productID bson.ObjectID) catalogmodels.LinkRecord {
	actorID, _ := bson.ObjectIDFromHex(review.Actor)
	link := catalogmodels.LinkRecord{
		ProductID: productID, EvidenceMethod: review.EvidenceMethod,
		EvidenceReference: review.EvidenceReference, ActorID: actorID,
		VerifiedAt: review.DecidedAt.UTC(),
	}
	if review.Observed != nil {
		link.GTIN = review.Observed.GTIN
		link.Brand = review.Observed.Brand
		link.Model = review.Observed.Model
		link.Variant = review.Observed.Variant
		link.Packaging = review.Observed.Packaging
		link.UnitCount = review.Observed.UnitCount
	}
	return link
}

func (r *AlertReconciler) reconcileOffer(ctx context.Context, offerID bson.ObjectID, floor time.Time) error {
	// The recovery limit uses the effective time: the later of collection time
	// and decision time. A record is in range when either time reaches the
	// floor, so a decision before the period with a collection inside it still
	// recovers (T090, FR-008).
	atOrAfterFloor := bson.A{
		bson.M{"decided_at": bson.M{"$gte": floor}},
		bson.M{"collected_at": bson.M{"$gte": floor}},
	}
	reviews, err := r.db.Collection("catalog_reviews").Find(ctx, bson.M{"offer_id": offerID, "status": catalogmodels.ReviewStatusApproved, "publication_effect": catalogmodels.PublicationEffectCurrent, "$or": atOrAfterFloor})
	if err != nil {
		return monitoring.ErrUnavailable
	}
	defer func() { _ = reviews.Close(ctx) }()
	for reviews.Next(ctx) {
		var review catalogmodels.ReviewRecord
		if err := reviews.Decode(&review); err != nil {
			return monitoring.ErrUnavailable
		}
		decision := catalogmodels.PublicationDecision{ID: review.ObservationID, OfferID: review.OfferID, CollectedAt: review.CollectedAt, DecidedAt: review.DecidedAt, Decision: catalogmodels.PublicationDecisionPublished, Reason: "approved"}
		_, err := r.db.Collection("offer_publications").InsertOne(ctx, decision)
		if err != nil && !mongo.IsDuplicateKeyError(err) {
			return monitoring.ErrUnavailable
		}
		if err := r.recorder.RecordPublication(ctx, decision); err != nil {
			return err
		}
	}
	if reviews.Err() != nil {
		return monitoring.ErrUnavailable
	}
	publications, err := r.db.Collection("offer_publications").Find(ctx, bson.M{"offer_id": offerID, "decision": catalogmodels.PublicationDecisionPublished, "$or": atOrAfterFloor})
	if err != nil {
		return monitoring.ErrUnavailable
	}
	defer func() { _ = publications.Close(ctx) }()
	for publications.Next(ctx) {
		var decision catalogmodels.PublicationDecision
		if err := publications.Decode(&decision); err != nil {
			return monitoring.ErrUnavailable
		}
		var review catalogmodels.ReviewRecord
		reviewErr := r.db.Collection("catalog_reviews").FindOne(ctx, bson.M{"observation_id": decision.ID, "status": catalogmodels.ReviewStatusApproved, "publication_effect": bson.M{"$in": bson.A{catalogmodels.PublicationEffectCurrent, catalogmodels.PublicationEffectHistoryOnly}}}).Decode(&review)
		if reviewErr == nil {
			if review.PublicationEffect == catalogmodels.PublicationEffectHistoryOnly {
				continue
			}
			decision.DecidedAt = review.DecidedAt
		} else if !errors.Is(reviewErr, mongo.ErrNoDocuments) {
			return monitoring.ErrUnavailable
		}
		if err := r.recorder.RecordPublication(ctx, decision); err != nil {
			return err
		}
	}
	if publications.Err() != nil {
		return monitoring.ErrUnavailable
	}
	return nil
}

// AlertWorker evaluates ordered publication events for one product.
type AlertWorker struct {
	db         *mongo.Database
	reconciler *AlertReconciler
	events     *repositories.PublicationEventRepository
	store      *repositories.Store
	evaluator  *Evaluator
	delivery   *DeliveryChannel
}

func NewAlertWorker(db *mongo.Database, reconciler *AlertReconciler) *AlertWorker {
	store := repositories.NewStore(db)
	return &AlertWorker{db: db, reconciler: reconciler, events: repositories.NewPublicationEventRepository(db), store: store, evaluator: NewEvaluator(nil), delivery: NewDeliveryChannel(store)}
}

func (w *AlertWorker) HandlePublication(ctx context.Context, eventID string) error {
	var requested models.PublicationEvent
	err := w.db.Collection("alert_publication_events").FindOne(ctx, bson.M{"_id": eventID}).Decode(&requested)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil
	}
	if err != nil {
		return monitoring.ErrUnavailable
	}
	if requested.Status == models.PublicationEventStatusCompleted {
		return nil
	}
	return processOrderedPublications(ctx, requested.ID,
		func(ctx context.Context) error { return w.reconciler.ReconcileProduct(ctx, requested.ProductID) },
		func(ctx context.Context) (models.PublicationEvent, string, bool, error) {
			now := time.Now().UTC().Truncate(time.Millisecond)
			token := bson.NewObjectID().Hex()
			event, claimed, err := w.events.ClaimNext(ctx, requested.ProductID, token, now, now.Add(time.Minute))
			return event, token, claimed, err
		},
		func(ctx context.Context, event models.PublicationEvent, token string) error {
			if err := w.evaluateEvent(ctx, event); err != nil {
				return err
			}
			complete, err := w.events.Complete(ctx, event.ID, token, time.Now().UTC().Truncate(time.Millisecond))
			if err != nil {
				return err
			}
			if !complete {
				return monitoring.ErrConflict
			}
			return nil
		})
}

func processOrderedPublications(ctx context.Context, requestedID string, reconcile func(context.Context) error, claim func(context.Context) (models.PublicationEvent, string, bool, error), process func(context.Context, models.PublicationEvent, string) error) error {
	for {
		if err := reconcile(ctx); err != nil {
			return err
		}
		event, token, claimed, err := claim(ctx)
		if err != nil {
			return err
		}
		if !claimed {
			return monitoring.ErrConflict
		}
		if err := process(ctx, event, token); err != nil {
			return err
		}
		if event.ID == requestedID {
			return nil
		}
	}

}

func (w *AlertWorker) evaluateEvent(ctx context.Context, event models.PublicationEvent) error {
	point := models.EventPoint{EffectiveAt: event.EffectiveAt, CollectedAt: event.CollectedAt, ObservationID: event.ID, OfferID: event.OfferID}
	if EventObservationExpired(point) {
		// An observation that expired at its effective time must not start an
		// evaluation (FR-004). The event record still completes.
		return nil
	}
	cursor, err := w.db.Collection("alert_rules").Find(ctx, bson.M{"product_id": event.ProductID, "deleted_at": nil})
	if err != nil {
		return monitoring.ErrUnavailable
	}
	defer func() { _ = cursor.Close(ctx) }()
	for cursor.Next(ctx) {
		var rule models.Rule
		if err := cursor.Decode(&rule); err != nil {
			return monitoring.ErrUnavailable
		}
		if rule.PendingNotification != nil {
			if err := w.delivery.RecoverPending(ctx, rule, time.Now().UTC().Truncate(time.Millisecond)); err != nil {
				return err
			}
			rule, err = w.store.GetRule(ctx, rule.OwnerID, rule.MonitoringID, rule.ID)
			if errors.Is(err, monitoring.ErrNotFound) {
				continue
			}
			if err != nil {
				return err
			}
		}
		record, err := w.store.MonitoringByID(ctx, rule.MonitoringID)
		if errors.Is(err, monitoring.ErrNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if record.LifecycleVersion != rule.LifecycleVersion {
			// A reactivation or deactivation happened after the worker read the
			// rule. Sync the rule to the current lifecycle and keep the
			// publication so a reactivated rule still evaluates it (T088,
			// FR-020, FR-021).
			rule, err = w.syncRuleLifecycle(ctx, rule, record)
			if err != nil {
				return err
			}
		}
		if !record.Active || record.Deleting || !rule.MonitoringActive || record.LifecycleVersion != rule.LifecycleVersion {
			continue
		}
		if rule.InitialEvalPending {
			service := NewRuleService(w.store, w.evaluator, w.delivery)
			if err := service.evaluateCreation(ctx, rule); err != nil {
				return err
			}
			rule, err = w.store.GetRule(ctx, rule.OwnerID, rule.MonitoringID, rule.ID)
			if errors.Is(err, monitoring.ErrNotFound) {
				continue
			}
			if err != nil {
				return err
			}
		}
		if !EventAtOrAfterPeriodStart(rule, point) || !EventIsNewer(rule, point) {
			continue
		}
		set, err := w.store.EligiblePrices(ctx, rule.ProductID, point)
		if err != nil {
			return err
		}
		evaluation := w.evaluator.Evaluate(rule, point, set, event.ID, event.OfferID)
		if err := w.delivery.Deliver(ctx, rule, point, evaluation); err != nil {
			return err
		}
	}
	if cursor.Err() != nil {
		return monitoring.ErrUnavailable
	}
	return nil
}

// syncRuleLifecycle brings one rule to the current monitoring lifecycle when a
// transition happened after the worker read the rule. A reactivated rule starts
// a new period and keeps the publication for its next valid price. A deleted or
// deactivated monitoring leaves the rule stopped (T088, FR-020, FR-021).
func (w *AlertWorker) syncRuleLifecycle(ctx context.Context, rule models.Rule, record models.Record) (models.Rule, error) {
	now := time.Now().UTC().Truncate(time.Millisecond)
	if record.Active && !record.Deleting {
		period := record.CreatedAt
		if record.PeriodStartedAt != nil {
			period = *record.PeriodStartedAt
		}
		if err := w.store.ResetRulesReactivated(ctx, rule.MonitoringID, record.LifecycleVersion, period, now); err != nil {
			return rule, err
		}
	} else if err := w.store.SyncRulesDeactivated(ctx, rule.MonitoringID, record.LifecycleVersion, now); err != nil {
		return rule, err
	}
	fresh, err := w.store.GetRule(ctx, rule.OwnerID, rule.MonitoringID, rule.ID)
	if errors.Is(err, monitoring.ErrNotFound) {
		return rule, nil
	}
	if err != nil {
		return rule, err
	}
	return fresh, nil
}

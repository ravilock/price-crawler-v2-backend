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
	for cursor.Next(ctx) {
		var rule models.Rule
		if err := cursor.Decode(&rule); err != nil {
			return monitoring.ErrUnavailable
		}
		if rule.PendingNotification != nil {
			if err := recoverPendingNotification(ctx, r.store, rule, time.Now().UTC().Truncate(time.Millisecond)); err != nil {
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

func recoverPendingNotification(ctx context.Context, store deliveryStore, rule models.Rule, now time.Time) error {
	pending := rule.PendingNotification
	if pending == nil {
		return nil
	}
	draft := &models.NotificationDraft{EventKey: pending.EventKey, ObservationID: pending.ObservationID, OccurredAt: pending.OccurredAt, BestPriceCents: pending.BestPriceCents, TargetPriceCents: pending.TargetPriceCents, PreviousPriceCents: pending.PreviousPriceCents, CauseOfferID: pending.CauseOfferID, TiedOfferIDs: pending.TiedOfferIDs}
	saved, err := store.UpsertNotification(ctx, notificationRecord(pending.NotificationID, rule, draft, now))
	if err != nil {
		return err
	}
	cleanup := func() error {
		if err := store.RemoveCommittedNotification(ctx, rule.MonitoringID, saved.ID); err != nil && !errors.Is(err, monitoring.ErrNotFound) {
			return err
		}
		return store.ClearPendingNotification(ctx, rule.ID, pending.EventKey, pending.NotificationID)
	}
	if saved.Status == models.NotificationStatusVisible {
		return cleanup()
	}
	record, err := store.MonitoringByID(ctx, rule.MonitoringID)
	if err != nil && !errors.Is(err, monitoring.ErrNotFound) {
		return err
	}
	if err == nil && hasCommitProof(record, saved.ID) {
		if _, err := store.MakeNotificationVisible(ctx, saved.ID); err != nil {
			return err
		}
		return cleanup()
	}
	if errors.Is(err, monitoring.ErrNotFound) || (rule.DeletedAt != nil && !pending.RuleCommitted) {
		if err := store.RemoveStagingNotification(ctx, saved.ID, rule.ID, pending.EventKey); err != nil {
			return err
		}
		return store.ClearPendingNotification(ctx, rule.ID, pending.EventKey, pending.NotificationID)
	}
	if !pending.RuleCommitted {
		committed, err := store.MarkRuleCommitted(ctx, rule.ID, pending.EventKey)
		if err != nil {
			return err
		}
		if !committed {
			// The rule may have committed after our read and before deletion.
			// Retry with a fresh rule rather than deleting its notification.
			return monitoring.ErrConflict
		}
	}
	added, err := store.AddCommittedNotification(ctx, rule.MonitoringID, pending.StagedLifecycleVersion, saved.ID)
	if err != nil {
		return err
	}
	if added {
		if _, err := store.MakeNotificationVisible(ctx, saved.ID); err != nil {
			return err
		}
		return cleanup()
	}
	// The lifecycle changed during recovery. Check proof again before removal.
	record, err = store.MonitoringByID(ctx, rule.MonitoringID)
	if err != nil {
		return err
	}
	if hasCommitProof(record, saved.ID) {
		if _, err := store.MakeNotificationVisible(ctx, saved.ID); err != nil {
			return err
		}
		return cleanup()
	}
	if err := store.RemoveStagingNotification(ctx, saved.ID, rule.ID, pending.EventKey); err != nil {
		return err
	}
	return store.RepairRuleLifecycle(ctx, rule.ID, pending.NotificationID, pending.EventKey, record.Active, record.LifecycleVersion, record.PeriodStartedAt, now)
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

func (r *AlertReconciler) reconcileOffer(ctx context.Context, offerID bson.ObjectID, floor time.Time) error {
	reviews, err := r.db.Collection("catalog_reviews").Find(ctx, bson.M{"offer_id": offerID, "status": catalogmodels.ReviewStatusApproved, "publication_effect": catalogmodels.PublicationEffectCurrent, "decided_at": bson.M{"$gte": floor}})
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
	publications, err := r.db.Collection("offer_publications").Find(ctx, bson.M{"offer_id": offerID, "decision": catalogmodels.PublicationDecisionPublished, "decided_at": bson.M{"$gte": floor}})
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
	cursor, err := w.db.Collection("alert_rules").Find(ctx, bson.M{"product_id": event.ProductID, "deleted_at": nil})
	if err != nil {
		return monitoring.ErrUnavailable
	}
	defer func() { _ = cursor.Close(ctx) }()
	point := models.EventPoint{EffectiveAt: event.EffectiveAt, CollectedAt: event.CollectedAt, ObservationID: event.ID, OfferID: event.OfferID}
	for cursor.Next(ctx) {
		var rule models.Rule
		if err := cursor.Decode(&rule); err != nil {
			return monitoring.ErrUnavailable
		}
		if rule.PendingNotification != nil {
			if err := recoverPendingNotification(ctx, w.store, rule, time.Now().UTC().Truncate(time.Millisecond)); err != nil {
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

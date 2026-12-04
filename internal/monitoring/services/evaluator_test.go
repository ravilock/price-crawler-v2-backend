package services

import (
	"context"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestTargetRuleReArmsAndUsesSortedCreationCause(t *testing.T) {
	lower := bson.NewObjectID()
	higher := bson.NewObjectID()
	if higher.Hex() < lower.Hex() {
		lower, higher = higher, lower
	}
	rule := testRule(models.RuleTypeTargetPrice)
	target := int64(19990)
	rule.TargetPriceCents = &target
	at := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	point := models.EventPoint{EffectiveAt: at, CollectedAt: at}
	set := models.BuildPriceSet([]models.PriceOption{
		{OfferID: higher, ObservationID: "obs-higher", CollectedAt: at.Add(-time.Minute), PriceCents: 19990},
		{OfferID: lower, ObservationID: "obs-lower", CollectedAt: at.Add(-time.Minute), PriceCents: 19990},
	})

	evaluation := NewEvaluator(fixedClock{now: at}).Evaluate(rule, point, set, RuleCreateEventKey(rule.ID), bson.NilObjectID)

	require.False(t, evaluation.Armed)
	require.NotNil(t, evaluation.Notification)
	require.Equal(t, lower, evaluation.Notification.CauseOfferID)
	require.Equal(t, []bson.ObjectID{lower, higher}, evaluation.Notification.TiedOfferIDs)
	require.Equal(t, int64(19990), evaluation.Notification.BestPriceCents)

	armed := rule
	armed.Armed = false
	armed.LastEffectiveAt = &point.EffectiveAt
	armed.LastCollectedAt = &point.CollectedAt
	armed.LastEventID = point.ObservationID
	raised := models.BuildPriceSet([]models.PriceOption{
		{OfferID: lower, ObservationID: "obs-raised", CollectedAt: at.Add(time.Minute), PriceCents: 20990},
	})
	later := models.EventPoint{EffectiveAt: at.Add(time.Minute), CollectedAt: at.Add(time.Minute), ObservationID: "obs-raised"}
	raisedResult := NewEvaluator(fixedClock{now: at}).Evaluate(armed, later, raised, "obs-raised", bson.NilObjectID)
	require.True(t, raisedResult.Armed)
	require.Nil(t, raisedResult.Notification)

	armed.Armed = true
	dropped := models.BuildPriceSet([]models.PriceOption{
		{OfferID: lower, ObservationID: "obs-dropped", CollectedAt: at.Add(2 * time.Minute), PriceCents: 19990},
	})
	droppedAt := models.EventPoint{EffectiveAt: at.Add(2 * time.Minute), CollectedAt: at.Add(2 * time.Minute), ObservationID: "obs-dropped"}
	droppedResult := NewEvaluator(fixedClock{now: at}).Evaluate(armed, droppedAt, dropped, "obs-dropped", lower)
	require.False(t, droppedResult.Armed)
	require.NotNil(t, droppedResult.Notification)
	require.Equal(t, lower, droppedResult.Notification.CauseOfferID)
}

func TestPublicationCauseKeepsTriggerOutsideBestOffers(t *testing.T) {
	at := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	best, trigger := bson.NewObjectID(), bson.NewObjectID()
	rule := testRule(models.RuleTypeTargetPrice)
	target := int64(100)
	rule.TargetPriceCents = &target
	point := models.EventPoint{EffectiveAt: at, CollectedAt: at, ObservationID: "event", OfferID: trigger}
	set := models.BuildPriceSet([]models.PriceOption{{OfferID: best, ObservationID: "best", CollectedAt: at, PriceCents: 80}})
	result := NewEvaluator(nil).Evaluate(rule, point, set, point.ObservationID, trigger)
	require.NotNil(t, result.Notification)
	require.Equal(t, trigger, result.Notification.CauseOfferID)
	require.Equal(t, []bson.ObjectID{best}, result.Notification.TiedOfferIDs)
}

func TestPublicationCauseUsesTriggerAmongTiedOffers(t *testing.T) {
	at := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	first, trigger := bson.NewObjectID(), bson.NewObjectID()
	rule := testRule(models.RuleTypeTargetPrice)
	target := int64(100)
	rule.TargetPriceCents = &target
	point := models.EventPoint{EffectiveAt: at, CollectedAt: at, ObservationID: "event", OfferID: trigger}
	set := models.BuildPriceSet([]models.PriceOption{
		{OfferID: first, ObservationID: "first", CollectedAt: at, PriceCents: 80},
		{OfferID: trigger, ObservationID: "event", CollectedAt: at, PriceCents: 80},
	})
	result := NewEvaluator(nil).Evaluate(rule, point, set, point.ObservationID, trigger)
	require.NotNil(t, result.Notification)
	require.Equal(t, trigger, result.Notification.CauseOfferID)
	require.ElementsMatch(t, []bson.ObjectID{first, trigger}, result.Notification.TiedOfferIDs)
}

func TestAnyDropContinuityBoundary(t *testing.T) {
	base := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	reference := int64(10000)
	for _, tc := range []struct {
		name   string
		at     time.Time
		alert  bool
		newRef int64
	}{
		{name: "strictly under 24h", at: base.Add(24*time.Hour - time.Second), alert: true, newRef: 9000},
		{name: "exactly 24h", at: base.Add(24 * time.Hour), alert: false, newRef: 9000},
		{name: "over 24h", at: base.Add(24*time.Hour + time.Second), alert: false, newRef: 9000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rule := testRule(models.RuleTypeAnyDrop)
			rule.ReferencePriceCents = &reference
			rule.ReferenceAt = &base
			eligibleUntil := base.Add(24 * time.Hour)
			rule.EligibleUntil = &eligibleUntil
			set := models.BuildPriceSet([]models.PriceOption{
				{OfferID: bson.NewObjectID(), ObservationID: "obs", CollectedAt: base, PriceCents: 9000},
			})
			point := models.EventPoint{EffectiveAt: tc.at, CollectedAt: tc.at, ObservationID: "obs-2"}
			result := NewEvaluator(fixedClock{now: tc.at}).Evaluate(rule, point, set, "obs-2", bson.NilObjectID)
			if tc.alert {
				require.NotNil(t, result.Notification)
			} else {
				require.Nil(t, result.Notification)
			}
			require.NotNil(t, result.ReferencePriceCents)
			require.Equal(t, tc.newRef, *result.ReferencePriceCents)
		})
	}
}

func TestProductLevelEligibilityKeepsContinuity(t *testing.T) {
	base := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	first := bson.NewObjectID()
	second := bson.NewObjectID()
	set := models.BuildPriceSet([]models.PriceOption{
		{OfferID: first, CollectedAt: base, PriceCents: 10000},
		{OfferID: second, CollectedAt: base.Add(2 * time.Hour), PriceCents: 12000},
	})
	require.Equal(t, base.Add(26*time.Hour), set.EligibleUntil)
	require.Equal(t, int64(10000), set.BestPriceCents)
}

func TestReactivationClearsCooldownAndAllowsImmediateDrop(t *testing.T) {
	base := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	rule := testRule(models.RuleTypeAnyDrop)
	reference := int64(10000)
	rule.ReferencePriceCents = &reference
	rule.ReferenceAt = &base
	eligibleUntil := base.Add(24 * time.Hour)
	rule.EligibleUntil = &eligibleUntil
	// Reactivation cleared last_notified_at, so a drop inside the old window alerts.
	set := models.BuildPriceSet([]models.PriceOption{
		{OfferID: bson.NewObjectID(), ObservationID: "obs", CollectedAt: base, PriceCents: 9000},
	})
	point := models.EventPoint{EffectiveAt: base.Add(time.Hour), CollectedAt: base.Add(time.Hour), ObservationID: "obs-2"}
	result := NewEvaluator(fixedClock{now: point.EffectiveAt}).Evaluate(rule, point, set, "obs-2", bson.NilObjectID)
	require.NotNil(t, result.Notification)
	require.Nil(t, rule.LastNotifiedAt)
}

func TestCreationHealsNewerReactivation(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	period := now.Add(time.Minute)
	owner, monitoringID := bson.NewObjectID(), bson.NewObjectID()
	productID := bson.NewObjectID()
	store := &ruleServiceTestStore{
		records: []models.Record{
			{ID: monitoringID, OwnerID: owner, ProductID: productID, Active: true, LifecycleVersion: 0},
			{ID: monitoringID, OwnerID: owner, ProductID: productID, Active: true, LifecycleVersion: 1, PeriodStartedAt: &period},
		},
	}
	service := NewRuleService(store, NewEvaluator(fixedClock{now: now}), NewDeliveryChannel(store))
	service.SetClock(fixedClock{now: now})

	_, err := service.Create(t.Context(), owner, monitoringID, RuleInput{Type: models.RuleTypeTargetPrice, TargetPriceCents: ptr(int64(19990))})

	require.NoError(t, err)
	require.Equal(t, int64(1), store.syncedVersion)
	require.True(t, store.syncedActive)
	require.NotNil(t, store.syncedPeriod)
	require.Equal(t, period, store.syncedPeriod.UTC())
	require.False(t, store.eligibleCalled, "a reactivated rule waits for the first price of the new period")
}

// TestCreationHealsSameMillisecondReactivation proves that a reactivation that
// shares the created_at millisecond still waits for the next valid price.
func TestCreationHealsSameMillisecondReactivation(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	owner, monitoringID := bson.NewObjectID(), bson.NewObjectID()
	productID := bson.NewObjectID()
	store := &ruleServiceTestStore{
		records: []models.Record{
			{ID: monitoringID, OwnerID: owner, ProductID: productID, Active: true, LifecycleVersion: 0},
			{ID: monitoringID, OwnerID: owner, ProductID: productID, Active: true, LifecycleVersion: 1, PeriodStartedAt: &now},
		},
	}
	service := NewRuleService(store, NewEvaluator(fixedClock{now: now}), NewDeliveryChannel(store))
	service.SetClock(fixedClock{now: now})

	_, err := service.Create(t.Context(), owner, monitoringID, RuleInput{Type: models.RuleTypeTargetPrice, TargetPriceCents: ptr(int64(19990))})

	require.NoError(t, err)
	require.Equal(t, int64(1), store.syncedVersion)
	require.True(t, store.syncedActive)
	require.False(t, store.eligibleCalled, "same-millisecond reactivation must still wait for a new price")
}

// TestCreationHealsEarlierReactivation proves that a reactivation that happened
// before creation leaves the new rule in an ongoing period. The rule evaluates
// immediately at created_at, and its period never starts before creation.
func TestCreationHealsEarlierReactivation(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	earlier := now.Add(-time.Minute)
	owner, monitoringID := bson.NewObjectID(), bson.NewObjectID()
	productID := bson.NewObjectID()
	store := &ruleServiceTestStore{
		records: []models.Record{
			{ID: monitoringID, OwnerID: owner, ProductID: productID, Active: true, LifecycleVersion: 0},
			{ID: monitoringID, OwnerID: owner, ProductID: productID, Active: true, LifecycleVersion: 1, PeriodStartedAt: &earlier},
		},
	}
	service := NewRuleService(store, NewEvaluator(fixedClock{now: now}), NewDeliveryChannel(store))
	service.SetClock(fixedClock{now: now})

	_, err := service.Create(t.Context(), owner, monitoringID, RuleInput{Type: models.RuleTypeTargetPrice, TargetPriceCents: ptr(int64(19990))})

	require.NoError(t, err)
	require.Equal(t, int64(1), store.syncedVersion)
	require.True(t, store.eligibleCalled, "a rule created after reactivation evaluates immediately at created_at")
}

func TestInactiveRuleCreationWaitsForReactivation(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	owner, monitoringID := bson.NewObjectID(), bson.NewObjectID()
	store := &ruleServiceTestStore{
		record: models.Record{ID: monitoringID, OwnerID: owner, ProductID: bson.NewObjectID(), Active: false},
	}
	service := NewRuleService(store, NewEvaluator(fixedClock{now: now}), NewDeliveryChannel(store))
	service.SetClock(fixedClock{now: now})

	rule, err := service.Create(t.Context(), owner, monitoringID, RuleInput{Type: models.RuleTypeTargetPrice, TargetPriceCents: ptr(int64(19990))})

	require.NoError(t, err)
	require.False(t, rule.InitialEvalPending)
	require.False(t, store.eligibleCalled)
	require.True(t, store.flushed)
}

func TestCreationFlushesPendingAudit(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	owner, monitoringID := bson.NewObjectID(), bson.NewObjectID()
	store := &ruleServiceTestStore{
		record: models.Record{ID: monitoringID, OwnerID: owner, ProductID: bson.NewObjectID(), Active: true},
	}
	service := NewRuleService(store, NewEvaluator(fixedClock{now: now}), NewDeliveryChannel(store))
	service.SetClock(fixedClock{now: now})

	_, err := service.Create(t.Context(), owner, monitoringID, RuleInput{Type: models.RuleTypeAnyDrop})

	require.NoError(t, err)
	require.True(t, store.flushed)
	require.Equal(t, RuleCreateEventKey(store.inserted.ID), store.inserted.PendingAudits[0].EventKey)
}

type fixedClock struct{ now time.Time }

func (c fixedClock) Now() time.Time { return c.now }

func testRule(ruleType models.RuleType) models.Rule {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	return models.Rule{
		ID: bson.NewObjectID(), MonitoringID: bson.NewObjectID(), OwnerID: bson.NewObjectID(),
		ProductID: bson.NewObjectID(), Type: ruleType, Armed: true, MonitoringActive: true,
		InitialEvalPending: true, PeriodStartedAt: now, CreatedAt: now, UpdatedAt: now,
	}
}

func ptr[T any](value T) *T { return &value }

type ruleServiceTestStore struct {
	record         models.Record
	records        []models.Record
	getIndex       int
	inserted       models.Rule
	eligibleCalled bool
	flushed        bool
	syncedVersion  int64
	syncedActive   bool
	syncedPeriod   *time.Time
}

func (s *ruleServiceTestStore) Get(context.Context, bson.ObjectID, bson.ObjectID) (models.Record, error) {
	if len(s.records) > 0 {
		record := s.records[s.getIndex]
		if s.getIndex < len(s.records)-1 {
			s.getIndex++
		}
		return record, nil
	}
	return s.record, nil
}
func (s *ruleServiceTestStore) ListRules(context.Context, bson.ObjectID, bson.ObjectID) ([]models.Rule, error) {
	return nil, nil
}
func (s *ruleServiceTestStore) GetRule(context.Context, bson.ObjectID, bson.ObjectID, bson.ObjectID) (models.Rule, error) {
	return s.inserted, nil
}
func (s *ruleServiceTestStore) InsertRule(_ context.Context, rule models.Rule) error {
	s.inserted = rule
	return nil
}
func (s *ruleServiceTestStore) DeleteRule(context.Context, bson.ObjectID, bson.ObjectID, bson.ObjectID, time.Time) (models.Rule, error) {
	return models.Rule{}, monitoring.ErrNotFound
}
func (s *ruleServiceTestStore) FlushRulePendingAudits(context.Context, bson.ObjectID) error {
	s.flushed = true
	return nil
}
func (s *ruleServiceTestStore) SyncRuleLifecycle(_ context.Context, _ bson.ObjectID, active bool, version int64, periodStartedAt *time.Time, _ time.Time) error {
	s.syncedActive = active
	s.syncedVersion = version
	s.syncedPeriod = periodStartedAt
	return nil
}
func (s *ruleServiceTestStore) EligiblePrices(context.Context, bson.ObjectID, models.EventPoint) (models.PriceSet, error) {
	s.eligibleCalled = true
	return models.PriceSet{}, nil
}
func (s *ruleServiceTestStore) ApplyRuleEvaluation(context.Context, models.Rule, models.RuleEvaluation) (bool, error) {
	return true, nil
}
func (s *ruleServiceTestStore) StageRuleNotification(context.Context, models.Rule, models.RuleEvaluation, models.PendingNotification) (bool, error) {
	return true, nil
}
func (s *ruleServiceTestStore) UpsertNotification(context.Context, models.Notification) (models.Notification, error) {
	return models.Notification{}, nil
}
func (s *ruleServiceTestStore) MonitoringByID(context.Context, bson.ObjectID) (models.Record, error) {
	return s.record, nil
}
func (s *ruleServiceTestStore) MarkRuleCommitted(context.Context, bson.ObjectID, string) (bool, error) {
	return true, nil
}
func (s *ruleServiceTestStore) AddCommittedNotification(context.Context, bson.ObjectID, int64, bson.ObjectID) (bool, error) {
	return true, nil
}
func (s *ruleServiceTestStore) MakeNotificationVisible(context.Context, bson.ObjectID) (models.Notification, error) {
	return models.Notification{}, nil
}
func (s *ruleServiceTestStore) RemoveCommittedNotification(context.Context, bson.ObjectID, bson.ObjectID) error {
	return nil
}
func (s *ruleServiceTestStore) ClearPendingNotification(context.Context, bson.ObjectID, string, bson.ObjectID) error {
	return nil
}
func (s *ruleServiceTestStore) RemoveStagingNotification(context.Context, bson.ObjectID, bson.ObjectID, string) error {
	return nil
}
func (s *ruleServiceTestStore) RepairRuleLifecycle(context.Context, bson.ObjectID, bson.ObjectID, string, bool, int64, *time.Time, time.Time) error {
	return nil
}

func TestEventObservationExpiredUsesStrictEffectiveTime(t *testing.T) {
	collected := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name    string
		point   models.EventPoint
		expired bool
	}{
		{"valid under 24h", models.EventPoint{CollectedAt: collected, EffectiveAt: collected.Add(23*time.Hour + 59*time.Minute + 59*time.Second)}, false},
		{"expired at exactly 24h", models.EventPoint{CollectedAt: collected, EffectiveAt: collected.Add(24 * time.Hour)}, true},
		{"expired after 24h", models.EventPoint{CollectedAt: collected, EffectiveAt: collected.Add(24*time.Hour + time.Second)}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.expired, EventObservationExpired(tc.point))
		})
	}
}

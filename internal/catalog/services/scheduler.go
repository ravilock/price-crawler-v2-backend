package services

import (
	"context"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"

	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	defaultScanBatch         = 100
	defaultDiscoveryInterval = 24 * time.Hour
	defaultCollectionRefresh = 6 * time.Hour
)

type discoveryScheduleStore interface {
	DueDiscovery(context.Context, time.Time, int) ([]models.SourceRecord, error)
	SetDiscoveryDue(context.Context, string, string, time.Time, time.Time) error
}

type offerScheduleStore interface {
	DueOffers(context.Context, time.Time, int) ([]models.OfferRecord, error)
	AdvanceOfferDue(context.Context, bson.ObjectID, time.Time, time.Time) (bool, error)
}

type jobEnqueuer interface {
	Enqueue(context.Context, models.JobIntent, string) (models.CollectionJob, bool, error)
	OpenForTarget(context.Context, string, string) (models.CollectionJob, bool, error)
}

// Scheduler runs the two one-shot scans. Each scan selects due work in bounded
// batches, saves one intent, and hands the delivery to the dispatcher.
type Scheduler struct {
	discovery          discoveryScheduleStore
	offers             offerScheduleStore
	jobs               jobEnqueuer
	dispatch           *JobDispatcher
	now                func() time.Time
	batch              int
	discoveryInterval  time.Duration
	collectionInterval time.Duration
}

func NewScheduler(discovery discoveryScheduleStore, offers offerScheduleStore, jobs jobEnqueuer, dispatch *JobDispatcher) *Scheduler {
	return &Scheduler{
		discovery: discovery, offers: offers, jobs: jobs, dispatch: dispatch,
		now: func() time.Time { return time.Now().UTC() }, batch: defaultScanBatch,
		discoveryInterval: defaultDiscoveryInterval, collectionInterval: defaultCollectionRefresh,
	}
}

// ScanDiscovery selects sources with an active approval and a due discovery
// time. It saves one discovery intent with the current mode and sends its ID.
func (s *Scheduler) ScanDiscovery(ctx context.Context) (int, error) {
	now := s.now()
	sources, err := s.discovery.DueDiscovery(ctx, now, s.batch)
	if err != nil {
		return 0, err
	}
	sent := 0
	for _, source := range sources {
		if _, open, err := s.jobs.OpenForTarget(ctx, models.JobOperationDiscovery, source.ID); err != nil {
			return sent, err
		} else if open {
			// Keep the existing intent and its recurring schedule.
			continue
		}
		next := now.Add(s.discoveryInterval)
		if source.ApprovalID == "" || (source.DiscoveryMode != models.DiscoveryModeCategory && source.DiscoveryMode != models.DiscoveryModeStoreWide) || len(source.EntryURLs) == 0 {
			if err := s.discovery.SetDiscoveryDue(ctx, source.ID, source.ApprovalID, next, now); err != nil {
				return sent, err
			}
			continue
		}
		cycle, err := newUUID()
		if err != nil {
			return sent, err
		}
		job, created, err := s.jobs.Enqueue(ctx, models.JobIntent{
			ID: cycle, Operation: models.JobOperationDiscovery, Target: source.ID,
			DueAt: now, Origins: []string{"schedule"}, ApprovalID: source.ApprovalID, DiscoveryMode: source.DiscoveryMode,
		}, cycle)
		if err != nil {
			return sent, err
		}
		if !created {
			continue
		}
		if err := s.discovery.SetDiscoveryDue(ctx, source.ID, source.ApprovalID, next, now); err != nil {
			return sent, err
		}
		sent++
		// A failed send stays pending; the worker recovery scan sends it later.
		if s.dispatch != nil {
			_, _ = s.dispatch.DispatchJob(ctx, job)
		}
	}
	return sent, nil
}

// ScanOffers selects active offers due for first retrieval or a six-hour
// refresh. It saves one retrieval intent and sends its ID.
func (s *Scheduler) ScanOffers(ctx context.Context) (int, error) {
	now := s.now()
	offers, err := s.offers.DueOffers(ctx, now, s.batch)
	if err != nil {
		return 0, err
	}
	sent := 0
	for _, offer := range offers {
		if _, open, err := s.jobs.OpenForTarget(ctx, models.JobOperationOfferCollection, offer.ID.Hex()); err != nil {
			return sent, err
		} else if open {
			// Keep the existing intent and its recurring schedule.
			continue
		}
		cycle, err := newUUID()
		if err != nil {
			return sent, err
		}
		job, created, err := s.jobs.Enqueue(ctx, models.JobIntent{
			ID: cycle, Operation: models.JobOperationOfferCollection, Target: offer.ID.Hex(),
			DueAt: now, Origins: []string{"schedule"},
		}, cycle)
		if err != nil {
			return sent, err
		}
		if !created {
			continue
		}
		next := now.Add(s.collectionInterval)
		if _, err := s.offers.AdvanceOfferDue(ctx, offer.ID, next, now); err != nil {
			return sent, err
		}
		sent++
		// A failed send stays pending; the worker recovery scan sends it later.
		if s.dispatch != nil {
			_, _ = s.dispatch.DispatchJob(ctx, job)
		}
	}
	return sent, nil
}

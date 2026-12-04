package services

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// jobIntentStore is the durable cycle store the job service owns.
type jobIntentStore interface {
	Enqueue(context.Context, models.JobIntent, string) (models.CollectionJob, bool, error)
	Job(context.Context, string) (models.CollectionJob, error)
	ListJobs(context.Context, catalog.JobListQuery, time.Time) ([]models.CollectionJob, *string, error)
}

// jobOfferStore is the offer state the job service owns.
type jobOfferStore interface {
	FindOfferByID(context.Context, bson.ObjectID) (models.OfferRecord, error)
	FindActiveSource(context.Context, string) (models.SourceRecord, error)
	ActivateOffer(context.Context, bson.ObjectID, time.Time) (bool, error)
	ClearOfferPause(context.Context, bson.ObjectID, time.Time) (bool, error)
	RecordReactivation(context.Context, bson.ObjectID, string, time.Time) error
	AdvanceOfferDue(context.Context, bson.ObjectID, time.Time, time.Time) (bool, error)
}

// JobService backs the manual collection, job status, and reactivation routes.
type JobService struct {
	jobs     jobIntentStore
	offers   jobOfferStore
	capacity *OfferCapacityService
	dispatch *JobDispatcher
	now      func() time.Time
}

func NewJobService(jobs jobIntentStore, offers jobOfferStore, capacity *OfferCapacityService, dispatch *JobDispatcher) *JobService {
	return &JobService{jobs: jobs, offers: offers, capacity: capacity, dispatch: dispatch, now: func() time.Time { return time.Now().UTC() }}
}

// RequestOfferJob saves one manual retrieval intent and maps the client key to
// it. A repeated key returns the same cycle.
func (s *JobService) RequestOfferJob(ctx context.Context, rawOfferID, requestKey string) (catalog.CollectionJobView, bool, error) {
	offerID, err := bson.ObjectIDFromHex(rawOfferID)
	if err != nil || !observationID.MatchString(requestKey) {
		return catalog.CollectionJobView{}, false, catalog.ErrInvalidInput
	}
	offer, err := s.offers.FindOfferByID(ctx, offerID)
	if err != nil {
		return catalog.CollectionJobView{}, false, err
	}
	if !offer.Active {
		return catalog.CollectionJobView{}, false, catalog.ErrOfferNotFound
	}
	job, created, err := s.jobs.Enqueue(ctx, models.JobIntent{
		ID: requestKey, Operation: models.JobOperationOfferCollection, Target: offerID.Hex(),
		DueAt: s.now(), Origins: []string{"manual"},
	}, requestKey)
	if err != nil {
		if errors.Is(err, models.ErrJobConflict) || errors.Is(err, models.ErrRequestKeyConflict) {
			return catalog.CollectionJobView{}, false, models.ErrRequestKeyConflict
		}
		return catalog.CollectionJobView{}, false, err
	}
	if job.Target != offerID.Hex() {
		return catalog.CollectionJobView{}, false, models.ErrRequestKeyConflict
	}
	// The durable cycle start sets the six-hour refresh (FR-005). Using the
	// saved start keeps a repeated key idempotent and repairs a lost update.
	if job.RetryAt.IsZero() {
		if _, err := s.offers.AdvanceOfferDue(ctx, offerID, job.DueAt.Add(defaultCollectionRefresh), s.now()); err != nil {
			return catalog.CollectionJobView{}, created, err
		}
	}
	if created && s.dispatch != nil {
		// A failed send stays pending for the worker recovery scan.
		_, _ = s.dispatch.DispatchJob(ctx, job)
	}
	return collectionJobView(job, s.now()), created, nil
}

// JobStatus reads one saved cycle. A read causes zero writes and zero store
// requests.
func (s *JobService) JobStatus(ctx context.Context, jobID string) (catalog.CollectionJobView, error) {
	job, err := s.jobs.Job(ctx, jobID)
	if err != nil {
		if errors.Is(err, models.ErrRecordMissing) {
			return catalog.CollectionJobView{}, catalog.ErrNotFound
		}
		return catalog.CollectionJobView{}, err
	}
	return collectionJobView(job, s.now()), nil
}

// ListJobs returns one page of the operator job list. The filters use the same
// predicates as the dashboard counts.
func (s *JobService) ListJobs(ctx context.Context, query catalog.JobListQuery) (catalog.JobPage, error) {
	if query.Status != "" && !isOperatorJobStatus(query.Status) {
		return catalog.JobPage{}, catalog.ErrInvalidInput
	}
	if query.Operation != "" && !isOperatorJobOperation(query.Operation) {
		return catalog.JobPage{}, catalog.ErrInvalidInput
	}
	now := s.now()
	jobs, next, err := s.jobs.ListJobs(ctx, query, now)
	if err != nil {
		return catalog.JobPage{}, err
	}
	page := catalog.JobPage{Items: []catalog.CollectionJobView{}, NextCursor: next}
	for _, job := range jobs {
		page.Items = append(page.Items, collectionJobView(job, now))
	}
	return page, nil
}

func isOperatorJobOperation(operation string) bool {
	switch operation {
	case "category_discovery", "store_wide_discovery", "product_retrieval":
		return true
	default:
		return false
	}
}

func isOperatorJobStatus(status string) bool {
	switch status {
	case models.JobStatusPending, models.JobStatusProcessing, models.JobStatusRetryWait, models.JobStatusCompleted, models.JobStatusFailed:
		return true
	default:
		return false
	}
}

// ReactivateOffer clears a pause or reactivates an inactive offer. The current
// capacity limit applies to an inactive offer, and the reason is recorded.
func (s *JobService) ReactivateOffer(ctx context.Context, rawOfferID, reason string) error {
	if strings.TrimSpace(reason) == "" {
		return catalog.ErrInvalidInput
	}
	offerID, err := bson.ObjectIDFromHex(rawOfferID)
	if err != nil {
		return catalog.ErrInvalidInput
	}
	offer, err := s.offers.FindOfferByID(ctx, offerID)
	if err != nil {
		return err
	}
	if offer.Paused {
		if _, err := s.offers.ClearOfferPause(ctx, offerID, s.now()); err != nil {
			return err
		}
		return s.offers.RecordReactivation(ctx, offerID, reason, s.now())
	}
	if offer.Active {
		return nil
	}
	source, err := s.offers.FindActiveSource(ctx, offer.SourceID)
	if err != nil {
		return err
	}
	if s.capacity == nil {
		return catalog.ErrOfferLimit
	}
	lease, err := s.capacity.Reserve(ctx, source.ID, source.Limit)
	if err != nil {
		return err
	}
	matched, err := s.offers.ActivateOffer(ctx, offerID, s.now())
	if err != nil || !matched {
		_ = lease.Release(context.Background())
		if err != nil {
			return err
		}
		return catalog.ErrOfferNotFound
	}
	if err := lease.Commit(ctx); err != nil {
		return err
	}
	return s.offers.RecordReactivation(ctx, offerID, reason, s.now())
}

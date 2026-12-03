//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	catalogrepositories "github.com/ravilock/price-crawler-v2-backend/internal/catalog/repositories"
	catalogservices "github.com/ravilock/price-crawler-v2-backend/internal/catalog/services"
	"github.com/ravilock/price-crawler-v2-backend/internal/httpapi"
	"github.com/ravilock/price-crawler-v2-backend/internal/identity"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// recordingPublisher is a deterministic job transport for the host suite.
type recordingPublisher struct {
	mu   sync.Mutex
	sent []publishedJob
	fail bool
}

type publishedJob struct{ key, id string }

func (p *recordingPublisher) Publish(_ context.Context, key, id string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fail {
		return errors.New("broker unavailable")
	}
	p.sent = append(p.sent, publishedJob{key: key, id: id})
	return nil
}

func (p *recordingPublisher) setFail(fail bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.fail = fail
}

func (p *recordingPublisher) drain() []publishedJob {
	p.mu.Lock()
	defer p.mu.Unlock()
	sent := p.sent
	p.sent = nil
	return sent
}

type jobStack struct {
	db         *mongo.Database
	sourceID   string
	storeURL   string
	publisher  *recordingPublisher
	dispatcher *catalogservices.JobDispatcher
	scheduler  *catalogservices.Scheduler
	jobs       *catalogrepositories.Jobs
	offers     *catalogrepositories.PublicStore
	collection *catalogservices.CollectionService
	discovery  *catalogservices.DiscoveryService
	jobService *catalogservices.JobService
}

// jobPublisher is the minimal publish surface a dispatcher needs. It matches
// the unexported interface in the services package.
type jobPublisher interface {
	Publish(context.Context, string, string) error
}

func newJobStack(t *testing.T, sourceID string) *jobStack {
	t.Helper()
	publisher := &recordingPublisher{}
	stack := newJobStackWithPublisher(t, sourceID, publisher)
	stack.publisher = publisher
	return stack
}

// newJobStackWithPublisher builds the job stack around a chosen publisher so
// the end-to-end test can share one in-process queue across two workers.
func newJobStackWithPublisher(t *testing.T, sourceID string, publisher jobPublisher) *jobStack {
	t.Helper()
	db := catalogAdmin(t)
	storeURL := requiredSetting(t, "CATALOG_STORE_URL")
	t.Cleanup(func() { cleanupJobStack(db, sourceID) })
	cleanupJobStack(db, sourceID)
	_, err := db.Collection("catalog_sources").InsertOne(t.Context(), bson.M{
		"_id": sourceID, "scope": "test", "host": "127.0.0.1", "store_name": "Controlled",
		"category": "controlled", "allowed_paths": bson.A{"/offer/1", "/offer/2", "/categories/printing"},
		"allowed_query_parameters": bson.A{}, "sample_urls": bson.A{storeURL + "/offer/1"},
		"data_use": "test", "retention_days": int32(30), "block_policy": "stop", "active": true,
		"minimum_interval_seconds": int32(10), "active_offer_limit": int32(100),
		"redirect_hosts": bson.A{}, "adapter_version": "test", "approval_id": "approval-1",
		"discovery_mode": "category", "entry_urls": bson.A{storeURL + "/categories/printing"},
	})
	require.NoError(t, err)
	jobs := catalogrepositories.NewJobs(db)
	offers := catalogrepositories.NewPublicStore(db)
	capacity := catalogservices.NewOfferCapacity(catalogrepositories.NewOfferCapacity(db))
	require.NoError(t, capacity.Recover(t.Context()))
	dispatcher := catalogservices.NewJobDispatcher(jobs, publisher)
	scheduler := catalogservices.NewScheduler(catalogrepositories.NewSchedule(db), offers, jobs, dispatcher)
	collection := catalogservices.NewCollectionService(catalogrepositories.NewCollection(db), catalogrepositories.NewSource(db), catalogrepositories.NewPublication(db, nil), catalogrepositories.NewDomainAdmission(db)).WithJobs(jobs, offers)
	discovery := catalogservices.NewDiscoveryService(offers, jobs, catalogrepositories.NewSource(db), catalogrepositories.NewDomainAdmission(db), capacity)
	jobService := catalogservices.NewJobService(jobs, offers, capacity, dispatcher)
	return &jobStack{
		db: db, sourceID: sourceID, storeURL: storeURL, dispatcher: dispatcher,
		scheduler: scheduler, jobs: jobs, offers: offers, collection: collection, discovery: discovery, jobService: jobService,
	}
}

// cleanupJobStack removes every record the host job tests create for a source.
func cleanupJobStack(db *mongo.Database, sourceID string) {
	ctx := context.Background()
	var offers []struct {
		ID bson.ObjectID `bson:"_id"`
	}
	if cursor, err := db.Collection("catalog_offers").Find(ctx, bson.M{"source_id": sourceID}); err == nil {
		_ = cursor.All(ctx, &offers)
		_ = cursor.Close(ctx)
	}
	offerIDs := make([]bson.ObjectID, 0, len(offers))
	for _, offer := range offers {
		offerIDs = append(offerIDs, offer.ID)
	}
	targets := bson.A{sourceID}
	for _, id := range offerIDs {
		targets = append(targets, id.Hex())
	}
	var jobs []struct {
		ID string `bson:"_id"`
	}
	if cursor, err := db.Collection("catalog_jobs").Find(ctx, bson.M{"target": bson.M{"$in": targets}}); err == nil {
		_ = cursor.All(ctx, &jobs)
		_ = cursor.Close(ctx)
	}
	jobIDs := make([]string, 0, len(jobs))
	for _, job := range jobs {
		jobIDs = append(jobIDs, job.ID)
	}
	_, _ = db.Collection("catalog_jobs").DeleteMany(ctx, bson.M{"target": bson.M{"$in": targets}})
	_, _ = db.Collection("catalog_request_keys").DeleteMany(ctx, bson.M{"target": bson.M{"$in": targets}})
	_, _ = db.Collection("price_observations").DeleteMany(ctx, bson.M{"offer_id": bson.M{"$in": offerIDs}})
	_, _ = db.Collection("offer_publications").DeleteMany(ctx, bson.M{"offer_id": bson.M{"$in": offerIDs}})
	_, _ = db.Collection("collection_attempts").DeleteMany(ctx, bson.M{"offer_id": bson.M{"$in": offerIDs}})
	_, _ = db.Collection("collection_evidence").DeleteMany(ctx, bson.M{"_id": bson.M{"$in": jobIDs}})
	_, _ = db.Collection("catalog_offers").DeleteMany(ctx, bson.M{"source_id": sourceID})
	_, _ = db.Collection("discovery_schedules").DeleteMany(ctx, bson.M{"_id": sourceID})
	_, _ = db.Collection("source_offer_capacity").DeleteMany(ctx, bson.M{"_id": sourceID})
	_, _ = db.Collection("source_request_state").DeleteMany(ctx, bson.M{})
	_, _ = db.Collection("domain_request_state").DeleteMany(ctx, bson.M{})
	_, _ = db.Collection("catalog_sources").DeleteMany(ctx, bson.M{"_id": sourceID})
}

func (s *jobStack) resetAdmission(t *testing.T) {
	t.Helper()
	_, err := s.db.Collection("source_request_state").DeleteMany(t.Context(), bson.M{})
	require.NoError(t, err)
	_, err = s.db.Collection("domain_request_state").DeleteMany(t.Context(), bson.M{})
	require.NoError(t, err)
}

func (s *jobStack) insertProductOffer(t *testing.T, offerID bson.ObjectID, path string, link bool) {
	t.Helper()
	productID := bson.NewObjectID()
	now := time.Now().UTC()
	_, err := s.db.Collection("product_identities").InsertOne(t.Context(), bson.M{
		"_id": productID, "title_normalized": "controlled offer", "gtin": "00012345600012",
		"variant": bson.M{"description": "blue"}, "packaging": bson.M{"description": "single", "unit_count": int32(1)},
		"created_at": now, "updated_at": now,
	})
	require.NoError(t, err)
	document := bson.M{
		"_id": offerID, "source_id": s.sourceID, "normalized_url": s.storeURL + path,
		"active": true, "next_due_at": now.Add(-time.Minute), "created_at": now, "updated_at": now,
	}
	if link {
		document["link"] = bson.M{"product_id": productID, "evidence_method": "gtin", "evidence_reference": "test", "actor_id": bson.NewObjectID(), "verified_at": now, "gtin": "00012345600012"}
	}
	_, err = s.db.Collection("catalog_offers").InsertOne(t.Context(), document)
	require.NoError(t, err)
}

func (s *jobStack) controlled(t *testing.T, path string, body string) {
	t.Helper()
	response, err := http.Post(s.storeURL+"/control", "application/json", strings.NewReader(body))
	require.NoError(t, err)
	defer func() { _ = response.Body.Close() }()
	require.Equal(t, http.StatusOK, response.StatusCode)
}

func (s *jobStack) requests(t *testing.T, path string) int {
	t.Helper()
	response, err := http.Get(s.storeURL + "/control/requests")
	require.NoError(t, err)
	defer func() { _ = response.Body.Close() }()
	var counts map[string]int
	require.NoError(t, json.NewDecoder(response.Body).Decode(&counts))
	return counts[path]
}

func (s *jobStack) openJob(t *testing.T, operation, target string) models.CollectionJob {
	t.Helper()
	job, ok, err := s.jobs.OpenForTarget(t.Context(), operation, target)
	require.NoError(t, err)
	require.True(t, ok)
	return job
}

func (s *jobStack) makeJobDue(t *testing.T, jobID string) {
	t.Helper()
	_, err := s.db.Collection("catalog_jobs").UpdateOne(t.Context(), bson.M{"_id": jobID},
		bson.M{"$set": bson.M{"due_at": time.Now().UTC().Add(-time.Second), "dispatch_state": models.JobDispatchPending},
			"$unset": bson.M{"claim_token": "", "lease_expires_at": ""}})
	require.NoError(t, err)
}

func (s *jobStack) makeOfferDue(t *testing.T, offerID bson.ObjectID) {
	t.Helper()
	_, err := s.db.Collection("catalog_offers").UpdateOne(t.Context(), bson.M{"_id": offerID},
		bson.M{"$set": bson.M{"next_due_at": time.Now().UTC().Add(-time.Minute)}})
	require.NoError(t, err)
}

func TestCollectionScanDispatchesBothRoutingKeys(t *testing.T) {
	stack := newJobStack(t, "jobs-scan")
	offerID := bson.NewObjectID()
	stack.insertProductOffer(t, offerID, "/offer/1", true)
	stack.resetAdmission(t)

	sent, err := stack.scheduler.ScanOffers(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, sent)
	sent, err = stack.scheduler.ScanDiscovery(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, sent)

	messages := stack.publisher.drain()
	require.Len(t, messages, 2)
	keys := map[string]bool{}
	for _, message := range messages {
		keys[message.key] = true
	}
	require.True(t, keys[catalogservices.JobRoutingOffer])
	require.True(t, keys[catalogservices.JobRoutingDiscovery])

	// A missed tick cannot create a second intent: the due time advanced.
	sent, err = stack.scheduler.ScanOffers(t.Context())
	require.NoError(t, err)
	require.Zero(t, sent)
	sent, err = stack.scheduler.ScanDiscovery(t.Context())
	require.NoError(t, err)
	require.Zero(t, sent)
}

func TestCollectionJobRetrievalRefreshAndRedelivery(t *testing.T) {
	stack := newJobStack(t, "jobs-retrieve")
	offerID := bson.NewObjectID()
	stack.insertProductOffer(t, offerID, "/offer/1", true)
	stack.resetAdmission(t)

	_, err := stack.scheduler.ScanOffers(t.Context())
	require.NoError(t, err)
	job := stack.openJob(t, models.JobOperationOfferCollection, offerID.Hex())
	before := stack.requests(t, "/offer/1")
	view, err := stack.collection.RunOfferJob(t.Context(), job.ID)
	require.NoError(t, err)
	require.Equal(t, models.JobStatusCompleted, view.Status)
	require.Equal(t, models.JobOutcomePublished, view.Outcome)
	require.Equal(t, 1, stack.requests(t, "/offer/1")-before)

	var observation struct {
		Price        *int64 `bson:"price_cents"`
		Availability string `bson:"availability"`
	}
	require.NoError(t, stack.db.Collection("price_observations").FindOne(t.Context(), bson.M{"_id": job.ID}).Decode(&observation))
	require.NotNil(t, observation.Price)
	require.EqualValues(t, 10000, *observation.Price)
	require.Equal(t, "available", observation.Availability)

	// The recurring due time is six hours after the cycle start.
	stored, err := stack.offers.FindOfferByID(t.Context(), offerID)
	require.NoError(t, err)
	require.WithinDuration(t, time.Now().UTC().Add(6*time.Hour), stored.NextDue, 2*time.Minute)

	// Redelivery of the same cycle causes no second store request or observation.
	stack.makeJobDue(t, job.ID)
	redelivered, err := stack.collection.RunOfferJob(t.Context(), job.ID)
	require.NoError(t, err)
	require.Equal(t, models.JobStatusCompleted, redelivered.Status)
	count, err := stack.db.Collection("price_observations").CountDocuments(t.Context(), bson.M{"_id": job.ID})
	require.NoError(t, err)
	require.EqualValues(t, 1, count)

	// A refresh cycle collects a new observation once the offer is due again.
	_, err = stack.db.Collection("catalog_offers").UpdateOne(t.Context(), bson.M{"_id": offerID}, bson.M{"$set": bson.M{"next_due_at": time.Now().UTC().Add(-time.Minute)}})
	require.NoError(t, err)
	stack.resetAdmission(t)
	sent, err := stack.scheduler.ScanOffers(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, sent)
	refresh := stack.openJob(t, models.JobOperationOfferCollection, offerID.Hex())
	require.NotEqual(t, job.ID, refresh.ID)
	refreshed, err := stack.collection.RunOfferJob(t.Context(), refresh.ID)
	require.NoError(t, err)
	require.Equal(t, models.JobStatusCompleted, refreshed.Status)
}

func TestCollectionManualJobCoalescing(t *testing.T) {
	stack := newJobStack(t, "jobs-manual")
	offerID := bson.NewObjectID()
	stack.insertProductOffer(t, offerID, "/offer/1", true)
	stack.resetAdmission(t)
	key := "60000000-0000-4000-8000-000000000001"

	first, created, err := stack.jobService.RequestOfferJob(t.Context(), offerID.Hex(), key)
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, models.JobStatusPending, first.Status)
	stack.publisher.drain()

	// A repeated key reuses the same cycle and sends no second message.
	second, created, err := stack.jobService.RequestOfferJob(t.Context(), offerID.Hex(), key)
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, first.ID, second.ID)
	require.Empty(t, stack.publisher.drain())

	// Running the manual cycle publishes an observation and advances the due time.
	view, err := stack.collection.RunOfferJob(t.Context(), first.ID)
	require.NoError(t, err)
	require.Equal(t, models.JobStatusCompleted, view.Status)
	stored, err := stack.offers.FindOfferByID(t.Context(), offerID)
	require.NoError(t, err)
	require.WithinDuration(t, time.Now().UTC().Add(6*time.Hour), stored.NextDue, 2*time.Minute)

	status, err := stack.jobService.JobStatus(t.Context(), first.ID)
	require.NoError(t, err)
	require.Equal(t, models.JobStatusCompleted, status.Status)
	require.Equal(t, offerID.Hex(), status.OfferID)
	require.Equal(t, "product_retrieval", status.Operation)
}

func TestCollectionJobRetryAndLimit(t *testing.T) {
	stack := newJobStack(t, "jobs-retry")
	offerID := bson.NewObjectID()
	stack.insertProductOffer(t, offerID, "/offer/1", true)
	stack.resetAdmission(t)
	stack.controlled(t, "/offer/1", `{"path":"/offer/1","status":429,"retry_after":"5"}`)
	t.Cleanup(func() { stack.controlled(t, "/offer/1", `{"path":"/offer/1","status":0,"retry_after":""}`) })

	_, err := stack.scheduler.ScanOffers(t.Context())
	require.NoError(t, err)
	job := stack.openJob(t, models.JobOperationOfferCollection, offerID.Hex())

	view, err := stack.collection.RunOfferJob(t.Context(), job.ID)
	require.NoError(t, err)
	require.Equal(t, models.JobStatusRetryWait, view.Status)
	require.NotNil(t, view.RetryAt)
	require.True(t, view.RetryAt.After(time.Now().UTC()))

	// The failure count does not increase for an open retry.
	stored, err := stack.offers.FindOfferByID(t.Context(), offerID)
	require.NoError(t, err)
	require.EqualValues(t, 0, stored.ConsecutiveFailures)
	require.False(t, stored.Paused)

	// The retry budget ends the cycle after the fourth store request.
	attempts := 1
	for {
		stack.resetAdmission(t)
		stack.makeJobDue(t, job.ID)
		view, err = stack.collection.RunOfferJob(t.Context(), job.ID)
		require.NoError(t, err)
		attempts++
		if view.Status == models.JobStatusFailed {
			break
		}
		require.Equal(t, models.JobStatusRetryWait, view.Status)
		require.LessOrEqual(t, attempts, 4)
	}
	require.Equal(t, 4, attempts)
	require.Equal(t, models.JobStatusFailed, view.Status)
}

func TestCollectionJobTemporaryErrorsAndRetryAfter(t *testing.T) {
	stack := newJobStack(t, "jobs-temporary")
	offerID := bson.NewObjectID()
	stack.insertProductOffer(t, offerID, "/offer/1", true)
	stack.resetAdmission(t)
	t.Cleanup(func() {
		stack.controlled(t, "/offer/1", `{"path":"/offer/1","status":0,"retry_after":"","captcha":false}`)
	})

	for _, body := range []string{
		`{"path":"/offer/1","status":503}`,
		`{"path":"/offer/1","status":503,"retry_after":"120"}`,
	} {
		stack.controlled(t, "/offer/1", body)
		stack.resetAdmission(t)
		_, err := stack.db.Collection("catalog_jobs").DeleteMany(t.Context(), bson.M{})
		require.NoError(t, err)
		stack.makeOfferDue(t, offerID)
		_, err = stack.scheduler.ScanOffers(t.Context())
		require.NoError(t, err)
		job := stack.openJob(t, models.JobOperationOfferCollection, offerID.Hex())
		view, err := stack.collection.RunOfferJob(t.Context(), job.ID)
		require.NoError(t, err)
		require.Equal(t, models.JobStatusRetryWait, view.Status)
		require.NotNil(t, view.RetryAt)
		if strings.Contains(body, "120") {
			require.True(t, view.RetryAt.After(time.Now().UTC().Add(100*time.Second)))
		}
	}
}

func TestCollectionJobPauseAndClearance(t *testing.T) {
	stack := newJobStack(t, "jobs-pause")
	offerID := bson.NewObjectID()
	stack.insertProductOffer(t, offerID, "/offer/1", true)
	stack.resetAdmission(t)
	t.Cleanup(func() {
		stack.controlled(t, "/offer/1", `{"path":"/offer/1","status":0,"retry_after":"","captcha":false}`)
	})

	stack.controlled(t, "/offer/1", `{"path":"/offer/1","status":403}`)
	_, err := stack.scheduler.ScanOffers(t.Context())
	require.NoError(t, err)
	job := stack.openJob(t, models.JobOperationOfferCollection, offerID.Hex())
	view, err := stack.collection.RunOfferJob(t.Context(), job.ID)
	require.NoError(t, err)
	require.Equal(t, models.JobStatusFailed, view.Status)
	stored, err := stack.offers.FindOfferByID(t.Context(), offerID)
	require.NoError(t, err)
	require.True(t, stored.Paused)

	// Only the operator clears the pause.
	require.NoError(t, stack.jobService.ReactivateOffer(t.Context(), offerID.Hex(), "reviewed the block"))
	cleared, err := stack.offers.FindOfferByID(t.Context(), offerID)
	require.NoError(t, err)
	require.False(t, cleared.Paused)
}

func TestCollectionJobPausesAfterFiveFailures(t *testing.T) {
	stack := newJobStack(t, "jobs-threshold")
	offerID := bson.NewObjectID()
	stack.insertProductOffer(t, offerID, "/offer/1", true)
	stack.resetAdmission(t)
	stack.controlled(t, "/offer/1", `{"path":"/offer/1","status":404}`)
	t.Cleanup(func() { stack.controlled(t, "/offer/1", `{"path":"/offer/1","status":0,"retry_after":""}`) })

	for failure := 1; failure <= 5; failure++ {
		stack.resetAdmission(t)
		_, err := stack.db.Collection("catalog_jobs").DeleteMany(t.Context(), bson.M{})
		require.NoError(t, err)
		stack.makeOfferDue(t, offerID)
		_, err = stack.scheduler.ScanOffers(t.Context())
		require.NoError(t, err)
		job := stack.openJob(t, models.JobOperationOfferCollection, offerID.Hex())
		view, err := stack.collection.RunOfferJob(t.Context(), job.ID)
		require.NoError(t, err)
		if failure < 5 {
			require.Equal(t, models.JobStatusFailed, view.Status)
			require.Equal(t, models.JobOutcomeFailed, view.Outcome)
		} else {
			require.Equal(t, models.JobOutcomePaused, view.Outcome)
		}
	}
	stored, err := stack.offers.FindOfferByID(t.Context(), offerID)
	require.NoError(t, err)
	require.True(t, stored.Paused)
}

func TestCollectionJobPolicyChangeStopsBeforeRequest(t *testing.T) {
	stack := newJobStack(t, "jobs-policy")
	offerID := bson.NewObjectID()
	stack.insertProductOffer(t, offerID, "/offer/1", true)
	stack.resetAdmission(t)
	_, err := stack.scheduler.ScanOffers(t.Context())
	require.NoError(t, err)
	job := stack.openJob(t, models.JobOperationOfferCollection, offerID.Hex())

	// A stricter policy removes the source before store access.
	_, err = stack.db.Collection("catalog_sources").UpdateOne(t.Context(), bson.M{"_id": stack.sourceID}, bson.M{"$set": bson.M{"active": false}})
	require.NoError(t, err)
	before := stack.requests(t, "/offer/1")
	view, err := stack.collection.RunOfferJob(t.Context(), job.ID)
	require.NoError(t, err)
	require.Equal(t, models.JobOutcomePaused, view.Outcome)
	require.Equal(t, before, stack.requests(t, "/offer/1"))
	stored, err := stack.offers.FindOfferByID(t.Context(), offerID)
	require.NoError(t, err)
	require.True(t, stored.Paused)
}

func TestCollectionJobRecoveryAndDispatchFailure(t *testing.T) {
	stack := newJobStack(t, "jobs-recovery")
	offerID := bson.NewObjectID()
	stack.insertProductOffer(t, offerID, "/offer/1", true)
	stack.resetAdmission(t)

	// A broker outage leaves the saved cycle unsent for recovery.
	stack.publisher.setFail(true)
	sent, err := stack.scheduler.ScanOffers(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, sent)
	job := stack.openJob(t, models.JobOperationOfferCollection, offerID.Hex())
	stored, err := stack.jobs.Job(t.Context(), job.ID)
	require.NoError(t, err)
	require.Equal(t, models.JobDispatchPending, stored.DispatchState)

	stack.publisher.setFail(false)
	sent, err = stack.dispatcher.DispatchDue(t.Context(), 100)
	require.NoError(t, err)
	require.Equal(t, 1, sent)
	stored, err = stack.jobs.Job(t.Context(), job.ID)
	require.NoError(t, err)
	require.Equal(t, models.JobDispatchSent, stored.DispatchState)

	// A stale claim is reset and redelivered by recovery.
	_, err = stack.db.Collection("catalog_jobs").UpdateOne(t.Context(), bson.M{"_id": job.ID},
		bson.M{"$set": bson.M{"claim_token": "stale", "lease_expires_at": time.Now().UTC().Add(-time.Minute), "due_at": time.Now().UTC().Add(-time.Second)}})
	require.NoError(t, err)
	stack.publisher.drain()
	sent, err = stack.dispatcher.RecoverDue(t.Context(), 100)
	require.NoError(t, err)
	require.Equal(t, 1, sent)
	stored, err = stack.jobs.Job(t.Context(), job.ID)
	require.NoError(t, err)
	require.Empty(t, stored.ClaimToken)
	require.Equal(t, models.JobDispatchSent, stored.DispatchState)

	// An interrupted write finishes from the saved observation with no request.
	source, err := stack.offers.FindActiveSource(t.Context(), stack.sourceID)
	require.NoError(t, err)
	collected := time.Now().UTC().Truncate(time.Millisecond)
	require.NoError(t, catalogrepositories.NewCollection(stack.db).SaveObservation(t.Context(), job.ID, offerID, collected, source, models.ControlledObservation{Identity: models.CollectedIdentity{GTIN: "00012345600012"}, Availability: "available", PriceCents: 10000, PaymentCondition: "pix"}))
	before := stack.requests(t, "/offer/1")
	stack.makeJobDue(t, job.ID)
	view, err := stack.collection.RunOfferJob(t.Context(), job.ID)
	require.NoError(t, err)
	require.Equal(t, models.JobStatusCompleted, view.Status)
	require.Equal(t, before, stack.requests(t, "/offer/1"))

	// A future cycle is acknowledged without a request.
	stack.resetAdmission(t)
	_, err = stack.db.Collection("catalog_jobs").InsertOne(t.Context(), bson.M{
		"_id": "61000000-0000-4000-8000-000000000001", "operation": models.JobOperationOfferCollection,
		"target": offerID.Hex(), "open": true, "due_at": time.Now().UTC().Add(time.Hour), "origins": bson.A{"schedule"},
		"dispatch_state": models.JobDispatchPending, "attempt_count": int32(0),
	})
	require.NoError(t, err)
	before = stack.requests(t, "/offer/1")
	future, err := stack.collection.RunOfferJob(t.Context(), "61000000-0000-4000-8000-000000000001")
	require.NoError(t, err)
	require.Equal(t, models.JobStatusPending, future.Status)
	require.Equal(t, before, stack.requests(t, "/offer/1"))

	// Invalid messages are rejected without a request.
	_, err = stack.collection.RunOfferJob(t.Context(), "not-a-uuid")
	require.Error(t, err)
}

func TestCollectionJobHTTPContractAndRoles(t *testing.T) {
	stack := newJobStack(t, "jobs-http")
	offerID := bson.NewObjectID()
	stack.insertProductOffer(t, offerID, "/offer/1", true)
	stack.resetAdmission(t)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	verify := func(_ context.Context, token string) (identity.Claims, error) {
		roles := []string{"end_user"}
		if token == "manager" {
			roles = []string{"manager"}
		}
		return identity.Claims{Subject: token, Name: token, Email: token + "@example.com", Roles: roles}, nil
	}
	server := httpapi.New(nil, logger)
	httpapi.RegisterOperatorJobs(server, stack.jobService, verify, collectionProfile{ID: bson.NewObjectID()}, logger)

	path := "/api/v1/operations/catalog/offers/" + offerID.Hex() + "/jobs"
	key := "62000000-0000-4000-8000-000000000001"

	unauthenticated := httptest.NewRequest(http.MethodPost, path, nil)
	unauthenticated.Header.Set("Idempotency-Key", key)
	unauthenticatedResponse := httptest.NewRecorder()
	server.ServeHTTP(unauthenticatedResponse, unauthenticated)
	require.Equal(t, http.StatusUnauthorized, unauthenticatedResponse.Code)

	denied := httptest.NewRequest(http.MethodPost, path, nil)
	denied.Header.Set("Authorization", "Bearer end-user")
	denied.Header.Set("Idempotency-Key", key)
	deniedResponse := httptest.NewRecorder()
	server.ServeHTTP(deniedResponse, denied)
	require.Equal(t, http.StatusForbidden, deniedResponse.Code)

	invalid := httptest.NewRequest(http.MethodPost, path, strings.NewReader("{}"))
	invalid.Header.Set("Authorization", "Bearer manager")
	invalid.Header.Set("Idempotency-Key", key)
	invalidResponse := httptest.NewRecorder()
	server.ServeHTTP(invalidResponse, invalid)
	require.Equal(t, http.StatusBadRequest, invalidResponse.Code)

	request := httptest.NewRequest(http.MethodPost, path, nil)
	request.Header.Set("Authorization", "Bearer manager")
	request.Header.Set("Idempotency-Key", key)
	response := httptest.NewRecorder()
	server.ServeHTTP(response, request)
	require.Equal(t, http.StatusAccepted, response.Code, response.Body.String())
	var pending catalog.CollectionJobView
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &pending))
	require.Equal(t, models.JobStatusPending, pending.Status)

	status := httptest.NewRequest(http.MethodGet, "/api/v1/operations/catalog/jobs/"+key, nil)
	status.Header.Set("Authorization", "Bearer manager")
	statusResponse := httptest.NewRecorder()
	server.ServeHTTP(statusResponse, status)
	require.Equal(t, http.StatusOK, statusResponse.Code)
	require.Equal(t, "no-store", statusResponse.Header().Get("Cache-Control"))

	missing := httptest.NewRequest(http.MethodGet, "/api/v1/operations/catalog/jobs/63000000-0000-4000-8000-000000000001", nil)
	missing.Header.Set("Authorization", "Bearer manager")
	missingResponse := httptest.NewRecorder()
	server.ServeHTTP(missingResponse, missing)
	require.Equal(t, http.StatusNotFound, missingResponse.Code)

	reactivation := httptest.NewRequest(http.MethodPut, "/api/v1/operations/catalog/offers/"+offerID.Hex()+"/reactivation", strings.NewReader(`{"reason":"reviewed"}`))
	reactivation.Header.Set("Authorization", "Bearer manager")
	reactivation.Header.Set("Content-Type", "application/json")
	reactivationResponse := httptest.NewRecorder()
	server.ServeHTTP(reactivationResponse, reactivation)
	require.Equal(t, http.StatusOK, reactivationResponse.Code, reactivationResponse.Body.String())

	blank := httptest.NewRequest(http.MethodPut, "/api/v1/operations/catalog/offers/"+offerID.Hex()+"/reactivation", strings.NewReader(`{"reason":"  "}`))
	blank.Header.Set("Authorization", "Bearer manager")
	blank.Header.Set("Content-Type", "application/json")
	blankResponse := httptest.NewRecorder()
	server.ServeHTTP(blankResponse, blank)
	require.Equal(t, http.StatusBadRequest, blankResponse.Code)
}

func TestCollectionFailureCountIsPerCycle(t *testing.T) {
	stack := newJobStack(t, "jobs-idempotent")
	offerID := bson.NewObjectID()
	stack.insertProductOffer(t, offerID, "/offer/1", true)
	now := time.Now().UTC()
	firstCycle := "65000000-0000-4000-8000-000000000001"
	secondCycle := "65000000-0000-4000-8000-000000000002"

	count, paused, err := stack.offers.RecordOfferFailure(t.Context(), offerID, firstCycle, now)
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	require.False(t, paused)

	// Recovery repeats the same cycle and must not increment again.
	count, paused, err = stack.offers.RecordOfferFailure(t.Context(), offerID, firstCycle, now)
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	require.False(t, paused)

	count, _, err = stack.offers.RecordOfferFailure(t.Context(), offerID, secondCycle, now)
	require.NoError(t, err)
	require.EqualValues(t, 2, count)
}

func TestCollectionScanIncludesOffersWithoutDue(t *testing.T) {
	stack := newJobStack(t, "jobs-no-due")
	offerID := bson.NewObjectID()
	stack.insertProductOffer(t, offerID, "/offer/1", true)
	_, err := stack.db.Collection("catalog_offers").UpdateOne(t.Context(), bson.M{"_id": offerID}, bson.M{"$unset": bson.M{"next_due_at": ""}})
	require.NoError(t, err)
	stack.resetAdmission(t)

	sent, err := stack.scheduler.ScanOffers(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, sent)
	_, ok, err := stack.jobs.OpenForTarget(t.Context(), models.JobOperationOfferCollection, offerID.Hex())
	require.NoError(t, err)
	require.True(t, ok)
}

func TestCollectionScanKeepsOpenCycleSchedule(t *testing.T) {
	stack := newJobStack(t, "jobs-open-schedule")
	offerID := bson.NewObjectID()
	stack.insertProductOffer(t, offerID, "/offer/1", true)
	stack.resetAdmission(t)
	past := time.Now().UTC().Add(-time.Hour)
	cycle := "66000000-0000-4000-8000-000000000001"
	_, created, err := stack.jobs.Enqueue(t.Context(), models.JobIntent{ID: cycle, Operation: models.JobOperationOfferCollection, Target: offerID.Hex(), DueAt: past, Origins: []string{"manual"}}, cycle)
	require.NoError(t, err)
	require.True(t, created)
	_, err = stack.db.Collection("catalog_offers").UpdateOne(t.Context(), bson.M{"_id": offerID}, bson.M{"$set": bson.M{"next_due_at": past}})
	require.NoError(t, err)

	sent, err := stack.scheduler.ScanOffers(t.Context())
	require.NoError(t, err)
	require.Zero(t, sent)
	stored, err := stack.offers.FindOfferByID(t.Context(), offerID)
	require.NoError(t, err)
	require.WithinDuration(t, past, stored.NextDue, time.Second)
}

func TestCollectionManualReplayRepairsDueTime(t *testing.T) {
	stack := newJobStack(t, "jobs-replay-due")
	offerID := bson.NewObjectID()
	stack.insertProductOffer(t, offerID, "/offer/1", true)
	stack.resetAdmission(t)
	key := "67000000-0000-4000-8000-000000000001"

	job, created, err := stack.jobService.RequestOfferJob(t.Context(), offerID.Hex(), key)
	require.NoError(t, err)
	require.True(t, created)
	saved, err := stack.jobs.Job(t.Context(), job.ID)
	require.NoError(t, err)

	// Simulate a lost due update before a repeated request arrives.
	_, err = stack.db.Collection("catalog_offers").UpdateOne(t.Context(), bson.M{"_id": offerID}, bson.M{"$unset": bson.M{"next_due_at": ""}})
	require.NoError(t, err)
	replay, created, err := stack.jobService.RequestOfferJob(t.Context(), offerID.Hex(), key)
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, job.ID, replay.ID)
	stored, err := stack.offers.FindOfferByID(t.Context(), offerID)
	require.NoError(t, err)
	require.WithinDuration(t, saved.DueAt.Add(6*time.Hour), stored.NextDue, time.Second)
}

func TestCollectionDiscoveryRetriesTemporaryResponse(t *testing.T) {
	stack := newJobStack(t, "jobs-discovery-retry")
	stack.resetAdmission(t)
	_, err := stack.db.Collection("catalog_sources").UpdateOne(t.Context(), bson.M{"_id": stack.sourceID},
		bson.M{"$set": bson.M{"entry_urls": bson.A{stack.storeURL + "/offer/1"}, "discovery_mode": models.DiscoveryModeCategory}})
	require.NoError(t, err)
	stack.controlled(t, "/offer/1", `{"path":"/offer/1","status":429,"retry_after":"5"}`)
	t.Cleanup(func() { stack.controlled(t, "/offer/1", `{"path":"/offer/1","status":0,"retry_after":""}`) })

	sent, err := stack.scheduler.ScanDiscovery(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, sent)
	job := stack.openJob(t, models.JobOperationDiscovery, stack.sourceID)

	view, err := stack.discovery.Run(t.Context(), job.ID)
	require.NoError(t, err)
	require.Equal(t, "processing", view.Status)

	// The cycle stays open with a saved retry time for FR-006.
	stored, err := stack.jobs.Job(t.Context(), job.ID)
	require.NoError(t, err)
	require.True(t, stored.Open)
	require.False(t, stored.RetryAt.IsZero())
	require.Equal(t, models.JobDispatchPending, stored.DispatchState)

	// The next admitted attempt completes once the store recovers.
	stack.controlled(t, "/offer/1", `{"path":"/offer/1","status":0,"retry_after":""}`)
	stack.resetAdmission(t)
	stack.makeJobDue(t, job.ID)
	completed, err := stack.discovery.Run(t.Context(), job.ID)
	require.NoError(t, err)
	require.Equal(t, "completed", completed.Status)
}

func TestCollectionLegacyRouteMirrorsJob(t *testing.T) {
	stack := newJobStack(t, "jobs-legacy")
	offerID := bson.NewObjectID()
	stack.insertProductOffer(t, offerID, "/offer/1", true)
	stack.resetAdmission(t)
	requestID := "64000000-0000-4000-8000-000000000001"

	result, err := stack.collection.Collect(t.Context(), offerID.Hex(), requestID, bson.NewObjectID())
	require.NoError(t, err)
	require.Equal(t, "published", result.Status)

	job, err := stack.jobs.Job(t.Context(), requestID)
	require.NoError(t, err)
	require.False(t, job.Open)
	require.Equal(t, models.JobOutcomePublished, job.Outcome)
}

func TestCollectionDiscoveryRetryAfterPolicyChange(t *testing.T) {
	stack := newJobStack(t, "jobs-discovery")
	stack.resetAdmission(t)
	sent, err := stack.scheduler.ScanDiscovery(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, sent)
	job := stack.openJob(t, models.JobOperationDiscovery, stack.sourceID)

	// A stale approval ends the saved job before any store request.
	_, err = stack.db.Collection("catalog_sources").UpdateOne(t.Context(), bson.M{"_id": stack.sourceID}, bson.M{"$set": bson.M{"approval_id": "approval-2"}})
	require.NoError(t, err)
	view, err := stack.discovery.Run(t.Context(), job.ID)
	require.NoError(t, err)
	require.Equal(t, "failed", view.Status)
	require.Equal(t, "approval_changed", view.Reason)
}

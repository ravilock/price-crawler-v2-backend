//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	catalogservices "github.com/ravilock/price-crawler-v2-backend/internal/catalog/services"
	"github.com/ravilock/price-crawler-v2-backend/internal/httpapi"
	"github.com/ravilock/price-crawler-v2-backend/internal/identity"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// e2eQueue is one in-process broker. Two workers share the delivery channel,
// so each job runs exactly once even when both workers are ready.
type e2eQueue struct {
	mu      sync.Mutex
	pending []publishedJob
	wake    chan struct{}
	handled atomic.Int64
}

func newE2EQueue() *e2eQueue {
	return &e2eQueue{wake: make(chan struct{}, 1)}
}

// Publish saves one reference and wakes one worker. It never blocks, so the
// dispatcher sees the same mandatory-routing confirmation a broker returns.
func (q *e2eQueue) Publish(_ context.Context, key, id string) error {
	q.mu.Lock()
	q.pending = append(q.pending, publishedJob{key: key, id: id})
	q.mu.Unlock()
	select {
	case q.wake <- struct{}{}:
	default:
	}
	return nil
}

func (q *e2eQueue) pop() (publishedJob, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.pending) == 0 {
		return publishedJob{}, false
	}
	job := q.pending[0]
	q.pending = q.pending[1:]
	return job, true
}

// e2eWorker mirrors the long-running worker in cmd/worker: it runs the durable
// job, then returns a transient failure to the recovery path.
type e2eWorker struct {
	discovery  *catalogservices.DiscoveryService
	collection *catalogservices.CollectionService
	dispatcher *catalogservices.JobDispatcher
	queue      *e2eQueue
}

func (w *e2eWorker) run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-w.queue.wake:
			for {
				job, ok := w.queue.pop()
				if !ok {
					break
				}
				w.handle(ctx, job)
				w.queue.handled.Add(1)
			}
		}
	}
}

func (w *e2eWorker) handle(ctx context.Context, job publishedJob) {
	var err error
	switch job.key {
	case catalogservices.JobRoutingDiscovery:
		_, err = w.discovery.Run(ctx, job.id)
	case catalogservices.JobRoutingOffer:
		_, err = w.collection.RunOfferJob(ctx, job.id)
	default:
		return
	}
	if err != nil {
		_ = w.dispatcher.Requeue(ctx, job.id)
	}
}

// TestControlledComponentCollection runs the API and two workers over one
// in-process broker. It covers authorization, the durable job, safe log
// outcomes, persistence, zero duplicate effects, and the per-domain request
// count without Docker. The stack test in collection_stack_e2e_test.go covers
// the same path through the real API, broker, and worker containers.
func TestControlledComponentCollection(t *testing.T) {
	queue := newE2EQueue()
	stack := newJobStackWithPublisher(t, "e2e-broker", queue)
	offerID := bson.NewObjectID()
	stack.insertProductOffer(t, offerID, "/offer/1", true)
	stack.resetAdmission(t)

	var logs bytes.Buffer
	stack.collection.SetLogOutput(&logs)

	ctx, cancel := context.WithCancel(t.Context())
	var workers sync.WaitGroup
	for range 2 {
		worker := &e2eWorker{discovery: stack.discovery, collection: stack.collection, dispatcher: stack.dispatcher, queue: queue}
		workers.Add(1)
		go func() {
			defer workers.Done()
			worker.run(ctx)
		}()
	}
	defer func() {
		cancel()
		workers.Wait()
	}()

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
	key := "64000000-0000-4000-8000-000000000001"

	// Authorization: a missing token and a wrong role make no job.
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

	// A manager queues one manual cycle. The dispatcher sends one reference.
	request := httptest.NewRequest(http.MethodPost, path, nil)
	request.Header.Set("Authorization", "Bearer manager")
	request.Header.Set("Idempotency-Key", key)
	started := time.Now()
	requestsBefore := stack.requests(t, "/offer/1")
	response := httptest.NewRecorder()
	server.ServeHTTP(response, request)
	require.Equal(t, http.StatusAccepted, response.Code, response.Body.String())
	var pending catalog.CollectionJobView
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &pending))
	require.Equal(t, models.JobStatusPending, pending.Status)

	// Both workers race for the one reference and produce one durable outcome.
	require.Eventually(t, func() bool {
		view, err := stack.jobService.JobStatus(ctx, pending.ID)
		return err == nil && view.Status == models.JobStatusCompleted
	}, 15*time.Second, 50*time.Millisecond)
	duration := time.Since(started)

	observationCount := func() int64 {
		count, err := stack.db.Collection("price_observations").CountDocuments(t.Context(), bson.M{"offer_id": offerID})
		require.NoError(t, err)
		return count
	}
	require.EqualValues(t, 1, observationCount())

	// Persistence: the completed job and the observation survive a re-read.
	status, err := stack.jobService.JobStatus(t.Context(), pending.ID)
	require.NoError(t, err)
	require.Equal(t, models.JobStatusCompleted, status.Status)
	require.Equal(t, offerID.Hex(), status.OfferID)
	require.Equal(t, models.JobOutcomePublished, status.Outcome)

	// Redelivery of the same reference makes no second observation. Wait for
	// the first handling to register before capturing the counter, so the
	// later increase can only come from the redelivery.
	require.Eventually(t, func() bool { return queue.handled.Load() >= 1 }, 5*time.Second, 20*time.Millisecond)
	handled := queue.handled.Load()
	require.NoError(t, queue.Publish(ctx, catalogservices.JobRoutingOffer, pending.ID))
	require.Eventually(t, func() bool { return queue.handled.Load() > handled }, 5*time.Second, 20*time.Millisecond)
	require.EqualValues(t, 1, observationCount())

	// A repeated request key returns the saved outcome and sends no new work.
	replay := httptest.NewRequest(http.MethodPost, path, nil)
	replay.Header.Set("Authorization", "Bearer manager")
	replay.Header.Set("Idempotency-Key", key)
	replayResponse := httptest.NewRecorder()
	server.ServeHTTP(replayResponse, replay)
	require.Equal(t, http.StatusOK, replayResponse.Code, replayResponse.Body.String())
	var saved catalog.CollectionJobView
	require.NoError(t, json.Unmarshal(replayResponse.Body.Bytes(), &saved))
	require.Equal(t, pending.ID, saved.ID)
	require.EqualValues(t, 1, observationCount())

	// The safe log carries the worker stage and the allowed outcome only.
	require.Contains(t, logs.String(), `"stage":"worker_request"`)
	require.NotContains(t, logs.String(), "price_cents")
	require.NotContains(t, logs.String(), stack.storeURL+"/offer/1")

	// Redelivery and the repeated key made no second store request.
	require.Equal(t, 1, stack.requests(t, "/offer/1")-requestsBefore)

	// Record the per-domain request count and collection duration for the
	// serial-versus-parallel experiment in the later sprint.
	t.Logf("e2e collection: offer=%s domain_requests=%d duration=%s", offerID.Hex(), stack.requests(t, "/offer/1")-requestsBefore, duration.Round(time.Millisecond))
}

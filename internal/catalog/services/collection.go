package services

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// collectedIdentity contains identifiers read from the source page.
type collectedIdentity = models.CollectedIdentity

// jobRepository is the durable cycle store used by the worker dispatch path.
type jobRepository interface {
	Enqueue(context.Context, models.JobIntent, string) (models.CollectionJob, bool, error)
	Job(context.Context, string) (models.CollectionJob, error)
	Claim(context.Context, string, string, time.Time, time.Time) (models.CollectionJob, bool, error)
	RecordRequest(context.Context, string, string, time.Time) (int32, bool, error)
	SaveRetry(context.Context, string, string, time.Time, time.Time) (bool, error)
	SaveRedirect(context.Context, string, string, string, time.Time, time.Time) (bool, error)
	CompleteWith(context.Context, string, string, string, string, time.Time, time.Time) (bool, error)
}

// reviewRecorder creates the identity and anomaly reviews that a collection
// cycle opens. It is optional so a worker without reviews still collects.
type reviewRecorder interface {
	EnsureReview(context.Context, bson.ObjectID, string, string, string, time.Time, *bson.ObjectID) error
}

// offerLifecycle keeps the failure count and pause state for one offer. The
// recurring due time advances at the durable cycle start.
type offerLifecycle interface {
	RecordOfferFailure(context.Context, bson.ObjectID, string, time.Time) (int32, bool, error)
	ResetOfferFailures(context.Context, bson.ObjectID, time.Time) (bool, error)
	PauseOffer(context.Context, bson.ObjectID, string, time.Time) (bool, error)
}

// mirrorLegacyJob closes the durable cycle that mirrors a legacy collection
// request. A queued or interrupted request stays open for the worker.
func (s *CollectionService) mirrorLegacyJob(ctx context.Context, jobID string, result CollectionResult, returned error) {
	outcome, reason := "", ""
	switch {
	case result.Status == "published":
		outcome = models.JobOutcomePublished
	case result.Status == "held":
		outcome = models.JobOutcomeHeld
	case result.Status == "identity_review":
		outcome = models.JobOutcomeIdentityReview
	case returned != nil || result.Status == "failed" || result.Status == "interrupted":
		outcome = models.JobOutcomeFailed
		reason = result.Reason
	default:
		return
	}
	now := s.now()
	token, err := s.newClaimToken(jobID)
	if err != nil {
		return
	}
	_, ok, err := s.jobs.Claim(ctx, jobID, token, now, now.Add(s.jobLease()))
	if err != nil || !ok {
		return
	}
	var collected time.Time
	if result.CollectedAt != nil {
		collected = *result.CollectedAt
	}
	_, _ = s.jobs.CompleteWith(ctx, jobID, token, outcome, reason, collected, now)
}

// newClaimToken gives every claim a unique token so an expired worker cannot
// write against a newer claim on the same cycle.
func (s *CollectionService) newClaimToken(jobID string) (string, error) {
	suffix, err := newUUID()
	if err != nil {
		return "", err
	}
	return jobID + ":" + suffix, nil
}

// WithJobs attaches the durable cycle store and offer lifecycle for the worker
// dispatch path. The API manual path keeps its collection attempt store.
func (s *CollectionService) WithJobs(jobs jobRepository, lifecycle offerLifecycle) *CollectionService {
	s.jobs = jobs
	s.lifecycle = lifecycle
	return s
}

// WithReviews attaches the review recorder that opens identity and anomaly
// reviews for a saved observation.
func (s *CollectionService) WithReviews(reviews reviewRecorder) *CollectionService {
	s.reviews = reviews
	return s
}

// ensureReview opens the review for a cycle that needs a manual decision. Its
// error leaves the cycle open, so recovery saves the review before the cycle
// closes.
func (s *CollectionService) ensureReview(ctx context.Context, job models.CollectionJob, offerID bson.ObjectID, result offerRunResult) error {
	if s.reviews == nil {
		return nil
	}
	kind := ""
	switch result.outcome {
	case models.JobOutcomeIdentityReview:
		kind = models.ReviewKindIdentity
	case models.JobOutcomeHeld:
		kind = models.ReviewKindAnomaly
	default:
		return nil
	}
	var productID *bson.ObjectID
	if offer, err := s.repository.ActiveOffer(ctx, offerID); err == nil && offer.Link != nil {
		id := offer.Link.ProductID
		productID = &id
	}
	return s.reviews.EnsureReview(ctx, offerID, job.ID, kind, result.reason, result.collectedAt, productID)
}

func (s *CollectionService) jobLease() time.Duration { return 90 * time.Second }

// offerRunResult classifies one offer cycle before its durable write.
type offerRunResult struct {
	outcome      string
	reason       string
	redirectURL  string
	retryAt      time.Time
	collectedAt  time.Time
	budgetable   bool
	requestCount int32
}

// RunOfferJob executes one saved retrieval cycle. It claims the shared lease,
// applies the shared admission, saves the observation before acknowledging,
// and records a durable outcome or retry state.
func (s *CollectionService) RunOfferJob(ctx context.Context, jobID string) (catalog.CollectionJobView, error) {
	if s.jobs == nil || s.lifecycle == nil {
		return catalog.CollectionJobView{}, errors.New("collection worker is not configured")
	}
	now := s.now()
	job, err := s.jobs.Job(ctx, jobID)
	if err != nil {
		return catalog.CollectionJobView{}, err
	}
	if job.Operation != models.JobOperationOfferCollection {
		return catalog.CollectionJobView{}, catalog.ErrInvalidInput
	}
	if !job.Open || job.DueAt.After(now) {
		return collectionJobView(job, now), nil
	}
	offerID, err := bson.ObjectIDFromHex(job.Target)
	if err != nil {
		return catalog.CollectionJobView{}, catalog.ErrInvalidInput
	}
	if view, done, err := s.finishSavedRun(ctx, job, offerID); done || err != nil {
		return view, err
	}
	token, err := s.newClaimToken(jobID)
	if err != nil {
		return collectionJobView(job, now), err
	}
	claimed, ok, err := s.jobs.Claim(ctx, jobID, token, now, now.Add(s.jobLease()))
	if err != nil {
		return collectionJobView(job, now), err
	}
	if !ok {
		return s.reloadJobView(ctx, jobID)
	}
	result := s.runOffer(ctx, claimed, offerID, token)
	if result.budgetable && !retryAllowed(result.requestCount) {
		reason := result.reason
		if reason == "" {
			reason = "source_unreachable"
		}
		result = offerRunResult{outcome: models.JobOutcomeFailed, reason: reason}
	}
	if err := s.recordOfferRun(ctx, claimed, offerID, token, result); err != nil {
		return collectionJobView(claimed, now), err
	}
	return s.reloadJobView(ctx, jobID)
}

// finishSavedRun completes a cycle whose observation exists but whose outcome
// write stopped. It causes no store request.
func (s *CollectionService) finishSavedRun(ctx context.Context, job models.CollectionJob, offerID bson.ObjectID) (catalog.CollectionJobView, bool, error) {
	observation, err := s.repository.Observation(ctx, job.ID, offerID)
	if errors.Is(err, models.ErrRecordMissing) {
		return catalog.CollectionJobView{}, false, nil
	}
	if err != nil {
		return catalog.CollectionJobView{}, false, err
	}
	now := s.now()
	token, err := s.newClaimToken(job.ID)
	if err != nil {
		return catalog.CollectionJobView{}, false, err
	}
	claimed, ok, err := s.jobs.Claim(ctx, job.ID, token, now, now.Add(s.jobLease()))
	if err != nil || !ok {
		return catalog.CollectionJobView{}, false, err
	}
	result := offerRunResult{outcome: models.JobOutcomeIdentityReview, collectedAt: observation.CollectedAt}
	if offer, err := s.repository.ActiveOffer(ctx, offerID); err == nil && offer.Link != nil {
		decision, err := decidePublication(ctx, s.publications, job.ID, offerID, now)
		if err != nil {
			return catalog.CollectionJobView{}, false, err
		}
		if err := s.recordPublication(ctx, decision); err != nil {
			return catalog.CollectionJobView{}, false, err
		}
		result.outcome, result.reason = decision.Decision, decision.Reason
	}
	if err := s.recordOfferRun(ctx, claimed, offerID, token, result); err != nil {
		return catalog.CollectionJobView{}, false, err
	}
	view, err := s.reloadJobView(ctx, job.ID)
	return view, true, err
}

// recordOfferRun writes the durable state for one completed request. A failed
// lifecycle or outcome write leaves the cycle open so recovery can finish it.
func (s *CollectionService) recordOfferRun(ctx context.Context, job models.CollectionJob, offerID bson.ObjectID, token string, result offerRunResult) error {
	now := s.now()
	switch {
	case !result.retryAt.IsZero():
		if result.redirectURL != "" {
			_, err := s.jobs.SaveRedirect(ctx, job.ID, token, result.redirectURL, now, result.retryAt)
			return err
		}
		_, err := s.jobs.SaveRetry(ctx, job.ID, token, now, result.retryAt)
		return err
	case result.outcome == models.JobOutcomePaused:
		if _, err := s.lifecycle.PauseOffer(ctx, offerID, result.reason, now); err != nil {
			return err
		}
		_, err := s.jobs.CompleteWith(ctx, job.ID, token, result.outcome, result.reason, result.collectedAt, now)
		return err
	case result.outcome == models.JobOutcomeFailed:
		_, paused, err := s.lifecycle.RecordOfferFailure(ctx, offerID, job.ID, now)
		if err != nil {
			return err
		}
		outcome := result.outcome
		if paused {
			outcome = models.JobOutcomePaused
		}
		_, err = s.jobs.CompleteWith(ctx, job.ID, token, outcome, result.reason, result.collectedAt, now)
		return err
	default:
		// A review must exist before the cycle closes. If the write stops, the
		// cycle stays open and recovery saves the review from the observation.
		if err := s.ensureReview(ctx, job, offerID, result); err != nil {
			return err
		}
		if _, err := s.lifecycle.ResetOfferFailures(ctx, offerID, now); err != nil {
			return err
		}
		_, err := s.jobs.CompleteWith(ctx, job.ID, token, result.outcome, result.reason, result.collectedAt, now)
		return err
	}
}

func (s *CollectionService) reloadJobView(ctx context.Context, jobID string) (catalog.CollectionJobView, error) {
	saved, err := s.jobs.Job(ctx, jobID)
	if err != nil {
		return catalog.CollectionJobView{}, err
	}
	return collectionJobView(saved, s.now()), nil
}

// runOffer performs one admitted request and returns the classified result. It
// writes the FR-012 worker logs for operator diagnosis.
func (s *CollectionService) runOffer(ctx context.Context, job models.CollectionJob, offerID bson.ObjectID, token string) offerRunResult {
	offer, err := s.repository.ActiveOffer(ctx, offerID)
	if err != nil {
		if errors.Is(err, models.ErrRecordMissing) {
			return offerRunResult{outcome: models.JobOutcomeFailed, reason: "url_not_approved"}
		}
		return offerRunResult{outcome: models.JobOutcomeFailed, reason: "temporarily_unavailable"}
	}
	source, err := s.repository.ActiveSource(ctx, offer.SourceID)
	if err != nil {
		// A removed or stricter policy pauses collection until Admin review.
		return offerRunResult{outcome: models.JobOutcomePaused, reason: "source_blocked"}
	}
	var product productDocument
	if offer.Link != nil {
		product, err = s.repository.Product(ctx, offer.Link.ProductID)
		if err != nil && !errors.Is(err, models.ErrRecordMissing) {
			return offerRunResult{outcome: models.JobOutcomeFailed, reason: "temporarily_unavailable"}
		}
	}
	requestURL, requestSource := offer.URL, source
	if job.RedirectURL != "" {
		target, err := approvedRedirectTarget(source, offer.URL, job.RedirectURL)
		if err != nil {
			return offerRunResult{outcome: models.JobOutcomeFailed, reason: "url_not_approved"}
		}
		parsed, err := url.Parse(target)
		if err != nil {
			return offerRunResult{outcome: models.JobOutcomeFailed, reason: "url_not_approved"}
		}
		requestURL, requestSource.Host = target, strings.ToLower(parsed.Hostname())
	}
	interval := time.Duration(source.MinimumIntervalSeconds) * time.Second
	started := s.now().UTC()
	requestID := job.ID
	operation := models.JobOperationOfferCollection
	admissionDenied := func(startedAt time.Time, err error) offerRunResult {
		event := storeLogEvent{Stage: storeStageWorkerRequest, Source: source.ID, Domain: requestSource.Host, Operation: operation, JobID: job.ID, OfferID: offerID.Hex(), Time: startedAt, Duration: time.Since(startedAt), Outcome: storeOutcomeDenied}
		var denial *sourceAdmissionError
		if errors.As(err, &denial) {
			event.RetryAt = denial.RetryAt
			if denial.Code == "source_paused" {
				event.Outcome = storeOutcomeBlocked
			}
		}
		s.logEvent(event)
		return admissionFailureResult(err, s.now())
	}
	blocked, requestStarted := false, false
	var retryAt time.Time
	if err := s.gate.begin(ctx, source.ID, requestID, interval, 4*time.Second, started); err != nil {
		return admissionDenied(started, err)
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if requestStarted {
			sourceBlocked := blocked && s.domains == nil
			_ = s.gate.finish(cleanup, source.ID, requestID, started, interval, sourceBlocked, retryAt)
		} else {
			_ = s.gate.cancel(cleanup, source.ID, requestID, time.Now().UTC())
		}
	}()
	requestContext := ctx
	if s.domains != nil {
		var domainRequest *domainRequest
		requestContext, domainRequest, err = beginDomainRequest(ctx, s.domains, requestSource.Host, requestID, interval, 4*time.Second)
		if err != nil {
			return admissionDenied(started, err)
		}
		s.logEvent(storeLogEvent{Stage: storeStageWorkerRequest, Source: source.ID, Domain: requestSource.Host, Operation: operation, JobID: job.ID, OfferID: offerID.Hex(), Time: s.now(), Duration: time.Since(started), Outcome: storeOutcomeAllowed})
		defer func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			blockID, reason := "", ""
			if blocked {
				blockID, reason = requestID, "source_blocked"
			}
			_, _ = domainRequest.finish(cleanup, blockID, reason, retryAt)
		}()
	}
	client, address, err := s.client(requestSource, requestURL)
	if err != nil {
		return offerRunResult{outcome: models.JobOutcomePaused, reason: "source_blocked"}
	}
	request, err := http.NewRequestWithContext(requestContext, http.MethodGet, address, nil)
	if err != nil {
		return offerRunResult{outcome: models.JobOutcomeFailed, reason: "source_data_invalid"}
	}
	requestStarted = true
	// Count only requests that reach the store. Admission deferrals and
	// redirects do not consume the FR-006 retry budget.
	requestCount, recorded, err := s.jobs.RecordRequest(ctx, job.ID, token, s.now())
	if err != nil || !recorded {
		return offerRunResult{reason: "source_unreachable", retryAt: nextRetryAt(started, job.AttemptCount, time.Time{}), budgetable: true, requestCount: requestCount}
	}
	requestLog := storeLogEvent{Stage: storeStageWorkerRequest, Source: source.ID, Domain: requestSource.Host, Operation: operation, JobID: job.ID, OfferID: offerID.Hex(), Time: time.Now().UTC(), DestinationHost: requestSource.Host, Outcome: storeOutcomeFailed}
	response, err := client.Do(request)
	if err != nil {
		requestLog.Duration = time.Since(requestLog.Time)
		s.logEvent(requestLog)
		return offerRunResult{reason: "source_unreachable", retryAt: nextRetryAt(started, job.AttemptCount, time.Time{}), budgetable: true, requestCount: requestCount}
	}
	defer func() { _ = response.Body.Close() }()
	requestLog.HTTPStatus = response.StatusCode
	received := s.now().UTC()
	if response.StatusCode >= 300 && response.StatusCode < 400 {
		redirect, err := approvedRedirectTarget(source, address, response.Header.Get("Location"))
		if err != nil {
			requestLog.Duration = time.Since(requestLog.Time)
			s.logEvent(requestLog)
			return offerRunResult{outcome: models.JobOutcomeFailed, reason: "url_not_approved"}
		}
		retry := started.Add(interval)
		if after := retryAfterHeader(response.Header, received); after.After(retry) {
			retry = after
		}
		// A redirect is governed by the domain budget, not the FR-006 budget.
		requestLog.Outcome = storeOutcomeRedirect
		requestLog.RetryAt = retry
		requestLog.Duration = time.Since(requestLog.Time)
		s.logEvent(requestLog)
		return offerRunResult{redirectURL: redirect, retryAt: retry}
	}
	body, readErr := io.ReadAll(io.LimitReader(response.Body, (1<<20)+1))
	if readErr != nil || len(body) > 1<<20 {
		requestLog.Duration = time.Since(requestLog.Time)
		s.logEvent(requestLog)
		return offerRunResult{outcome: models.JobOutcomeFailed, reason: "source_data_invalid"}
	}
	failure := classifySourceResponse(response.StatusCode, response.Header, body, received)
	if response.StatusCode != http.StatusOK {
		switch failure.Class {
		case failurePause:
			blocked, retryAt = true, failure.RetryAfter
			requestLog.Outcome = storeOutcomeBlocked
			requestLog.RetryAt = retryAt
			requestLog.Duration = time.Since(requestLog.Time)
			s.logEvent(requestLog)
			return offerRunResult{outcome: models.JobOutcomePaused, reason: failure.Reason}
		case failureRetry:
			requestLog.RetryAt = failure.RetryAfter
			requestLog.Duration = time.Since(requestLog.Time)
			s.logEvent(requestLog)
			return offerRunResult{reason: failure.Reason, retryAt: nextRetryAt(received, job.AttemptCount, failure.RetryAfter), budgetable: true, requestCount: requestCount}
		default:
			requestLog.Duration = time.Since(requestLog.Time)
			s.logEvent(requestLog)
			return offerRunResult{outcome: models.JobOutcomeFailed, reason: failure.Reason}
		}
	}
	var observed controlledObservation
	if source.Scope == "test" {
		observed, err = parseControlledOffer(source, strings.NewReader(string(body)))
	} else {
		observed, err = parseRoboCoreResponse(response.Header.Get("Content-Type"), body)
	}
	if err != nil {
		requestLog.Duration = time.Since(requestLog.Time)
		s.logEvent(requestLog)
		return offerRunResult{outcome: models.JobOutcomeFailed, reason: "source_data_invalid"}
	}
	if offer.Link != nil {
		if reason := collectedIdentityError(product, *offer.Link, observed.Identity); reason != "" {
			requestLog.Duration = time.Since(requestLog.Time)
			s.logEvent(requestLog)
			return offerRunResult{outcome: models.JobOutcomeFailed, reason: reason}
		}
	}
	collected := s.now().UTC().Truncate(time.Millisecond)
	if err := s.repository.SaveEvidence(ctx, requestID, collected); err != nil {
		requestLog.Duration = time.Since(requestLog.Time)
		s.logEvent(requestLog)
		return offerRunResult{reason: "source_unreachable", retryAt: nextRetryAt(received, job.AttemptCount, time.Time{}), budgetable: true, requestCount: requestCount}
	}
	if err := s.repository.SaveObservation(ctx, requestID, offerID, collected, source, observed); err != nil {
		requestLog.Duration = time.Since(requestLog.Time)
		s.logEvent(requestLog)
		return offerRunResult{reason: "source_unreachable", retryAt: nextRetryAt(received, job.AttemptCount, time.Time{}), budgetable: true, requestCount: requestCount}
	}
	s.captureOfferImage(ctx, offer, source, observed)
	requestLog.Outcome = storeOutcomeSuccess
	requestLog.Duration = time.Since(requestLog.Time)
	s.logEvent(requestLog)
	if offer.Link == nil && !s.tryAutoLink(ctx, offer, observed) {
		return offerRunResult{outcome: models.JobOutcomeIdentityReview, collectedAt: collected}
	}
	decision, err := decidePublication(ctx, s.publications, requestID, offerID, s.now())
	if err != nil {
		return offerRunResult{reason: "source_unreachable", retryAt: nextRetryAt(received, job.AttemptCount, time.Time{}), budgetable: true, requestCount: requestCount}
	}
	if err := s.recordPublication(ctx, decision); err != nil {
		return offerRunResult{reason: "source_unreachable", retryAt: nextRetryAt(received, job.AttemptCount, time.Time{}), budgetable: true, requestCount: requestCount}
	}
	return offerRunResult{outcome: decision.Decision, reason: decision.Reason, collectedAt: collected}
}

// admissionFailureResult maps a shared admission denial to a retry or pause.
func admissionFailureResult(err error, now time.Time) offerRunResult {
	var denial *sourceAdmissionError
	if errors.As(err, &denial) {
		switch denial.Code {
		case "source_paused":
			return offerRunResult{outcome: models.JobOutcomePaused, reason: "source_blocked"}
		case "source_busy", "source_cooldown":
			retry := denial.RetryAt
			if retry.IsZero() {
				retry = now.Add(retryBaseDelay)
			}
			return offerRunResult{reason: "source_cooldown", retryAt: retry}
		}
	}
	return offerRunResult{outcome: models.JobOutcomeFailed, reason: "source_unreachable"}
}

// collectedIdentityError distinguishes missing identifiers from conflicts.
func collectedIdentityError(product productDocument, link offerLink, observed collectedIdentity) string {
	switch link.EvidenceMethod {
	case "gtin":
		if !validGTIN(observed.GTIN) {
			return "identity_missing"
		}
		if observed.GTIN != link.GTIN {
			return "identity_mismatch"
		}
	case "brand_model":
		if normalizeText(observed.Brand) == "" || normalizeText(observed.Model) == "" {
			return "identity_missing"
		}
		if normalizeText(observed.Brand) != link.Brand || normalizeText(observed.Model) != link.Model {
			return "identity_mismatch"
		}
	default:
		return "identity_missing"
	}
	if observed.GTIN != "" {
		if !validGTIN(observed.GTIN) {
			return "identity_missing"
		}
		if product.GTIN != "" && observed.GTIN != product.GTIN {
			return "identity_mismatch"
		}
	}
	if normalizeText(observed.Brand) != "" && normalizeText(product.Brand) != "" && normalizeText(observed.Brand) != normalizeText(product.Brand) {
		return "identity_mismatch"
	}
	if normalizeText(observed.Model) != "" && normalizeText(product.Model) != "" && normalizeText(observed.Model) != normalizeText(product.Model) {
		return "identity_mismatch"
	}
	return ""
}

func stockFromSignals(signals []string) string {
	if len(signals) == 0 {
		return "unknown"
	}
	first := signals[0]
	if first != "available" && first != "unavailable" {
		return "unknown"
	}
	for _, signal := range signals[1:] {
		if signal != first {
			return "unknown"
		}
	}
	return first
}

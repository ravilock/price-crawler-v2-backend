package services

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type collectionAttempt = models.CollectionAttempt

// PublicationEventRecorder saves a durable event for a published observation.
type PublicationEventRecorder interface {
	RecordPublication(context.Context, models.PublicationDecision) error
}

type collectionRepository interface {
	Publication(context.Context, string, bson.ObjectID) (publicationDecision, error)
	Observation(context.Context, string, bson.ObjectID) (publicationObservation, error)
	Attempt(context.Context, string, *bson.ObjectID) (collectionAttempt, error)
	Pending(context.Context, bson.ObjectID) ([]collectionAttempt, error)
	LatestAttempt(context.Context, bson.ObjectID) (collectionAttempt, error)
	ActiveOffer(context.Context, bson.ObjectID) (offerDocument, error)
	Product(context.Context, bson.ObjectID) (productDocument, error)
	ActiveSource(context.Context, string) (sourceDocument, error)
	CreateAttempt(context.Context, string, bson.ObjectID, string, bson.ObjectID, time.Time) error
	FinishAttempt(context.Context, string, bson.ObjectID, string, string, string, time.Time, *time.Time, string, bool) (bool, error)
	SaveEvidence(context.Context, string, time.Time) error
	SaveObservation(context.Context, string, bson.ObjectID, time.Time, sourceDocument, controlledObservation) error
}
type CollectionService struct {
	repository        collectionRepository
	publications      publicationRepository
	gate              *sourceGate
	domains           domainClaimRepository
	jobs              jobRepository
	lifecycle         offerLifecycle
	reviews           reviewRecorder
	autoLink          autoLinkRepository
	publicationEvents PublicationEventRecorder
	mu                sync.Mutex
	activityMu        sync.Mutex
	recovering        map[string]bool
	now               func() time.Time
	client            func(sourceDocument, string) (*http.Client, string, error)
	logOutput         io.Writer
}

func (s *CollectionService) SetPublicationEventRecorder(recorder PublicationEventRecorder) {
	s.publicationEvents = recorder
}

// WithAutoLinker attaches the product store used to auto-link a collected offer
// to a canonical product before it is sent to identity review.
func (s *CollectionService) WithAutoLinker(repo autoLinkRepository) *CollectionService {
	s.autoLink = repo
	return s
}

func (s *CollectionService) recordPublication(ctx context.Context, decision models.PublicationDecision) error {
	if s.publicationEvents == nil || decision.Decision != models.PublicationDecisionPublished || decision.Reason != "accepted" {
		return nil
	}
	return s.publicationEvents.RecordPublication(ctx, decision)
}

func NewCollectionService(repository collectionRepository, source sourceRepository, publications publicationRepository, domains domainClaimRepository) *CollectionService {
	return &CollectionService{repository: repository, publications: publications, gate: &sourceGate{repository: source}, domains: domains, now: func() time.Time { return time.Now().UTC() }, client: newSourceClient, logOutput: os.Stderr}
}

func (s *CollectionService) logEvent(event storeLogEvent) {
	writeStoreLog(s.logOutput, event)
}

// SetLogOutput redirects safe collection log lines for tests and operators.
func (s *CollectionService) SetLogOutput(output io.Writer) {
	s.logOutput = output
}

func (s *CollectionService) active(sourceID, requestID string) bool {
	s.activityMu.Lock()
	recovering := s.recovering[requestID]
	s.activityMu.Unlock()
	if recovering {
		return true
	}
	s.gate.mu.Lock()
	defer s.gate.mu.Unlock()
	return s.gate.active[sourceID] == requestID
}

func (s *CollectionService) savedResult(ctx context.Context, offerID bson.ObjectID, attempt collectionAttempt, recover bool) (CollectionResult, error) {
	result := CollectionResult{RequestID: attempt.ID, OfferID: offerID.Hex(), Status: attempt.Status, Reason: safeCollectionReason(attempt.Reason)}
	if !attempt.RetryAt.IsZero() {
		retry := attempt.RetryAt.UTC()
		result.RetryAt = &retry
	}
	decision, err := s.repository.Publication(ctx, attempt.ID, offerID)
	if err == nil {
		if err := s.recordPublication(ctx, decision); err != nil {
			return CollectionResult{}, err
		}
		result.Status = decision.Decision
		result.Reason = ""
		result.RetryAt = nil
		collected := decision.CollectedAt.UTC()
		result.CollectedAt = &collected
		return result, nil
	}
	if !errors.Is(err, models.ErrRecordMissing) {
		return CollectionResult{}, err
	}
	if attempt.Status != "processing" {
		return result, nil
	}
	if !recover && s.active(attempt.SourceID, attempt.ID) {
		result.Status = "processing"
		return result, nil
	}
	obs, err := s.repository.Observation(ctx, attempt.ID, offerID)
	if errors.Is(err, models.ErrRecordMissing) {
		latest, err := s.repository.Attempt(ctx, attempt.ID, &offerID)
		if err != nil {
			return CollectionResult{}, err
		}
		if latest.Status != "processing" {
			return s.savedResult(ctx, offerID, latest, recover)
		}
		result.Status = "interrupted"
		result.Reason = "collection_interrupted"
		return result, nil
	}
	if err != nil {
		return CollectionResult{}, err
	}
	if !recover {
		result.Status, result.Reason = "interrupted", "publication_pending"
		collected := obs.CollectedAt.UTC()
		result.CollectedAt = &collected
		return result, nil
	}
	decision, err = decidePublication(ctx, s.publications, attempt.ID, offerID, s.now())
	if err != nil {
		return CollectionResult{}, err
	}
	if err := s.recordPublication(ctx, decision); err != nil {
		return CollectionResult{}, err
	}
	result.Status = decision.Decision
	result.Reason = ""
	collected := decision.CollectedAt.UTC()
	result.CollectedAt = &collected
	return result, nil
}

func safeCollectionReason(reason string) string {
	switch reason {
	case "identity_missing", "identity_mismatch", "source_blocked", "source_unreachable", "source_data_invalid", "source_cooldown", "redirect_wait", "url_not_approved", "collection_interrupted":
		return reason
	default:
		return ""
	}
}

func (s *CollectionService) resolvePending(ctx context.Context, offerID bson.ObjectID) error {
	attempts, err := s.repository.Pending(ctx, offerID)
	if err != nil {
		return err
	}
	for _, attempt := range attempts {
		if s.active(attempt.SourceID, attempt.ID) {
			return &CollectionError{Code: "source_busy"}
		}
		s.setRecovering(attempt.ID, true)
		result, err := s.savedResult(ctx, offerID, attempt, true)
		s.setRecovering(attempt.ID, false)
		if err != nil {
			return err
		}
		if result.Status == "processing" {
			return &CollectionError{Code: "source_busy"}
		}
		if _, err := s.repository.FinishAttempt(ctx, attempt.ID, offerID, result.Status, "", result.Reason, s.now().UTC(), nil, "", true); err != nil {
			return err
		}
	}
	return nil
}

func (s *CollectionService) Collect(ctx context.Context, rawOfferID, requestID string, actorID bson.ObjectID) (result CollectionResult, returned error) {
	offerID, err := bson.ObjectIDFromHex(rawOfferID)
	if err != nil || !observationID.MatchString(requestID) || actorID.IsZero() {
		return result, &CollectionError{Code: "invalid_input"}
	}
	result = CollectionResult{RequestID: requestID, OfferID: offerID.Hex(), Status: "processing"}
	// Bridge legacy collection work through the same durable intent path. A
	// terminal legacy result closes the mirrored cycle; queued work stays open.
	if s.jobs != nil {
		if _, created, err := s.jobs.Enqueue(ctx, models.JobIntent{
			ID: requestID, Operation: models.JobOperationOfferCollection, Target: offerID.Hex(),
			DueAt: s.now(), Origins: []string{"manual"},
		}, requestID); err == nil && created {
			defer func() { s.mirrorLegacyJob(context.Background(), requestID, result, returned) }()
		}
	}
	s.mu.Lock()
	attempt, err := s.repository.Attempt(ctx, requestID, nil)
	if err == nil {
		if attempt.OfferID != offerID {
			s.mu.Unlock()
			return result, &CollectionError{Code: "request_key_conflict"}
		}
		status, readErr := s.savedResult(ctx, offerID, attempt, false)
		if readErr != nil {
			s.mu.Unlock()
			return result, &CollectionError{Code: "temporarily_unavailable"}
		}
		if status.Reason != "publication_pending" {
			s.mu.Unlock()
			return status, nil
		}
		s.setRecovering(requestID, true)
		s.mu.Unlock()
		defer s.setRecovering(requestID, false)
		saved, err := s.savedResult(ctx, offerID, attempt, true)
		if err != nil {
			return result, &CollectionError{Code: "temporarily_unavailable"}
		}
		return saved, nil
	}
	if !errors.Is(err, models.ErrRecordMissing) {
		s.mu.Unlock()
		return result, &CollectionError{Code: "temporarily_unavailable"}
	}
	if err := s.resolvePending(ctx, offerID); err != nil {
		s.mu.Unlock()
		var issue *CollectionError
		if errors.As(err, &issue) {
			return result, issue
		}
		return result, &CollectionError{Code: "temporarily_unavailable"}
	}
	offer, err := s.repository.ActiveOffer(ctx, offerID)
	if err != nil {
		s.mu.Unlock()
		if errors.Is(err, models.ErrRecordMissing) {
			return result, &CollectionError{Code: "offer_not_found"}
		}
		return result, &CollectionError{Code: "temporarily_unavailable"}
	}
	if offer.Link == nil {
		s.mu.Unlock()
		return result, &CollectionError{Code: "link_required"}
	}
	product, err := s.repository.Product(ctx, offer.Link.ProductID)
	if err != nil {
		s.mu.Unlock()
		return result, &CollectionError{Code: "temporarily_unavailable"}
	}
	source, err := s.repository.ActiveSource(ctx, offer.SourceID)
	if err != nil {
		s.mu.Unlock()
		if errors.Is(err, models.ErrRecordMissing) {
			return result, &CollectionError{Code: "url_not_approved"}
		}
		return result, &CollectionError{Code: "temporarily_unavailable"}
	}
	if source.Scope != "test" && (source.Scope != "live" || source.Host != "www.robocore.net" || source.AdapterVersion != "robocore-v1") {
		s.mu.Unlock()
		return result, &CollectionError{Code: "temporarily_unavailable"}
	}
	requestURL := offer.URL
	requestSource := source
	last, err := s.repository.LatestAttempt(ctx, offerID)
	if err != nil && !errors.Is(err, models.ErrRecordMissing) {
		s.mu.Unlock()
		return result, &CollectionError{Code: "temporarily_unavailable"}
	}
	if err == nil && last.Status == "failed" && last.Reason == "redirect_wait" && last.RedirectURL != "" {
		requestURL, err = approvedRedirectTarget(source, offer.URL, last.RedirectURL)
		if err != nil {
			s.mu.Unlock()
			return result, &CollectionError{Code: "url_not_approved"}
		}
		target, err := url.Parse(requestURL)
		if err != nil {
			s.mu.Unlock()
			return result, &CollectionError{Code: "url_not_approved"}
		}
		requestSource.Host = strings.ToLower(target.Hostname())
	}
	client, address, err := s.client(requestSource, requestURL)
	if err != nil {
		s.mu.Unlock()
		return result, &CollectionError{Code: "url_not_approved"}
	}
	interval := time.Duration(source.MinimumIntervalSeconds) * time.Second
	started := s.now().UTC()
	admissionFailure := func(startedAt time.Time, err error) (CollectionResult, error) {
		event := storeLogEvent{Stage: storeStageAPIAdmission, Source: source.ID, Domain: requestSource.Host, Operation: storeOperationCollection, RequestID: requestID, OfferID: offerID.Hex(), Time: startedAt, Duration: time.Since(startedAt), Outcome: storeOutcomeDenied}
		var denial *sourceAdmissionError
		if errors.As(err, &denial) {
			event.RetryAt = denial.RetryAt
			if denial.Code == "source_paused" {
				event.Outcome = storeOutcomeBlocked
			}
		}
		s.logEvent(event)
		if errors.As(err, &denial) {
			issue := &CollectionError{Code: denial.Code}
			if !denial.RetryAt.IsZero() {
				retry := denial.RetryAt.UTC()
				issue.RetryAt = &retry
			}
			return result, issue
		}
		return result, &CollectionError{Code: "temporarily_unavailable"}
	}
	if err := s.gate.begin(ctx, source.ID, requestID, interval, 4*time.Second, started); err != nil {
		s.mu.Unlock()
		return admissionFailure(started, err)
	}
	blocked := false
	requestStarted := false
	outcomeSaved := false
	redirectURL := ""
	var retryAt time.Time
	var requestLog *storeLogEvent
	defer func() {
		if requestLog == nil {
			return
		}
		requestLog.Duration = time.Since(requestLog.Time)
		requestLog.RetryAt = retryAt
		if blocked {
			requestLog.Outcome = storeOutcomeBlocked
		} else if redirectURL != "" {
			requestLog.Outcome = storeOutcomeRedirect
		} else if returned == nil {
			requestLog.Outcome = storeOutcomeSuccess
		}
		s.logEvent(*requestLog)
	}()
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		var err error
		if requestStarted {
			// The domain record owns blocks when shared admission is active.
			// Keep the source block only for the legacy path with no domain.
			sourceBlocked := blocked && s.domains == nil
			err = s.gate.finish(cleanup, source.ID, requestID, started, interval, sourceBlocked, retryAt)
		} else {
			err = s.gate.cancel(cleanup, source.ID, requestID, time.Now().UTC())
		}
		// A saved outcome remains valid if admission cleanup fails.
		if err != nil && !outcomeSaved {
			returned = &CollectionError{Code: "temporarily_unavailable"}
		}
	}()
	requestContext := ctx
	if s.domains != nil {
		admissionStarted := time.Now().UTC()
		var domainRequest *domainRequest
		requestContext, domainRequest, err = beginDomainRequest(ctx, s.domains, requestSource.Host, requestID, interval, 4*time.Second)
		if err != nil {
			s.mu.Unlock()
			return admissionFailure(admissionStarted, err)
		}
		s.logEvent(storeLogEvent{Stage: storeStageAPIAdmission, Source: source.ID, Domain: requestSource.Host, Operation: storeOperationCollection, RequestID: requestID, OfferID: offerID.Hex(), Time: admissionStarted, Duration: time.Since(admissionStarted), Outcome: storeOutcomeAllowed})
		released := false
		defer func() {
			if released {
				return
			}
			cleanup, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			blockID, reason := "", ""
			if blocked {
				blockID, reason = requestID, "source_blocked"
			}
			finished, finishErr := domainRequest.finish(cleanup, blockID, reason, retryAt)
			released = true
			if (finishErr != nil || !finished) && !outcomeSaved {
				returned = &CollectionError{Code: "temporarily_unavailable"}
			}
		}()
	}
	err = s.repository.CreateAttempt(ctx, requestID, offerID, source.ID, actorID, started)
	s.mu.Unlock()
	if err != nil {
		if savedAttempt, readErr := s.repository.Attempt(ctx, requestID, nil); readErr == nil {
			if savedAttempt.OfferID != offerID {
				return result, &CollectionError{Code: "request_key_conflict"}
			}
			saved, readErr := s.savedResult(ctx, offerID, savedAttempt, true)
			if readErr == nil {
				return saved, nil
			}
		}
		return result, &CollectionError{Code: "temporarily_unavailable"}
	}
	fail := func(code, reason string) (CollectionResult, error) {
		matched, err := s.repository.FinishAttempt(ctx, requestID, offerID, "failed", code, reason, s.now().UTC(), result.RetryAt, redirectURL, false)
		if err != nil || !matched {
			return result, &CollectionError{Code: "temporarily_unavailable"}
		}
		result.Status, result.Reason = "failed", reason
		outcomeSaved = true
		return result, &CollectionError{Code: code}
	}
	request, err := http.NewRequestWithContext(requestContext, http.MethodGet, address, nil)
	if err != nil {
		return fail("source_unreachable", "source_unreachable")
	}
	started = s.now().UTC()
	requestStarted = true
	requestLog = &storeLogEvent{Stage: storeStageAPIRequest, Source: source.ID, Domain: requestSource.Host, Operation: storeOperationCollection, RequestID: requestID, OfferID: offerID.Hex(), Time: time.Now().UTC(), DestinationHost: requestSource.Host, Outcome: storeOutcomeFailed}
	response, err := client.Do(request)
	if err != nil {
		return fail("source_unreachable", "source_unreachable")
	}
	defer func() { _ = response.Body.Close() }()
	requestLog.HTTPStatus = response.StatusCode
	failBlocked := func() (CollectionResult, error) {
		if retryAt.Before(started.Add(interval)) {
			retryAt = started.Add(interval)
		}
		result.RetryAt = &retryAt
		failed, failure := fail("source_paused", "source_blocked")
		failed.RetryAt = &retryAt
		if issue, ok := failure.(*CollectionError); ok {
			issue.RetryAt = &retryAt
		}
		return failed, failure
	}
	responseReceived := s.now().UTC()
	blocked, retryAt = sourceBlockResponse(response.StatusCode, response.Header, nil, responseReceived)
	if blocked {
		return failBlocked()
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, (1<<20)+1))
	blocked, retryAt = sourceBlockResponse(response.StatusCode, response.Header, body, responseReceived)
	if blocked {
		return failBlocked()
	}
	if err != nil || len(body) > 1<<20 {
		return fail("source_data_invalid", "source_data_invalid")
	}
	if response.StatusCode >= 300 && response.StatusCode < 400 {
		redirectURL, err = approvedRedirectTarget(source, address, response.Header.Get("Location"))
		if err != nil {
			return fail("url_not_approved", "url_not_approved")
		}
		retry := started.Add(interval)
		if redirectRetry := retryAfterHeader(response.Header, responseReceived); redirectRetry.After(retry) {
			retry = redirectRetry
		}
		retryAt = retry
		result.RetryAt = &retry
		failed, failure := fail("source_cooldown", "redirect_wait")
		if issue, ok := failure.(*CollectionError); ok {
			issue.RetryAt = &retry
		}
		return failed, failure
	}
	if response.StatusCode != http.StatusOK {
		return fail("source_unreachable", "source_unreachable")
	}
	var observed controlledObservation
	if source.Scope == "test" {
		observed, err = parseControlledOffer(source, strings.NewReader(string(body)))
	} else {
		observed, err = parseRoboCoreResponse(response.Header.Get("Content-Type"), body)
	}
	if err != nil {
		return fail("source_data_invalid", "source_data_invalid")
	}
	if reason := collectedIdentityError(product, *offer.Link, observed.Identity); reason != "" {
		return fail("source_data_invalid", reason)
	}
	collected := s.now().UTC().Truncate(time.Millisecond)
	if err := s.repository.SaveEvidence(ctx, requestID, collected); err != nil {
		return result, &CollectionError{Code: "temporarily_unavailable"}
	}
	if err := s.repository.SaveObservation(ctx, requestID, offerID, collected, source, observed); err != nil {
		return result, &CollectionError{Code: "temporarily_unavailable"}
	}
	s.captureOfferImage(ctx, offer, source, observed)
	decision, err := decidePublication(ctx, s.publications, requestID, offerID, s.now())
	if err != nil {
		return result, &CollectionError{Code: "temporarily_unavailable"}
	}
	if err := s.recordPublication(ctx, decision); err != nil {
		return result, &CollectionError{Code: "temporarily_unavailable"}
	}
	result.Status, result.CollectedAt = decision.Decision, &collected
	outcomeSaved = true
	_, _ = s.repository.FinishAttempt(ctx, requestID, offerID, decision.Decision, "", "", s.now().UTC(), nil, "", false)
	return result, nil
}

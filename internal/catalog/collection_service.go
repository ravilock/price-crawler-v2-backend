package catalog

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type CollectionResult struct {
	RequestID   string     `json:"requestId"`
	OfferID     string     `json:"offerId"`
	Status      string     `json:"status"`
	Reason      string     `json:"reason,omitempty"`
	CollectedAt *time.Time `json:"collectedAt,omitempty"`
	RetryAt     *time.Time `json:"retryAt,omitempty"`
}
type CollectionError struct {
	Code    string
	RetryAt *time.Time
}

func (e *CollectionError) Error() string { return e.Code }

type collectionAttempt struct {
	ID          string        `bson:"_id"`
	OfferID     bson.ObjectID `bson:"offer_id"`
	SourceID    string        `bson:"source_id"`
	Status      string        `bson:"status"`
	Reason      string        `bson:"reason"`
	RetryAt     time.Time     `bson:"retry_at"`
	RedirectURL string        `bson:"redirect_url"`
}
type CollectionService struct {
	db         *mongo.Database
	gate       *sourceGate
	mu         sync.Mutex
	activityMu sync.Mutex
	recovering map[string]bool
	now        func() time.Time
	client     func(sourceDocument, string) (*http.Client, string, error)
}

func NewCollectionService(db *mongo.Database) *CollectionService {
	return &CollectionService{db: db, gate: &sourceGate{states: db.Collection("source_request_state")}, now: func() time.Time { return time.Now().UTC() }, client: newSourceClient}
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
	var decision publicationDecision
	err := s.db.Collection("offer_publications").FindOne(ctx, bson.M{"_id": attempt.ID, "offer_id": offerID}).Decode(&decision)
	if err == nil {
		result.Status = decision.Decision
		result.Reason = ""
		result.RetryAt = nil
		collected := decision.CollectedAt.UTC()
		result.CollectedAt = &collected
		return result, nil
	}
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return CollectionResult{}, err
	}
	if attempt.Status != "processing" {
		return result, nil
	}
	if !recover && s.active(attempt.SourceID, attempt.ID) {
		result.Status = "processing"
		return result, nil
	}
	var obs publicationObservation
	err = s.db.Collection("price_observations").FindOne(ctx, bson.M{"_id": attempt.ID, "offer_id": offerID}).Decode(&obs)
	if errors.Is(err, mongo.ErrNoDocuments) {
		var latest collectionAttempt
		if err := s.db.Collection("collection_attempts").FindOne(ctx, bson.M{"_id": attempt.ID, "offer_id": offerID}).Decode(&latest); err != nil {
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
	decision, err = savePublication(ctx, s.db, attempt.ID, offerID, s.now())
	if err != nil {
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
	rows, err := s.db.Collection("collection_attempts").Find(ctx, bson.M{"offer_id": offerID, "status": "processing"})
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close(ctx) }()
	var attempts []collectionAttempt
	if err := rows.All(ctx, &attempts); err != nil {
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
		fields := bson.M{"status": result.Status, "completed_at": s.now().UTC()}
		if result.Reason != "" {
			fields["reason"] = result.Reason
		}
		if _, err := s.db.Collection("collection_attempts").UpdateOne(ctx, bson.M{"_id": attempt.ID, "offer_id": offerID, "status": "processing"}, bson.M{"$set": fields}); err != nil {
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
	s.mu.Lock()
	var attempt collectionAttempt
	err = s.db.Collection("collection_attempts").FindOne(ctx, bson.M{"_id": requestID}).Decode(&attempt)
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
	if !errors.Is(err, mongo.ErrNoDocuments) {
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
	var offer offerDocument
	err = s.db.Collection("catalog_offers").FindOne(ctx, bson.M{"_id": offerID, "active": true}).Decode(&offer)
	if err != nil {
		s.mu.Unlock()
		if errors.Is(err, mongo.ErrNoDocuments) {
			return result, &CollectionError{Code: "offer_not_found"}
		}
		return result, &CollectionError{Code: "temporarily_unavailable"}
	}
	if offer.Link == nil {
		s.mu.Unlock()
		return result, &CollectionError{Code: "link_required"}
	}
	var product productDocument
	if err := s.db.Collection("product_identities").FindOne(ctx, bson.M{"_id": offer.Link.ProductID}).Decode(&product); err != nil {
		s.mu.Unlock()
		return result, &CollectionError{Code: "temporarily_unavailable"}
	}
	var source sourceDocument
	if err := s.db.Collection("catalog_sources").FindOne(ctx, bson.M{"_id": offer.SourceID, "active": true}).Decode(&source); err != nil {
		s.mu.Unlock()
		if errors.Is(err, mongo.ErrNoDocuments) {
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
	var last collectionAttempt
	err = s.db.Collection("collection_attempts").FindOne(ctx, bson.M{"offer_id": offerID}, options.FindOne().SetSort(bson.D{{Key: "started_at", Value: -1}, {Key: "_id", Value: -1}})).Decode(&last)
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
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
	if err := s.gate.begin(ctx, source.ID, requestID, interval, 4*time.Second, started); err != nil {
		s.mu.Unlock()
		var denial *sourceAdmissionError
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
	blocked := false
	requestStarted := false
	outcomeSaved := false
	redirectURL := ""
	var retryAt time.Time
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		var err error
		if requestStarted {
			err = s.gate.finish(cleanup, source.ID, requestID, started, interval, blocked, retryAt)
		} else {
			err = s.gate.cancel(cleanup, source.ID, requestID, started)
		}
		// A saved outcome remains valid if admission cleanup fails.
		if err != nil && !outcomeSaved {
			returned = &CollectionError{Code: "temporarily_unavailable"}
		}
	}()
	_, err = s.db.Collection("collection_attempts").InsertOne(ctx, bson.M{"_id": requestID, "offer_id": offerID, "source_id": source.ID, "actor_id": actorID, "started_at": started, "status": "processing"})
	s.mu.Unlock()
	if err != nil {
		var savedAttempt collectionAttempt
		if readErr := s.db.Collection("collection_attempts").FindOne(ctx, bson.M{"_id": requestID}).Decode(&savedAttempt); readErr == nil {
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
		fields := bson.M{"status": "failed", "error_code": code, "reason": reason, "completed_at": s.now().UTC()}
		if result.RetryAt != nil {
			fields["retry_at"] = *result.RetryAt
		}
		if redirectURL != "" {
			fields["redirect_url"] = redirectURL
		}
		write, err := s.db.Collection("collection_attempts").UpdateOne(ctx, bson.M{"_id": requestID, "offer_id": offerID}, bson.M{"$set": fields})
		if err != nil || write.MatchedCount != 1 {
			return result, &CollectionError{Code: "temporarily_unavailable"}
		}
		result.Status, result.Reason = "failed", reason
		outcomeSaved = true
		return result, &CollectionError{Code: code}
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return fail("source_unreachable", "source_unreachable")
	}
	started = s.now().UTC()
	requestStarted = true
	response, err := client.Do(request)
	if err != nil {
		return fail("source_unreachable", "source_unreachable")
	}
	defer func() { _ = response.Body.Close() }()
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
		observed, err = parseRoboCoreOffer(string(body))
	}
	if err != nil {
		return fail("source_data_invalid", "source_data_invalid")
	}
	if reason := collectedIdentityError(product, *offer.Link, observed.Identity); reason != "" {
		return fail("source_data_invalid", reason)
	}
	collected := s.now().UTC().Truncate(time.Millisecond)
	_, err = s.db.Collection("collection_evidence").InsertOne(ctx, bson.M{"_id": requestID, "excerpt": "", "captured_at": collected, "expires_at": collected.Add(30 * 24 * time.Hour)})
	if err != nil {
		return result, &CollectionError{Code: "temporarily_unavailable"}
	}
	identity := bson.M{}
	if observed.Identity.GTIN != "" {
		identity["gtin"] = observed.Identity.GTIN
	}
	if observed.Identity.Brand != "" {
		identity["brand"] = observed.Identity.Brand
	}
	if observed.Identity.Model != "" {
		identity["model"] = observed.Identity.Model
	}
	signals := bson.A{}
	for _, signal := range observed.StockSignals {
		signals = append(signals, signal)
	}
	record := bson.M{"_id": requestID, "offer_id": offerID, "collected_at": collected, "adapter_version": source.AdapterVersion, "identity_evidence": identity, "stock_evidence": bson.M{"signals": signals}, "availability": observed.Availability}
	if observed.PriceCents > 0 {
		record["price_cents"] = observed.PriceCents
		record["payment_condition"] = observed.PaymentCondition
	}
	if _, err := s.db.Collection("price_observations").InsertOne(ctx, record); err != nil {
		return result, &CollectionError{Code: "temporarily_unavailable"}
	}
	decision, err := savePublication(ctx, s.db, requestID, offerID, s.now())
	if err != nil {
		return result, &CollectionError{Code: "temporarily_unavailable"}
	}
	result.Status, result.CollectedAt = decision.Decision, &collected
	outcomeSaved = true
	_, _ = s.db.Collection("collection_attempts").UpdateOne(ctx, bson.M{"_id": requestID, "offer_id": offerID}, bson.M{"$set": bson.M{"status": decision.Decision, "completed_at": s.now().UTC()}})
	return result, nil
}

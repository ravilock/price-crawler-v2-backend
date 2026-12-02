package services

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/repositories"
	"go.mongodb.org/mongo-driver/v2/bson"
	"golang.org/x/net/html"
)

var errDiscoveryPolicyChanged = errors.New("discovery approval changed")
var errDiscoveryBlocked = errors.New("discovery request blocked")
var errDiscoveryRequest = errors.New("discovery request failed")

// DiscoveryService requests and runs one approved discovery cycle. Worker
// delivery belongs to the job transport; US1 invokes Run directly.
type DiscoveryService struct {
	sources   *repositories.PublicStore
	jobs      *repositories.Jobs
	gate      *sourceGate
	domains   domainClaimRepository
	capacity  *OfferCapacityService
	now       func() time.Time
	client    func(sourceDocument, string) (*http.Client, string, error)
	logOutput io.Writer
}

func NewDiscoveryService(sources *repositories.PublicStore, jobs *repositories.Jobs, source *repositories.Source, domains domainClaimRepository, capacity *OfferCapacityService) *DiscoveryService {
	return &DiscoveryService{
		sources: sources, jobs: jobs, gate: &sourceGate{repository: source}, domains: domains,
		capacity: capacity, now: func() time.Time { return time.Now().UTC() }, client: newSourceClient, logOutput: os.Stderr,
	}
}

func (s *DiscoveryService) logEvent(event storeLogEvent) {
	writeStoreLog(s.logOutput, event)
}

// SetLogOutput redirects safe discovery log lines for tests and operators.
func (s *DiscoveryService) SetLogOutput(output io.Writer) {
	s.logOutput = output
}

func (s *DiscoveryService) discoveryOperation(mode string) string {
	if mode == models.DiscoveryModeStoreWide {
		return storeOperationStoreWide
	}
	return storeOperationDiscovery
}

// RequestDiscovery saves a durable intent and maps the client key to it.
func (s *DiscoveryService) RequestDiscovery(ctx context.Context, sourceID, requestKey string) (catalog.DiscoveryJob, bool, error) {
	if !observationID.MatchString(requestKey) || strings.TrimSpace(sourceID) == "" {
		return catalog.DiscoveryJob{}, false, catalog.ErrInvalidInput
	}
	source, err := s.sources.FindActiveSource(ctx, sourceID)
	if err != nil {
		return catalog.DiscoveryJob{}, false, err
	}
	if source.DiscoveryMode == "" || len(source.EntryURLs) == 0 ||
		(source.DiscoveryMode != models.DiscoveryModeCategory && source.DiscoveryMode != models.DiscoveryModeStoreWide) {
		return catalog.DiscoveryJob{}, false, catalog.ErrDiscoveryNotApproved
	}
	saved, created, err := s.jobs.Enqueue(ctx, models.JobIntent{
		ID: requestKey, Operation: models.JobOperationDiscovery, Target: source.ID,
		DueAt: s.now(), Origins: []string{"manual"}, ApprovalID: source.ApprovalID, DiscoveryMode: source.DiscoveryMode,
	}, requestKey)
	if err != nil {
		if errors.Is(err, models.ErrJobConflict) {
			return catalog.DiscoveryJob{}, false, models.ErrRequestKeyConflict
		}
		return catalog.DiscoveryJob{}, false, err
	}
	if saved.Operation != models.JobOperationDiscovery || saved.Target != source.ID {
		return catalog.DiscoveryJob{}, false, models.ErrRequestKeyConflict
	}
	return discoveryJob(saved), created, nil
}

// Run executes one saved discovery job. The current policy must still match
// the saved approval and mode before any store request.
func (s *DiscoveryService) Run(ctx context.Context, jobID string) (catalog.DiscoveryJob, error) {
	job, err := s.jobs.Job(ctx, jobID)
	if err != nil {
		return catalog.DiscoveryJob{}, err
	}
	if job.Operation != models.JobOperationDiscovery || !job.Open {
		return discoveryJob(job), nil
	}
	token := jobID + ":discovery"
	_, claimed, err := s.jobs.Claim(ctx, jobID, token, s.now(), s.now().Add(30*time.Second))
	if err != nil {
		return catalog.DiscoveryJob{}, err
	}
	if !claimed {
		saved, err := s.jobs.Job(ctx, jobID)
		if err != nil {
			return catalog.DiscoveryJob{}, err
		}
		return discoveryJob(saved), nil
	}
	counts, outcome, err := s.discover(ctx, job)
	if err != nil {
		return catalog.DiscoveryJob{}, err
	}
	if outcome == "completed" {
		matched, err := s.jobs.SaveDiscoveryCounts(ctx, job.ID, token, counts)
		if err != nil {
			return catalog.DiscoveryJob{}, err
		}
		if !matched {
			return catalog.DiscoveryJob{}, errors.New("discovery claim changed")
		}
	}
	matched, err := s.jobs.Complete(ctx, job.ID, token, outcome, s.now())
	if err != nil {
		return catalog.DiscoveryJob{}, err
	}
	if !matched {
		return catalog.DiscoveryJob{}, errors.New("discovery claim changed")
	}
	saved, err := s.jobs.Job(ctx, job.ID)
	if err != nil {
		return catalog.DiscoveryJob{}, err
	}
	return discoveryJob(saved), nil
}

func (s *DiscoveryService) discover(ctx context.Context, job models.CollectionJob) (models.DiscoveryCounts, string, error) {
	counts := models.DiscoveryCounts{}
	source, err := s.sources.FindActiveSource(ctx, job.Target)
	if err != nil {
		return counts, "approval_changed", nil
	}
	if !discoveryMatches(job, source) {
		return counts, "approval_changed", nil
	}
	seen := make(map[string]bool)
	for _, entry := range source.EntryURLs {
		current, err := s.sources.FindActiveSource(ctx, job.Target)
		if err != nil || !discoveryMatches(job, current) {
			return counts, "approval_changed", nil
		}
		normalizedEntry, err := normalizeOfferURL(current, entry)
		if err != nil {
			counts.Denied++
			continue
		}
		links, err := s.fetchLinks(ctx, job, current, normalizedEntry)
		if err != nil {
			if errors.Is(err, errDiscoveryPolicyChanged) {
				return counts, "approval_changed", nil
			}
			return counts, "failed", nil
		}
		for _, link := range links {
			normalized, err := normalizeOfferURL(current, link)
			if err != nil || (current.DiscoveryMode == models.DiscoveryModeCategory && !underEntry(normalizedEntry, normalized)) {
				counts.Denied++
				continue
			}
			if seen[normalized] {
				counts.Duplicate++
				continue
			}
			seen[normalized] = true
			if _, err := s.sources.FindOfferByURL(ctx, normalized); err == nil {
				counts.Duplicate++
				continue
			} else if !errors.Is(err, catalog.ErrOfferNotFound) {
				return counts, "failed", err
			}
			lease, err := s.capacity.Reserve(ctx, current.ID, current.Limit)
			if err != nil {
				if errors.Is(err, catalog.ErrOfferLimit) {
					counts.Denied++
					continue
				}
				return counts, "failed", err
			}
			created, err := s.sources.InsertDiscoveredOffer(ctx, bson.NewObjectID(), current.ID, normalized, s.now())
			if err != nil {
				_ = lease.Release(context.Background())
				return counts, "failed", err
			}
			if !created {
				_ = lease.Release(ctx)
				counts.Duplicate++
				continue
			}
			if err := lease.Commit(ctx); err != nil {
				return counts, "failed", err
			}
			counts.New++
		}
	}
	return counts, "completed", nil
}

func discoveryMatches(job models.CollectionJob, source sourceDocument) bool {
	return source.Active && source.DiscoveryMode != "" && len(source.EntryURLs) != 0 &&
		source.ApprovalID == job.ApprovalID && source.DiscoveryMode == job.DiscoveryMode
}

func underEntry(entry, candidate string) bool {
	entryURL, err := url.Parse(entry)
	if err != nil {
		return false
	}
	candidateURL, err := url.Parse(candidate)
	if err != nil {
		return false
	}
	prefix := strings.TrimSuffix(entryURL.Path, "/")
	if prefix == "" || prefix == "/" {
		return true
	}
	return candidateURL.Path == prefix || strings.HasPrefix(candidateURL.Path, prefix+"/")
}

// fetchLinks performs one admitted request and returns absolute HTML links.
func (s *DiscoveryService) fetchLinks(ctx context.Context, job models.CollectionJob, source sourceDocument, entry string) ([]string, error) {
	client, address, err := s.client(source, entry)
	if err != nil {
		return nil, errDiscoveryPolicyChanged
	}
	interval := time.Duration(source.MinimumIntervalSeconds) * time.Second
	started := s.now().UTC()
	operation := s.discoveryOperation(source.DiscoveryMode)
	admissionFailure := func(startedAt time.Time, err error) error {
		event := storeLogEvent{Stage: storeStageAPIAdmission, Source: source.ID, Domain: source.Host, Operation: operation, JobID: job.ID, Time: startedAt, Duration: time.Since(startedAt), Outcome: storeOutcomeDenied}
		var denial *sourceAdmissionError
		if errors.As(err, &denial) {
			event.RetryAt = denial.RetryAt
			if denial.Code == "source_paused" {
				event.Outcome = storeOutcomeBlocked
			}
		}
		s.logEvent(event)
		return err
	}
	admissionStarted := s.now().UTC()
	if err := s.gate.begin(ctx, source.ID, job.ID, interval, 4*time.Second, started); err != nil {
		return nil, admissionFailure(admissionStarted, err)
	}
	requestStarted := false
	blocked := false
	var retryAt time.Time
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if requestStarted {
			sourceBlocked := blocked && s.domains == nil
			_ = s.gate.finish(cleanup, source.ID, job.ID, started, interval, sourceBlocked, retryAt)
		} else {
			_ = s.gate.cancel(cleanup, source.ID, job.ID, time.Now().UTC())
		}
	}()
	requestContext := ctx
	if s.domains != nil {
		domainStarted := s.now().UTC()
		var domainRequest *domainRequest
		requestContext, domainRequest, err = beginDomainRequest(ctx, s.domains, source.Host, job.ID, interval, 4*time.Second)
		if err != nil {
			return nil, admissionFailure(domainStarted, err)
		}
		s.logEvent(storeLogEvent{Stage: storeStageAPIAdmission, Source: source.ID, Domain: source.Host, Operation: operation, JobID: job.ID, Time: domainStarted, Duration: time.Since(domainStarted), Outcome: storeOutcomeAllowed})
		defer func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			blockID, reason := "", ""
			if blocked {
				blockID, reason = job.ID, "source_blocked"
			}
			_, _ = domainRequest.finish(cleanup, blockID, reason, retryAt)
		}()
	}
	request, err := http.NewRequestWithContext(requestContext, http.MethodGet, address, nil)
	if err != nil {
		return nil, errDiscoveryRequest
	}
	requestStarted = true
	requestLog := storeLogEvent{Stage: storeStageAPIRequest, Source: source.ID, Domain: source.Host, Operation: operation, JobID: job.ID, Time: time.Now().UTC(), DestinationHost: source.Host, Outcome: storeOutcomeFailed}
	defer func() {
		requestLog.Duration = time.Since(requestLog.Time)
		requestLog.RetryAt = retryAt
		if blocked {
			requestLog.Outcome = storeOutcomeBlocked
		} else if requestLog.HTTPStatus == http.StatusOK {
			requestLog.Outcome = storeOutcomeSuccess
		}
		s.logEvent(requestLog)
	}()
	response, err := client.Do(request)
	if err != nil {
		return nil, errDiscoveryRequest
	}
	defer func() { _ = response.Body.Close() }()
	requestLog.HTTPStatus = response.StatusCode
	received := s.now().UTC()
	blocked, retryAt = sourceBlockResponse(response.StatusCode, response.Header, nil, received)
	if blocked {
		return nil, errDiscoveryBlocked
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, (1<<20)+1))
	blocked, retryAt = sourceBlockResponse(response.StatusCode, response.Header, body, received)
	if blocked {
		return nil, errDiscoveryBlocked
	}
	if err != nil || len(body) > 1<<20 || response.StatusCode != http.StatusOK {
		return nil, errDiscoveryRequest
	}
	links, err := discoveryLinks(strings.NewReader(string(body)), address)
	if err != nil {
		return nil, errDiscoveryRequest
	}
	return links, nil
}

func discoveryLinks(body io.Reader, base string) ([]string, error) {
	document, err := html.Parse(body)
	if err != nil {
		return nil, err
	}
	baseURL, err := url.Parse(base)
	if err != nil {
		return nil, err
	}
	var links []string
	var visit func(*html.Node)
	visit = func(node *html.Node) {
		if node.Type == html.ElementNode && node.Data == "a" {
			for _, attribute := range node.Attr {
				if attribute.Key != "href" || strings.TrimSpace(attribute.Val) == "" || strings.HasPrefix(attribute.Val, "#") {
					continue
				}
				reference, err := url.Parse(attribute.Val)
				if err != nil {
					continue
				}
				target := baseURL.ResolveReference(reference)
				if (target.Scheme == "http" || target.Scheme == "https") && target.User == nil {
					links = append(links, target.String())
				}
			}
		}
		for child := node.FirstChild; child != nil; child = child.NextSibling {
			visit(child)
		}
	}
	visit(document)
	return links, nil
}

func discoveryJob(job models.CollectionJob) catalog.DiscoveryJob {
	status := catalog.DiscoveryStatusPending
	if !job.Open {
		status = catalog.DiscoveryStatusFailed
		if job.Outcome == "completed" {
			status = catalog.DiscoveryStatusCompleted
		}
	} else if job.AttemptCount > 0 {
		status = catalog.DiscoveryStatusProcessing
	}
	reason := ""
	if status == catalog.DiscoveryStatusFailed {
		reason = job.Outcome
	}
	return catalog.DiscoveryJob{
		ID: job.ID, Operation: job.Operation, SourceID: job.Target, Status: status,
		AttemptCount: job.AttemptCount, Counts: job.DiscoveryCounts, Reason: reason,
	}
}

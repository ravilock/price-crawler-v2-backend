package services

import (
	"encoding/json"
	"io"
	"regexp"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
)

const (
	storeStageAPIAdmission   = "api_admission"
	storeStageAPIRequest     = "api_request"
	storeStageWorkerRequest  = "worker_request"
	storeOutcomeAllowed      = "allowed"
	storeOutcomeDenied       = "denied"
	storeOutcomeBlocked      = "blocked"
	storeOutcomeRedirect     = "redirect"
	storeOutcomeSuccess      = "success"
	storeOutcomeFailed       = "failed"
	storeOperationDiscovery  = "discovery.category"
	storeOperationStoreWide  = "discovery.store_wide"
	storeOperationCollection = models.JobOperationOfferCollection
)

// storeLogEvent contains only fields that FR-012 permits operators to read.
type storeLogEvent struct {
	Stage, Source, Domain, Operation, RequestID, JobID, OfferID string
	Outcome, DestinationHost                                    string
	Time, RetryAt                                               time.Time
	Duration                                                    time.Duration
	HTTPStatus                                                  int
}

var safeLogID = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,128}$`)
var safeLogHost = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?$`)

// writeStoreLog writes one JSON line and drops values outside the safe set.
// Tokens, cookies, credentials, raw pages, and full URLs never enter a log.
func writeStoreLog(output io.Writer, event storeLogEvent) {
	if output == nil {
		return
	}
	fields := map[string]any{"time": event.Time.UTC().Format(time.RFC3339Nano), "duration_ms": event.Duration.Milliseconds(), "outcome": storeOutcomeFailed}
	if isStoreOutcome(event.Outcome) {
		fields["outcome"] = event.Outcome
	}
	if isStoreStage(event.Stage) {
		fields["stage"] = event.Stage
	}
	if isStoreOperation(event.Operation) {
		fields["operation"] = event.Operation
	}
	if safeLogID.MatchString(event.Source) {
		fields["source"] = event.Source
	}
	if safeLogHost.MatchString(event.Domain) {
		fields["domain"] = event.Domain
	}
	if safeLogHost.MatchString(event.DestinationHost) {
		fields["destination_host"] = event.DestinationHost
	}
	if observationID.MatchString(event.RequestID) {
		fields["request_id"] = event.RequestID
	}
	if observationID.MatchString(event.JobID) {
		fields["job_id"] = event.JobID
	}
	if len(event.OfferID) == 24 && safeLogID.MatchString(event.OfferID) {
		fields["offer_id"] = event.OfferID
	}
	if event.HTTPStatus >= 100 && event.HTTPStatus <= 599 {
		fields["http_status"] = event.HTTPStatus
	}
	if !event.RetryAt.IsZero() {
		fields["retry_at"] = event.RetryAt.UTC().Format(time.RFC3339Nano)
	}
	_ = json.NewEncoder(output).Encode(fields)
}

func isStoreStage(stage string) bool {
	return stage == storeStageAPIAdmission || stage == storeStageAPIRequest || stage == storeStageWorkerRequest
}

func isStoreOperation(operation string) bool {
	return operation == storeOperationDiscovery || operation == storeOperationStoreWide || operation == storeOperationCollection
}

func isStoreOutcome(outcome string) bool {
	return outcome == storeOutcomeAllowed || outcome == storeOutcomeDenied ||
		outcome == storeOutcomeBlocked || outcome == storeOutcomeRedirect ||
		outcome == storeOutcomeSuccess || outcome == storeOutcomeFailed
}

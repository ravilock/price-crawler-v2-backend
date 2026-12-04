package models

import "time"

const (
	JobOperationDiscovery       = "discovery"
	JobOperationOfferCollection = "offer.collection"

	JobDispatchPending = "pending"
	JobDispatchSending = "sending"
	JobDispatchSent    = "sent"

	DiscoveryModeCategory  = "category"
	DiscoveryModeStoreWide = "store_wide"

	// JobStatus is the safe operational status shown to operators.
	JobStatusPending    = "pending"
	JobStatusProcessing = "processing"
	JobStatusRetryWait  = "retry_wait"
	JobStatusCompleted  = "completed"
	JobStatusFailed     = "failed"

	// JobOutcome is the durable terminal result of one closed cycle.
	JobOutcomePublished       = "published"
	JobOutcomeHeld            = "held"
	JobOutcomeIdentityReview  = "identity_review"
	JobOutcomeCompleted       = "completed"
	JobOutcomeFailed          = "failed"
	JobOutcomePaused          = "paused"
	JobOutcomeApprovalChanged = "approval_changed"

	// OfferPauseThreshold is the number of consecutive failed cycles that
	// pauses one offer until an operator reactivates it.
	OfferPauseThreshold = int32(5)
)

// DiscoverySchedule keeps the next discovery time for one source. Discovery
// timing lives apart from the read-only policy record.
type DiscoverySchedule struct {
	ID         string    `bson:"_id"`
	NextDueAt  time.Time `bson:"next_due_at"`
	ApprovalID string    `bson:"approval_id"`
	UpdatedAt  time.Time `bson:"updated_at"`
}

// DiscoveryCounts records accepted, duplicate, and denied URLs for one cycle.
type DiscoveryCounts struct {
	New       int32 `bson:"new" json:"new"`
	Duplicate int32 `bson:"duplicate" json:"duplicate"`
	Denied    int32 `bson:"denied" json:"denied"`
}

// CollectionJob is one durable collection cycle for a source or an offer.
type CollectionJob struct {
	ID                     string           `bson:"_id"`
	Operation              string           `bson:"operation"`
	Target                 string           `bson:"target"`
	Open                   bool             `bson:"open"`
	DueAt                  time.Time        `bson:"due_at"`
	Origins                []string         `bson:"origins"`
	DispatchState          string           `bson:"dispatch_state"`
	DispatchToken          string           `bson:"dispatch_token"`
	DispatchLeaseExpiresAt time.Time        `bson:"dispatch_lease_expires_at"`
	ClaimToken             string           `bson:"claim_token"`
	LeaseExpiresAt         time.Time        `bson:"lease_expires_at"`
	AttemptCount           int32            `bson:"attempt_count"`
	RequestCount           int32            `bson:"request_count"`
	RetryAt                time.Time        `bson:"retry_at"`
	Outcome                string           `bson:"outcome"`
	Reason                 string           `bson:"reason"`
	RedirectURL            string           `bson:"redirect_url"`
	CollectedAt            time.Time        `bson:"collected_at"`
	ApprovalID             string           `bson:"approval_id"`
	DiscoveryMode          string           `bson:"discovery_mode"`
	DiscoveryCounts        *DiscoveryCounts `bson:"discovery_counts"`
	// ListedAt is the immutable order time for the operator job list. It is set
	// on insert and kept across retries.
	ListedAt time.Time `bson:"listed_at,omitempty"`
}

// JobIntent is the saved work that starts one collection cycle.
type JobIntent struct {
	ID            string
	Operation     string
	Target        string
	DueAt         time.Time
	Origins       []string
	ApprovalID    string
	DiscoveryMode string
}

// CollectionRequestKey maps a client key to one saved cycle.
type CollectionRequestKey struct {
	ID        string `bson:"_id"`
	Operation string `bson:"operation"`
	Target    string `bson:"target"`
	JobID     string `bson:"job_id"`
}

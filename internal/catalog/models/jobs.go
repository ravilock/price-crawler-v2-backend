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
)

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
	RetryAt                time.Time        `bson:"retry_at"`
	Outcome                string           `bson:"outcome"`
	ApprovalID             string           `bson:"approval_id"`
	DiscoveryMode          string           `bson:"discovery_mode"`
	DiscoveryCounts        *DiscoveryCounts `bson:"discovery_counts"`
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

package models

import "time"

// SourceRequestState is the shared admission record for a source or a domain.
// Both collections use the same facts: the owner token, the lease, the start
// times, and any block that needs Admin clearance.
type SourceRequestState struct {
	ID             string    `bson:"_id"`
	LeaseExpiresAt time.Time `bson:"lease_expires_at"`
	LastStartAt    time.Time `bson:"last_start_at"`
	NextStartAt    time.Time `bson:"next_start_at"`
	AdmissionID    string    `bson:"admission_request_id"`
	BlockID        string    `bson:"block_id"`
	BlockReason    string    `bson:"block_reason"`
	RetryAt        time.Time `bson:"retry_at"`
}

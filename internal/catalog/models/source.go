package models

import "time"

type SourceRequestState struct {
	ID          string    `bson:"_id"`
	NextStartAt time.Time `bson:"next_start_at"`
	AdmissionID string    `bson:"admission_request_id"`
	BlockReason string    `bson:"block_reason"`
	RetryAt     time.Time `bson:"retry_at"`
}

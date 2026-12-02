package catalog

import "github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"

const (
	DiscoveryStatusPending    = "pending"
	DiscoveryStatusProcessing = "processing"
	DiscoveryStatusCompleted  = "completed"
	DiscoveryStatusFailed     = "failed"
)

type DiscoveryCounts = models.DiscoveryCounts

// DiscoveryJob is the safe operational view of one discovery cycle.
type DiscoveryJob struct {
	ID           string           `json:"id"`
	Operation    string           `json:"operation"`
	SourceID     string           `json:"sourceId"`
	Status       string           `json:"status"`
	AttemptCount int32            `json:"attemptCount"`
	Counts       *DiscoveryCounts `json:"counts,omitempty"`
	Reason       string           `json:"reason,omitempty"`
}

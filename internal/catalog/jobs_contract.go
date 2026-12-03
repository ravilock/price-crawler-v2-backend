package catalog

import "time"

// ReactivationResult is the saved outcome of an offer reactivation.
type ReactivationResult struct {
	OfferID string `json:"offerId"`
	Status  string `json:"status"`
}

// CollectionJobView is the safe operational view of one durable cycle.
type CollectionJobView struct {
	ID           string           `json:"id"`
	Operation    string           `json:"operation"`
	SourceID     string           `json:"sourceId,omitempty"`
	OfferID      string           `json:"offerId,omitempty"`
	Status       string           `json:"status"`
	AttemptCount int32            `json:"attemptCount"`
	Outcome      string           `json:"outcome,omitempty"`
	Reason       string           `json:"reason,omitempty"`
	RetryAt      *time.Time       `json:"retryAt,omitempty"`
	CollectedAt  *time.Time       `json:"collectedAt,omitempty"`
	Counts       *DiscoveryCounts `json:"counts,omitempty"`
}

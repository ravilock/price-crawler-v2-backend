package catalog

import "time"

// ReactivationResult is the saved outcome of an offer reactivation.
type ReactivationResult struct {
	OfferID string `json:"offerId"`
	Status  string `json:"status"`
}

// JobPage is one page of the operator job list.
type JobPage struct {
	Items      []CollectionJobView `json:"items"`
	NextCursor *string             `json:"nextCursor"`
}

// JobListQuery is one operator job list request. Domain filters by source host,
// and status uses the operator job status names.
type JobListQuery struct {
	Cursor    string
	Limit     int
	Domain    string
	Status    string
	Operation string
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
	// ListedAt is the saved order time. It can be an estimate for a retained job.
	ListedAt *time.Time `json:"listedAt,omitempty"`
}

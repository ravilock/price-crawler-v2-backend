package services

import (
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
)

// jobTerminalOutcome reports whether a closed cycle completed a valid result.
func jobTerminalOutcome(outcome string) bool {
	switch outcome {
	case models.JobOutcomePublished, models.JobOutcomeHeld, models.JobOutcomeIdentityReview, models.JobOutcomeCompleted:
		return true
	default:
		return false
	}
}

// jobOperationName maps one internal operation and mode to the API contract.
func jobOperationName(job models.CollectionJob) string {
	switch job.Operation {
	case models.JobOperationDiscovery:
		if job.DiscoveryMode == models.DiscoveryModeStoreWide {
			return "store_wide_discovery"
		}
		return "category_discovery"
	case models.JobOperationOfferCollection:
		return "product_retrieval"
	default:
		return job.Operation
	}
}

// collectionJobView renders one durable cycle for an operator. It reads saved
// facts only and causes no store requests or writes.
func collectionJobView(job models.CollectionJob, now time.Time) catalog.CollectionJobView {
	view := catalog.CollectionJobView{
		ID:           job.ID,
		Operation:    jobOperationName(job),
		Status:       models.JobStatusPending,
		AttemptCount: job.AttemptCount,
	}
	if job.Operation == models.JobOperationOfferCollection {
		view.OfferID = job.Target
	} else {
		view.SourceID = job.Target
	}
	if job.Open {
		switch {
		case !job.RetryAt.IsZero() && job.RetryAt.After(now):
			view.Status = models.JobStatusRetryWait
			retry := job.RetryAt.UTC()
			view.RetryAt = &retry
		case job.AttemptCount > 0:
			view.Status = models.JobStatusProcessing
		default:
			view.Status = models.JobStatusPending
		}
		return view
	}
	if jobTerminalOutcome(job.Outcome) {
		view.Status = models.JobStatusCompleted
	} else {
		view.Status = models.JobStatusFailed
	}
	view.Outcome = job.Outcome
	view.Reason = safeCollectionReason(job.Reason)
	if view.Reason == "" && view.Status == models.JobStatusFailed {
		view.Reason = safeJobFailure(job.Outcome)
	}
	if !job.CollectedAt.IsZero() {
		collected := job.CollectedAt.UTC()
		view.CollectedAt = &collected
	}
	if !job.ListedAt.IsZero() {
		listed := job.ListedAt.UTC()
		view.ListedAt = &listed
	}
	view.Counts = job.DiscoveryCounts
	return view
}

// safeJobFailure maps a closed failure token to a safe operator reason.
func safeJobFailure(outcome string) string {
	switch outcome {
	case models.JobOutcomePaused:
		return "source_blocked"
	case models.JobOutcomeApprovalChanged:
		return "approval_changed"
	default:
		return safeCollectionReason(outcome)
	}
}

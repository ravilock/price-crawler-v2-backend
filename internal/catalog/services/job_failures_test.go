package services

import (
	"net/http"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"github.com/stretchr/testify/require"
)

func TestClassifySourceResponse(t *testing.T) {
	now := time.Now().UTC()
	block := classifySourceResponse(http.StatusForbidden, http.Header{}, nil, now)
	require.Equal(t, failurePause, block.Class)
	require.Equal(t, "source_blocked", block.Reason)

	captcha := classifySourceResponse(http.StatusOK, http.Header{}, []byte("please solve the CAPTCHA"), now)
	require.Equal(t, failurePause, captcha.Class)

	throttled := classifySourceResponse(http.StatusTooManyRequests, http.Header{"Retry-After": {"30"}}, nil, now)
	require.Equal(t, failureRetry, throttled.Class)
	require.WithinDuration(t, now.Add(30*time.Second), throttled.RetryAfter, time.Second)

	server := classifySourceResponse(http.StatusBadGateway, http.Header{}, nil, now)
	require.Equal(t, failureRetry, server.Class)

	notFound := classifySourceResponse(http.StatusNotFound, http.Header{}, nil, now)
	require.Equal(t, failureTerminal, notFound.Class)
}

func TestRetryBudgetAndBackoff(t *testing.T) {
	require.True(t, retryAllowed(1))
	require.True(t, retryAllowed(3))
	require.False(t, retryAllowed(4))

	// Backoff grows with the attempt and stays within the cap plus jitter.
	first := retryBackoff(1)
	second := retryBackoff(2)
	require.GreaterOrEqual(t, first, 20*time.Second)
	require.Less(t, first, 25*time.Second)
	require.GreaterOrEqual(t, second, 40*time.Second)
	require.Less(t, second, 45*time.Second)

	now := time.Now().UTC()
	retryAfter := now.Add(time.Hour)
	require.Equal(t, retryAfter, nextRetryAt(now, 1, retryAfter))
}

func TestCollectionJobViewStatus(t *testing.T) {
	now := time.Now().UTC()
	pending := collectionJobView(models.CollectionJob{ID: "id", Operation: models.JobOperationOfferCollection, Target: "0123456789abcdef01234567", Open: true}, now)
	require.Equal(t, models.JobStatusPending, pending.Status)
	require.Equal(t, "product_retrieval", pending.Operation)
	require.Equal(t, "0123456789abcdef01234567", pending.OfferID)

	retry := collectionJobView(models.CollectionJob{ID: "id", Operation: models.JobOperationDiscovery, Target: "source", Open: true, AttemptCount: 1, RetryAt: now.Add(time.Minute)}, now)
	require.Equal(t, models.JobStatusRetryWait, retry.Status)
	require.Equal(t, "category_discovery", retry.Operation)
	require.NotNil(t, retry.RetryAt)

	completed := collectionJobView(models.CollectionJob{ID: "id", Operation: models.JobOperationOfferCollection, Target: "0123456789abcdef01234567", Outcome: models.JobOutcomePublished}, now)
	require.Equal(t, models.JobStatusCompleted, completed.Status)
	require.Equal(t, models.JobOutcomePublished, completed.Outcome)

	failed := collectionJobView(models.CollectionJob{ID: "id", Operation: models.JobOperationOfferCollection, Target: "0123456789abcdef01234567", Outcome: models.JobOutcomePaused}, now)
	require.Equal(t, models.JobStatusFailed, failed.Status)
	require.Equal(t, "source_blocked", failed.Reason)
}

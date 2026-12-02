//go:build integration

package services

import (
	"context"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/repositories"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestJobRepositoryCycle(t *testing.T) {
	app, admin := catalogTestDatabases(t)
	jobs := repositories.NewJobs(app)
	now := time.Now().UTC().Truncate(time.Millisecond)
	offer := "0123456789abcdef01234567"
	firstCycle := "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa1"
	secondCycle := "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa2"
	keyA := "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbb1"
	keyB := "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbb2"
	keyC := "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbb3"
	discoveryCycle := "cccccccc-cccc-4ccc-8ccc-ccccccccccc1"
	discoveryKey := "dddddddd-dddd-4ddd-8ddd-ddddddddddd1"
	source := "job-source"
	t.Cleanup(func() {
		_, _ = admin.Collection("catalog_jobs").DeleteMany(context.Background(), bson.M{"_id": bson.M{"$in": bson.A{firstCycle, secondCycle, discoveryCycle}}})
		_, _ = admin.Collection("catalog_request_keys").DeleteMany(context.Background(), bson.M{"_id": bson.M{"$in": bson.A{keyA, keyB, keyC, discoveryKey}}})
	})
	intent := models.JobIntent{ID: firstCycle, Operation: models.JobOperationOfferCollection, Target: offer, DueAt: now, Origins: []string{"manual"}}
	job, created, err := jobs.Enqueue(t.Context(), intent, keyA)
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, firstCycle, job.ID)
	require.True(t, job.Open)
	require.Equal(t, models.JobDispatchPending, job.DispatchState)
	job, created, err = jobs.Enqueue(t.Context(), intent, keyA)
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, firstCycle, job.ID)
	alias := models.JobIntent{ID: secondCycle, Operation: models.JobOperationOfferCollection, Target: offer, DueAt: now, Origins: []string{"manual"}}
	job, created, err = jobs.Enqueue(t.Context(), alias, keyB)
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, firstCycle, job.ID)
	byKey, err := jobs.JobByRequestKey(t.Context(), keyB)
	require.NoError(t, err)
	require.Equal(t, firstCycle, byKey.ID)
	discovery := models.JobIntent{ID: discoveryCycle, Operation: models.JobOperationDiscovery, Target: source, DueAt: now, Origins: []string{"schedule"}, ApprovalID: "approval", DiscoveryMode: models.DiscoveryModeStoreWide}
	job, created, err = jobs.Enqueue(t.Context(), discovery, discoveryKey)
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, models.DiscoveryModeStoreWide, job.DiscoveryMode)
	_, _, err = jobs.Enqueue(t.Context(), models.JobIntent{ID: "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeee1", Operation: models.JobOperationOfferCollection, Target: "invalid", DueAt: now, Origins: []string{"manual"}}, "ffffffff-ffff-4fff-8fff-fffffffffff1")
	require.Error(t, err)

	token := "claim-a"
	claimed, ok, err := jobs.Claim(t.Context(), firstCycle, token, now, now.Add(5*time.Second))
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, int32(1), claimed.AttemptCount)
	_, ok, err = jobs.Claim(t.Context(), firstCycle, "claim-b", now.Add(time.Second), now.Add(6*time.Second))
	require.NoError(t, err)
	require.False(t, ok)
	claimed, ok, err = jobs.Claim(t.Context(), firstCycle, "claim-b", now.Add(6*time.Second), now.Add(11*time.Second))
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, int32(2), claimed.AttemptCount)
	retried, err := jobs.SaveRetry(t.Context(), firstCycle, token, now.Add(7*time.Second), now.Add(time.Minute))
	require.NoError(t, err)
	require.False(t, retried)
	retryAt := now.Add(2 * time.Minute)
	retried, err = jobs.SaveRetry(t.Context(), firstCycle, "claim-b", now.Add(7*time.Second), retryAt)
	require.NoError(t, err)
	require.True(t, retried)
	job, err = jobs.Job(t.Context(), firstCycle)
	require.NoError(t, err)
	require.Equal(t, retryAt, job.DueAt)
	require.Equal(t, retryAt, job.RetryAt)
	require.Equal(t, models.JobDispatchPending, job.DispatchState)
	require.Empty(t, job.ClaimToken)
	_, ok, err = jobs.Claim(t.Context(), firstCycle, "claim-c", now.Add(time.Minute), now.Add(2*time.Minute))
	require.NoError(t, err)
	require.False(t, ok)
	claimed, ok, err = jobs.Claim(t.Context(), firstCycle, "claim-c", retryAt, retryAt.Add(5*time.Second))
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, int32(3), claimed.AttemptCount)
	completed, err := jobs.Complete(t.Context(), firstCycle, "claim-b", "published", retryAt.Add(time.Second))
	require.NoError(t, err)
	require.False(t, completed)
	completed, err = jobs.Complete(t.Context(), firstCycle, "claim-c", "published", retryAt.Add(time.Second))
	require.NoError(t, err)
	require.True(t, completed)
	job, err = jobs.Job(t.Context(), firstCycle)
	require.NoError(t, err)
	require.False(t, job.Open)
	require.Equal(t, "published", job.Outcome)
	_, ok, err = jobs.Claim(t.Context(), firstCycle, "claim-d", retryAt.Add(time.Minute), retryAt.Add(2*time.Minute))
	require.NoError(t, err)
	require.False(t, ok)
	fresh := models.JobIntent{ID: secondCycle, Operation: models.JobOperationOfferCollection, Target: offer, DueAt: retryAt, Origins: []string{"schedule"}}
	job, created, err = jobs.Enqueue(t.Context(), fresh, keyC)
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, secondCycle, job.ID)
	closed, err := jobs.JobByRequestKey(t.Context(), keyB)
	require.NoError(t, err)
	require.False(t, closed.Open)
}

func TestJobRepositoryDispatch(t *testing.T) {
	app, admin := catalogTestDatabases(t)
	jobs := repositories.NewJobs(app)
	now := time.Now().UTC().Truncate(time.Millisecond)
	cycle := "11111111-2222-4333-8444-555555555551"
	key := "11111111-2222-4333-8444-555555555552"
	t.Cleanup(func() {
		_, _ = admin.Collection("catalog_jobs").DeleteMany(context.Background(), bson.M{"_id": cycle})
		_, _ = admin.Collection("catalog_request_keys").DeleteMany(context.Background(), bson.M{"_id": key})
	})
	intent := models.JobIntent{ID: cycle, Operation: models.JobOperationOfferCollection, Target: "0123456789abcdef01234567", DueAt: now, Origins: []string{"manual"}}
	_, _, err := jobs.Enqueue(t.Context(), intent, key)
	require.NoError(t, err)
	claimed, err := jobs.ClaimDispatch(t.Context(), cycle, "dispatch-a", now, now.Add(5*time.Second))
	require.NoError(t, err)
	require.True(t, claimed)
	claimed, err = jobs.ClaimDispatch(t.Context(), cycle, "dispatch-b", now.Add(time.Second), now.Add(6*time.Second))
	require.NoError(t, err)
	require.False(t, claimed)
	marked, err := jobs.MarkDispatched(t.Context(), cycle, "dispatch-b", now.Add(time.Second))
	require.NoError(t, err)
	require.False(t, marked)
	marked, err = jobs.MarkDispatched(t.Context(), cycle, "dispatch-a", now.Add(time.Second))
	require.NoError(t, err)
	require.True(t, marked)
	job, err := jobs.Job(t.Context(), cycle)
	require.NoError(t, err)
	require.Equal(t, models.JobDispatchSent, job.DispatchState)
	claimed, err = jobs.ClaimDispatch(t.Context(), cycle, "dispatch-c", now.Add(time.Second), now.Add(6*time.Second))
	require.NoError(t, err)
	require.False(t, claimed)
}

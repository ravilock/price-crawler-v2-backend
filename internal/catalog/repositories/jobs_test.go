package repositories

import (
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestValidateJobIntent(t *testing.T) {
	now := time.Now().UTC()
	offer := "0123456789abcdef01234567"
	valid := models.JobIntent{ID: "11111111-1111-4111-8111-111111111111", Operation: models.JobOperationOfferCollection, Target: offer, DueAt: now, Origins: []string{"manual"}}
	for _, tc := range []struct {
		name   string
		intent models.JobIntent
		valid  bool
	}{
		{"retrieval", valid, true},
		{"discovery", models.JobIntent{ID: "11111111-1111-4111-8111-111111111111", Operation: models.JobOperationDiscovery, Target: "source", DueAt: now, Origins: []string{"schedule"}, ApprovalID: "approval", DiscoveryMode: models.DiscoveryModeCategory}, true},
		{"missing id", models.JobIntent{Operation: valid.Operation, Target: offer, DueAt: now, Origins: valid.Origins}, false},
		{"invalid operation", models.JobIntent{ID: valid.ID, Operation: "other", Target: offer, DueAt: now, Origins: valid.Origins}, false},
		{"missing due time", models.JobIntent{ID: valid.ID, Operation: valid.Operation, Target: offer, Origins: valid.Origins}, false},
		{"missing origins", models.JobIntent{ID: valid.ID, Operation: valid.Operation, Target: offer, DueAt: now}, false},
		{"blank origin", models.JobIntent{ID: valid.ID, Operation: valid.Operation, Target: offer, DueAt: now, Origins: []string{" "}}, false},
		{"invalid offer", models.JobIntent{ID: valid.ID, Operation: valid.Operation, Target: "invalid", DueAt: now, Origins: valid.Origins}, false},
		{"offer with mode", models.JobIntent{ID: valid.ID, Operation: valid.Operation, Target: offer, DueAt: now, Origins: valid.Origins, DiscoveryMode: models.DiscoveryModeCategory}, false},
		{"discovery without mode", models.JobIntent{ID: valid.ID, Operation: models.JobOperationDiscovery, Target: "source", DueAt: now, Origins: valid.Origins, ApprovalID: "approval"}, false},
		{"discovery without approval", models.JobIntent{ID: valid.ID, Operation: models.JobOperationDiscovery, Target: "source", DueAt: now, Origins: valid.Origins, DiscoveryMode: models.DiscoveryModeStoreWide}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateJobIntent(tc.intent)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, catalog.ErrInvalidInput)
			}
		})
	}
}

func TestJobClaimsRejectInvalidInput(t *testing.T) {
	jobs := &Jobs{}
	now := time.Now().UTC()
	_, _, err := jobs.Claim(t.Context(), "invalid", "token", now, now.Add(time.Second))
	require.ErrorIs(t, err, catalog.ErrInvalidInput)
	_, _, err = jobs.Claim(t.Context(), "11111111-1111-4111-8111-111111111111", "", now, now.Add(time.Second))
	require.ErrorIs(t, err, catalog.ErrInvalidInput)
	_, _, err = jobs.Claim(t.Context(), "11111111-1111-4111-8111-111111111111", "token", now, now)
	require.ErrorIs(t, err, catalog.ErrInvalidInput)
	_, err = jobs.SaveRetry(t.Context(), "11111111-1111-4111-8111-111111111111", "token", now, now)
	require.ErrorIs(t, err, catalog.ErrInvalidInput)
	_, err = jobs.Complete(t.Context(), "11111111-1111-4111-8111-111111111111", "token", "", now)
	require.ErrorIs(t, err, catalog.ErrInvalidInput)
	_, err = jobs.ClaimDispatch(t.Context(), "11111111-1111-4111-8111-111111111111", "token", now, now)
	require.ErrorIs(t, err, catalog.ErrInvalidInput)
}

func TestJobDocumentSetsListedAt(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Millisecond)
	offer := "0123456789abcdef01234567"
	intent := models.JobIntent{ID: "11111111-1111-4111-8111-111111111111", Operation: models.JobOperationOfferCollection, Target: offer, DueAt: now, Origins: []string{"manual"}}
	document := jobDocument(intent, now)
	require.Equal(t, now, document["listed_at"])
	require.Equal(t, now, jobFromIntent(intent, now).ListedAt)
}

func TestJobOperationMatch(t *testing.T) {
	require.Empty(t, jobOperationMatch(""))
	require.Equal(t, bson.M{"operation": models.JobOperationOfferCollection}, jobOperationMatch("product_retrieval"))
	require.Equal(t, bson.M{"operation": models.JobOperationDiscovery, "discovery_mode": models.DiscoveryModeCategory}, jobOperationMatch("category_discovery"))
	require.Equal(t, bson.M{"operation": models.JobOperationDiscovery, "discovery_mode": models.DiscoveryModeStoreWide}, jobOperationMatch("store_wide_discovery"))
	require.Nil(t, jobOperationMatch("other"))
}

func TestValidJobStatus(t *testing.T) {
	for _, status := range []string{models.JobStatusPending, models.JobStatusProcessing, models.JobStatusRetryWait, models.JobStatusCompleted, models.JobStatusFailed} {
		require.True(t, validJobStatus(status))
	}
	require.False(t, validJobStatus("other"))
}

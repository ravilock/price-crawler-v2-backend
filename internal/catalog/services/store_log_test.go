package services

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func decodeStoreLog(t *testing.T, output *bytes.Buffer) map[string]any {
	t.Helper()
	var fields map[string]any
	require.NoError(t, json.Unmarshal(output.Bytes(), &fields))
	return fields
}

func TestStoreLogFieldsAndPrivacy(t *testing.T) {
	var output bytes.Buffer
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	writeStoreLog(&output, storeLogEvent{Stage: storeStageWorkerRequest, Source: "source-1", Domain: "store.example", Operation: storeOperationCollection, RequestID: "11111111-1111-4111-8111-111111111111", JobID: "22222222-2222-4222-8222-222222222222", OfferID: "0123456789abcdef01234567", Time: now, Duration: 2 * time.Second, Outcome: storeOutcomeBlocked, HTTPStatus: 403, DestinationHost: "store.example", RetryAt: now.Add(time.Minute)})
	fields := decodeStoreLog(t, &output)
	for _, key := range []string{"stage", "source", "domain", "operation", "request_id", "time", "duration_ms", "outcome", "job_id", "offer_id", "http_status", "destination_host", "retry_at"} {
		require.Contains(t, fields, key)
	}
	require.Equal(t, storeOutcomeBlocked, fields["outcome"])
	require.Equal(t, "2026-12-01T12:00:00Z", fields["time"])
	require.Equal(t, float64(2000), fields["duration_ms"])
	output.Reset()
	writeStoreLog(&output, storeLogEvent{Stage: "api_admission", Source: "source?token=secret", Domain: "store.example?token=secret", RequestID: "secret", Outcome: "secret", DestinationHost: "https://store.example/?token=secret"})
	require.NotContains(t, output.String(), "secret")
	require.NotContains(t, output.String(), "https://")
	fields = decodeStoreLog(t, &output)
	require.Equal(t, storeOutcomeFailed, fields["outcome"])
	require.Equal(t, storeStageAPIAdmission, fields["stage"])
	require.NotContains(t, fields, "source")
	require.NotContains(t, fields, "domain")
}

func TestStoreLogStagesAndOperations(t *testing.T) {
	now := time.Now().UTC()
	for _, stage := range []string{storeStageAPIAdmission, storeStageAPIRequest, storeStageWorkerRequest} {
		for _, operation := range []string{storeOperationDiscovery, storeOperationStoreWide, storeOperationCollection} {
			var output bytes.Buffer
			writeStoreLog(&output, storeLogEvent{Stage: stage, Operation: operation, Time: now, Outcome: storeOutcomeAllowed})
			fields := decodeStoreLog(t, &output)
			require.Equal(t, stage, fields["stage"])
			require.Equal(t, operation, fields["operation"])
			require.Equal(t, storeOutcomeAllowed, fields["outcome"])
		}
	}
	for _, outcome := range []string{storeOutcomeAllowed, storeOutcomeDenied, storeOutcomeBlocked, storeOutcomeRedirect, storeOutcomeSuccess, storeOutcomeFailed} {
		var output bytes.Buffer
		writeStoreLog(&output, storeLogEvent{Time: now, Outcome: outcome})
		require.Equal(t, outcome, decodeStoreLog(t, &output)["outcome"])
	}
	var output bytes.Buffer
	writeStoreLog(&output, storeLogEvent{Stage: "invalid", Operation: "invalid", Time: now, Outcome: "invalid", HTTPStatus: 99, OfferID: "short"})
	fields := decodeStoreLog(t, &output)
	require.NotContains(t, fields, "stage")
	require.NotContains(t, fields, "operation")
	require.NotContains(t, fields, "http_status")
	require.NotContains(t, fields, "offer_id")
	require.Equal(t, storeOutcomeFailed, fields["outcome"])
	writeStoreLog(nil, storeLogEvent{})
}

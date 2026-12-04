package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/services"
	"github.com/stretchr/testify/require"
)

type fakeAlertWorker struct {
	id  string
	err error
}

func (f *fakeAlertWorker) HandlePublication(_ context.Context, id string) error {
	f.id = id
	return f.err
}

func TestHandlePublicationAlert(t *testing.T) {
	failure := errors.New("temporary failure")
	alert := &fakeAlertWorker{err: failure}
	worker := &jobWorker{alerts: alert, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	err := worker.HandleJob(context.Background(), services.JobRoutingPublicationAlert, "event-1")
	require.ErrorIs(t, err, failure)
	require.Equal(t, "event-1", alert.id)
}

func TestHandlePublicationAlertWithoutHandler(t *testing.T) {
	worker := &jobWorker{logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	err := worker.HandleJob(context.Background(), services.JobRoutingPublicationAlert, "event-1")
	require.Error(t, err)
}

func TestFinishCatalogAttemptOutcomes(t *testing.T) {
	worker := &jobWorker{logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	for _, tc := range []struct {
		name    string
		status  string
		err     error
		outcome string
	}{
		{"completed", models.JobStatusCompleted, nil, services.JobAttemptCompleted},
		{"failed", models.JobStatusFailed, nil, services.JobAttemptFailed},
		{"retry wait", models.JobStatusRetryWait, nil, services.JobAttemptRetry},
		{"skipped invalid", "", catalog.ErrInvalidInput, services.JobAttemptSkipped},
		{"skipped missing", "", models.ErrRecordMissing, services.JobAttemptSkipped},
		{"retry", "", errors.New("transient"), services.JobAttemptRetry},
	} {
		t.Run(tc.name, func(t *testing.T) {
			outcome, err := worker.finishCatalogAttempt(context.Background(), "job", tc.status, tc.err)
			require.NoError(t, err)
			require.Equal(t, tc.outcome, outcome)
		})
	}
}

func TestHandlePublicationAlertLogsCanonicalAttempt(t *testing.T) {
	var buffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buffer, nil))
	worker := &jobWorker{alerts: &fakeAlertWorker{}, logger: logger}
	err := worker.HandleJob(context.Background(), services.JobRoutingPublicationAlert, "10000000-0000-4000-8000-000000000001")
	require.NoError(t, err)
	output := buffer.String()
	require.Contains(t, output, `"msg":"canonical_job_attempt"`)
	require.Contains(t, output, `"outcome":"completed"`)
	require.Contains(t, output, `"job_id":"10000000-0000-4000-8000-000000000001"`)
	require.Contains(t, output, `"operation":"publication_alert"`)
}

func TestHandleJobUnmatchedRouteSkipped(t *testing.T) {
	var buffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buffer, nil))
	worker := &jobWorker{logger: logger}
	err := worker.HandleJob(context.Background(), "unknown.route", "10000000-0000-4000-8000-000000000001")
	require.NoError(t, err)
	require.Contains(t, buffer.String(), `"outcome":"skipped"`)
}

func TestWriteCanonicalJobAttemptZeroSecrets(t *testing.T) {
	var buffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buffer, nil))
	services.WriteCanonicalJobAttempt(logger, services.CanonicalJobAttempt{
		AttemptID: "10000000-0000-4000-8000-000000000002",
		Operation: "product_retrieval",
		Outcome:   services.JobAttemptFailed,
		JobID:     "10000000-0000-4000-8000-000000000001",
		OfferID:   "0123456789abcdef01234567",
		Domain:    "store.example",
	})
	output := strings.TrimSpace(buffer.String())
	require.Contains(t, output, `"msg":"canonical_job_attempt"`)
	require.Contains(t, output, `"outcome":"failed"`)
	require.Contains(t, output, `"offer_id":"0123456789abcdef01234567"`)
	require.Contains(t, output, `"domain":"store.example"`)
	require.NotContains(t, output, "Authorization")
}

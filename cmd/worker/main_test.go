package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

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

package services

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type domainClaimsStub struct {
	claimed            bool
	state              sourceRequestState
	start, lease, next time.Time
}

func (s *domainClaimsStub) Claim(_ context.Context, _, _ string, start, lease, next time.Time) (bool, error) {
	s.start, s.lease, s.next = start, lease, next
	return s.claimed, nil
}

func (s *domainClaimsStub) State(context.Context, string) (sourceRequestState, error) {
	return s.state, nil
}

func (*domainClaimsStub) Finish(context.Context, string, string, time.Time, string, string, time.Time) (bool, error) {
	return true, nil
}

func TestDomainRequestDeadline(t *testing.T) {
	claims := &domainClaimsStub{claimed: true}
	ctx, request, err := beginDomainRequest(t.Context(), claims, "example.com", "request", 20*time.Second, 4*time.Second)
	require.NoError(t, err)
	deadline, ok := ctx.Deadline()
	require.True(t, ok)
	require.Equal(t, claims.start.Add(4*time.Second), deadline)
	require.True(t, deadline.Before(claims.lease))
	require.Equal(t, claims.lease.Add(20*time.Second), claims.next)
	finished, err := request.finish(t.Context(), "", "", time.Time{})
	require.NoError(t, err)
	require.True(t, finished)
	require.ErrorIs(t, ctx.Err(), context.Canceled)
}

func TestDomainRequestDenial(t *testing.T) {
	_, _, err := beginDomainRequest(t.Context(), &domainClaimsStub{state: sourceRequestState{AdmissionID: "active", LeaseExpiresAt: time.Now().Add(time.Minute)}}, "example.com", "request", 10*time.Second, time.Second)
	var denial *sourceAdmissionError
	require.ErrorAs(t, err, &denial)
	require.Equal(t, "source_busy", denial.Code)
}

func TestDomainRequestPaused(t *testing.T) {
	retry := time.Now().Add(time.Minute).UTC()
	claims := &domainClaimsStub{state: sourceRequestState{BlockReason: "source_blocked", RetryAt: retry}}
	_, _, err := beginDomainRequest(t.Context(), claims, "example.com", "request", 10*time.Second, time.Second)
	var denial *sourceAdmissionError
	require.ErrorAs(t, err, &denial)
	require.Equal(t, "source_paused", denial.Code)
	require.Equal(t, retry, denial.RetryAt)
}

func TestDomainRequestExpiredClaimIsCooldown(t *testing.T) {
	next := time.Now().Add(time.Minute).UTC()
	claims := &domainClaimsStub{state: sourceRequestState{AdmissionID: "expired", LeaseExpiresAt: time.Now().Add(-time.Second), NextStartAt: next}}
	_, _, err := beginDomainRequest(t.Context(), claims, "example.com", "request", 10*time.Second, time.Second)
	var denial *sourceAdmissionError
	require.ErrorAs(t, err, &denial)
	require.Equal(t, "source_cooldown", denial.Code)
	require.Equal(t, next, denial.RetryAt)
}

func TestDomainRequestRejectsInvalidInput(t *testing.T) {
	require.ErrorIs(t, func() error {
		_, _, err := beginDomainRequest(t.Context(), nil, "example.com", "request", 10*time.Second, time.Second)
		return err
	}(), ErrInvalidInput)
	claims := &domainClaimsStub{}
	_, _, err := beginDomainRequest(t.Context(), claims, "example.com", "request", 9*time.Second, time.Second)
	require.ErrorIs(t, err, ErrInvalidInput)
	_, _, err = beginDomainRequest(t.Context(), claims, "example.com", "request", 10*time.Second, 0)
	require.ErrorIs(t, err, ErrInvalidInput)
	_, _, err = beginDomainRequest(t.Context(), claims, "example.com", "", 10*time.Second, time.Second)
	require.ErrorIs(t, err, ErrInvalidInput)
}

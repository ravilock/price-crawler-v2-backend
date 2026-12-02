package services

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPublicSourceAddress(t *testing.T) {
	for _, tc := range []struct {
		address string
		public  bool
	}{
		{"8.8.8.8", true}, {"2606:4700:4700::1111", true},
		{"127.0.0.1", false}, {"10.0.0.1", false}, {"169.254.169.254", false},
		{"100.64.0.1", false}, {"192.0.2.1", false}, {"198.18.0.1", false},
		{"224.0.0.1", false}, {"::1", false}, {"fc00::1", false},
		{"2001:db8::1", false}, {"::ffff:127.0.0.1", false},
	} {
		t.Run(tc.address, func(t *testing.T) { require.Equal(t, tc.public, publicSourceAddress(netip.MustParseAddr(tc.address))) })
	}
}

func TestSourceClientRejectsUnapprovedInitialURL(t *testing.T) {
	source := sourceDocument{Scope: "live", Active: true, Host: "shop.example", AllowedPaths: []string{"/products"}}
	_, _, err := newSourceClient(source, "http://other.example/products/1")
	require.ErrorIs(t, err, ErrURLNotApproved)
	client, normalized, err := newSourceClient(source, "https://shop.example/products/1")
	require.NoError(t, err)
	require.Equal(t, "https://shop.example/products/1", normalized)
	require.ErrorIs(t, client.CheckRedirect(&http.Request{}, nil), http.ErrUseLastResponse)
}

func TestApprovedRedirectTarget(t *testing.T) {
	source := sourceDocument{Scope: "live", Active: true, Host: "shop.example", AllowedPaths: []string{"/products"}, RedirectHosts: []string{"cdn.example"}}
	result, err := approvedRedirectTarget(source, "https://shop.example/products/1", "https://cdn.example/products/2")
	require.NoError(t, err)
	require.Equal(t, "https://cdn.example/products/2", result)
	for _, location := range []string{"https://other.example/products/2", "https://cdn.example/private", "https://cdn.example:8443/products/2", "/products/2"} {
		_, err := approvedRedirectTarget(source, "https://shop.example/products/1", location)
		require.ErrorIs(t, err, ErrURLNotApproved)
	}
}

func TestSourceBlockResponse(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	blocked, retryAt := sourceBlockResponse(http.StatusTooManyRequests, http.Header{"Retry-After": []string{"30"}}, nil, now)
	require.True(t, blocked)
	require.Equal(t, now.Add(30*time.Second), retryAt)
	blocked, retryAt = sourceBlockResponse(http.StatusForbidden, http.Header{"Retry-After": []string{now.Add(time.Minute).Format(http.TimeFormat)}}, nil, now)
	require.True(t, blocked)
	require.Equal(t, now.Add(time.Minute), retryAt)
	blocked, _ = sourceBlockResponse(http.StatusOK, nil, []byte("CAPTCHA"), now)
	require.True(t, blocked)
	blocked, _ = sourceBlockResponse(http.StatusOK, nil, []byte("normal page"), now)
	require.False(t, blocked)
}

func TestSourceAdmissionRules(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name   string
		state  sourceRequestState
		active bool
		code   string
	}{
		{"ready", sourceRequestState{NextStartAt: now}, false, ""},
		{"cooldown", sourceRequestState{NextStartAt: now.Add(time.Second)}, false, "source_cooldown"},
		{"busy", sourceRequestState{AdmissionID: "request"}, true, "source_busy"},
		{"unresolved", sourceRequestState{AdmissionID: "request"}, false, "source_paused"},
		{"blocked", sourceRequestState{BlockReason: "blocked"}, false, "source_paused"},
	} {
		t.Run(tc.name, func(t *testing.T) { require.Equal(t, tc.code, admissionDenial(tc.state, tc.active, now)) })
	}
}

func TestSourceGateRejectsInvalidInput(t *testing.T) {
	gate := &sourceGate{active: make(map[string]string)}
	err := gate.begin(context.Background(), "", "request", 10*time.Second, time.Second, time.Now())
	require.ErrorIs(t, err, ErrInvalidInput)
	err = gate.finish(context.Background(), "source", "request", time.Now(), 10*time.Second, false, time.Time{})
	require.ErrorIs(t, err, ErrInvalidInput)
	var denial error = &sourceAdmissionError{Code: "source_busy"}
	require.EqualError(t, denial, "source_busy")
}

func TestSourceDialPinsApprovedAddress(t *testing.T) {
	called := ""
	resolve := func(context.Context, string) ([]netip.Addr, error) {
		return []netip.Addr{netip.MustParseAddr("8.8.8.8")}, nil
	}
	connect := func(_ context.Context, _, address string) (net.Conn, error) {
		called = address
		return nil, errors.New("test connection")
	}
	dial := sourceDialer("shop.example", "443", false, resolve, connect)
	_, _ = dial(context.Background(), "tcp", "shop.example:443")
	require.Equal(t, "8.8.8.8:443", called)
	called = ""
	_, err := dial(context.Background(), "tcp", "other.example:443")
	require.Error(t, err)
	require.Empty(t, called)
	blocked := func(context.Context, string) ([]netip.Addr, error) {
		return []netip.Addr{netip.MustParseAddr("169.254.169.254")}, nil
	}
	_, err = sourceDialer("shop.example", "443", false, blocked, connect)(context.Background(), "tcp", "shop.example:443")
	require.Error(t, err)
	require.Empty(t, called)
	_, err = sourceDialer("cdn.example", "443", false, blocked, connect)(context.Background(), "tcp", "cdn.example:443")
	require.Error(t, err)
	require.Empty(t, called)
	_, err = dial(context.Background(), "tcp", "shop.example:8080")
	require.Error(t, err)
	require.Empty(t, called)
	_, err = sourceDialer("shop.example", "443", true, resolve, connect)(context.Background(), "tcp", "shop.example:443")
	require.Error(t, err)
	require.Empty(t, called)
}

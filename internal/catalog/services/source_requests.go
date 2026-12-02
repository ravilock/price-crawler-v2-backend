package services

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
)

var excludedSourceNetworks = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"), netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"), netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"), netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"), netip.MustParsePrefix("2001::/23"),
	netip.MustParsePrefix("2001:db8::/32"), netip.MustParsePrefix("2002::/16"),
	netip.MustParsePrefix("3fff::/20"),
}

type sourceRequestState = models.SourceRequestState

type sourceRepository interface {
	LoadOrCreate(context.Context, string, time.Time) (sourceRequestState, error)
	UnresolvedRetry(context.Context, string, string) (time.Time, error)
	MarkUnresolved(context.Context, string, string, time.Time, time.Time) error
	Reserve(context.Context, string, string, time.Time, time.Time) (bool, error)
	Finish(context.Context, string, string, time.Time, time.Time, bool, time.Time) (bool, error)
	Cancel(context.Context, string, string, time.Time) (bool, error)
}

func admissionDenial(state sourceRequestState, active bool, now time.Time) string {
	if state.BlockReason != "" {
		return "source_paused"
	}
	if state.AdmissionID != "" {
		if !state.LeaseExpiresAt.IsZero() {
			if now.Before(state.LeaseExpiresAt) {
				return "source_busy"
			}
		} else {
			if active {
				return "source_busy"
			}
			return "source_paused"
		}
	}
	if now.Before(state.NextStartAt) {
		return "source_cooldown"
	}
	return ""
}

type sourceAdmissionError struct {
	Code    string
	RetryAt time.Time
}

func (e *sourceAdmissionError) Error() string { return e.Code }

type sourceGate struct {
	repository sourceRepository
	mu         sync.Mutex
	active     map[string]string
}

// begin records the admission before the caller makes a source request.
func (g *sourceGate) begin(ctx context.Context, sourceID, requestID string, interval, requestLimit time.Duration, now time.Time) error {
	if sourceID == "" || requestID == "" || interval < 10*time.Second || requestLimit <= 0 {
		return ErrInvalidInput
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.active == nil {
		g.active = make(map[string]string)
	}
	state, err := g.repository.LoadOrCreate(ctx, sourceID, now)
	if err != nil {
		return err
	}
	code := admissionDenial(state, g.active[sourceID] != "", now)
	if code != "" {
		if code == "source_paused" && state.BlockReason == "" && state.AdmissionID != "" {
			retryAt := now.Add(interval)
			if state.NextStartAt.After(retryAt) {
				retryAt = state.NextStartAt
			}
			attemptRetry, err := g.repository.UnresolvedRetry(ctx, sourceID, state.AdmissionID)
			if err != nil {
				return err
			}
			if attemptRetry.After(retryAt) {
				retryAt = attemptRetry
			}
			if err := g.repository.MarkUnresolved(ctx, sourceID, state.AdmissionID, retryAt, now); err != nil {
				return err
			}
			state.RetryAt = retryAt
		}
		retry := state.NextStartAt
		if !state.RetryAt.IsZero() {
			retry = state.RetryAt
		}
		return &sourceAdmissionError{Code: code, RetryAt: retry}
	}
	matched, err := g.repository.Reserve(ctx, sourceID, requestID, now, now.Add(interval+requestLimit))
	if err != nil {
		return err
	}
	if !matched {
		return &sourceAdmissionError{Code: "source_busy"}
	}
	g.active[sourceID] = requestID
	return nil
}

// finish keeps a block until an Admin clears it.
func (g *sourceGate) finish(ctx context.Context, sourceID, requestID string, startedAt time.Time, interval time.Duration, blocked bool, retryAt time.Time) error {
	if interval < 10*time.Second || startedAt.IsZero() {
		return ErrInvalidInput
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.active[sourceID] != requestID {
		return ErrInvalidInput
	}
	defer delete(g.active, sourceID)
	next := startedAt.Add(interval)
	if retryAt.After(startedAt.Add(interval)) {
		next = retryAt
	}
	if blocked {
		if retryAt.Before(startedAt.Add(interval)) {
			retryAt = startedAt.Add(interval)
		}
	}
	matched, err := g.repository.Finish(ctx, sourceID, requestID, next, time.Now().UTC(), blocked, retryAt)
	if err != nil {
		return err
	}
	if !matched {
		return errors.New("source admission changed")
	}
	return nil
}

func (g *sourceGate) cancel(ctx context.Context, sourceID, requestID string, now time.Time) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.active[sourceID] != requestID {
		return ErrInvalidInput
	}
	defer delete(g.active, sourceID)
	matched, err := g.repository.Cancel(ctx, sourceID, requestID, now)
	if err != nil {
		return err
	}
	if !matched {
		return errors.New("source admission changed")
	}
	return nil
}

// domainClaimRepository is the shared admission record for one normalized
// domain. API and worker processes use the same atomic claim.
type domainClaimRepository interface {
	Claim(context.Context, string, string, time.Time, time.Time, time.Time) (bool, error)
	State(context.Context, string) (models.SourceRequestState, error)
	Finish(context.Context, string, string, time.Time, string, string, time.Time) (bool, error)
}

type domainRequest struct {
	repository domainClaimRepository
	domain     string
	token      string
	cancel     context.CancelFunc
}

// beginDomainRequest claims one domain slot. The request deadline stays before
// the lease expiry so a slow request cannot hold the domain past its lease.
func beginDomainRequest(ctx context.Context, repository domainClaimRepository, domain, token string, interval, limit time.Duration) (context.Context, *domainRequest, error) {
	if repository == nil || interval < 10*time.Second || limit <= 0 || token == "" {
		return nil, nil, ErrInvalidInput
	}
	now := time.Now().UTC()
	deadline := now.Add(limit)
	leaseUntil := deadline.Add(time.Second)
	claimed, err := repository.Claim(ctx, domain, token, now, leaseUntil, leaseUntil.Add(interval))
	if err != nil {
		return nil, nil, err
	}
	if !claimed {
		state, err := repository.State(ctx, domain)
		if err != nil {
			return nil, nil, err
		}
		denial := &sourceAdmissionError{Code: "source_cooldown", RetryAt: state.NextStartAt}
		if state.BlockReason != "" {
			denial.Code, denial.RetryAt = "source_paused", state.RetryAt
		} else if state.AdmissionID != "" && state.LeaseExpiresAt.After(now) {
			denial.Code = "source_busy"
			denial.RetryAt = state.NextStartAt
		}
		return nil, nil, denial
	}
	requestContext, cancel := context.WithDeadline(ctx, deadline)
	return requestContext, &domainRequest{repository: repository, domain: domain, token: token, cancel: cancel}, nil
}

func (r *domainRequest) finish(ctx context.Context, blockID, reason string, retryAt time.Time) (bool, error) {
	r.cancel()
	return r.repository.Finish(ctx, r.domain, r.token, time.Now().UTC(), blockID, reason, retryAt)
}

func publicSourceAddress(address netip.Addr) bool {
	address = address.Unmap()
	if !address.IsValid() || !address.IsGlobalUnicast() || address.IsPrivate() || address.IsLinkLocalUnicast() {
		return false
	}
	for _, network := range excludedSourceNetworks {
		if network.Contains(address) {
			return false
		}
	}
	if address.Is6() && !netip.MustParsePrefix("2000::/3").Contains(address) {
		return false
	}
	return true
}

type sourceResolver func(context.Context, string) ([]netip.Addr, error)
type sourceConnector func(context.Context, string, string) (net.Conn, error)

func approvedRedirectTarget(source sourceDocument, previous, location string) (string, error) {
	if !source.Active || (source.Scope != "live" && source.Scope != "test") || strings.TrimSpace(location) == "" {
		return "", ErrURLNotApproved
	}
	base, err := url.Parse(previous)
	if err != nil {
		return "", ErrURLNotApproved
	}
	reference, err := url.Parse(location)
	if err != nil {
		return "", ErrURLNotApproved
	}
	target := base.ResolveReference(reference)
	host := strings.ToLower(target.Hostname())
	if !slices.Contains(source.RedirectHosts, host) {
		return "", ErrURLNotApproved
	}
	redirectPolicy := source
	redirectPolicy.Host = host
	return normalizeOfferURL(redirectPolicy, target.String())
}

func sourceBlockResponse(status int, header http.Header, body []byte, now time.Time) (bool, time.Time) {
	blocked := status == http.StatusForbidden || status == http.StatusTooManyRequests || strings.Contains(strings.ToLower(string(body)), "captcha")
	if status == http.StatusServiceUnavailable && header.Get("Retry-After") != "" {
		blocked = true
	}
	if !blocked {
		return false, time.Time{}
	}
	retryAt := retryAfterHeader(header, now)
	return true, retryAt
}

func retryAfterHeader(header http.Header, now time.Time) time.Time {
	retryAt := now
	value := strings.TrimSpace(header.Get("Retry-After"))
	if seconds, err := strconv.ParseUint(value, 10, 64); err == nil && seconds > 0 {
		maxSeconds := uint64((1<<63 - 1) / int64(time.Second))
		if seconds > maxSeconds {
			seconds = maxSeconds
		}
		retryAt = now.Add(time.Duration(seconds) * time.Second)
	} else if value != "" && strings.Trim(value, "0123456789") == "" && len(value) > 19 {
		retryAt = now.Add(time.Duration(1<<63 - 1))
	} else if date, err := http.ParseTime(value); err == nil && date.After(now) {
		retryAt = date.UTC()
	}
	return retryAt
}

func newSourceClient(source sourceDocument, rawURL string) (*http.Client, string, error) {
	if !source.Active || (source.Scope != "live" && source.Scope != "test") {
		return nil, "", ErrURLNotApproved
	}
	normalized, err := normalizeOfferURL(source, rawURL)
	if err != nil {
		return nil, "", err
	}
	target, err := url.Parse(normalized)
	if err != nil {
		return nil, "", ErrURLNotApproved
	}
	port := target.Port()
	if port == "" {
		if target.Scheme == "https" {
			port = "443"
		} else {
			port = "80"
		}
	}
	resolve := func(ctx context.Context, host string) ([]netip.Addr, error) {
		return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	}
	dialer := &net.Dialer{Timeout: 4 * time.Second}
	transport := &http.Transport{DialContext: sourceDialer(target.Hostname(), port, source.Scope == "test", resolve, dialer.DialContext), DisableKeepAlives: true}
	client := &http.Client{Transport: transport, Timeout: 4 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return client, normalized, nil
}

// sourceDialer connects to the address that passed the source policy.
func sourceDialer(approvedHost, approvedPort string, testScope bool, resolve sourceResolver, connect sourceConnector) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(address)
		if err != nil || !strings.EqualFold(host, approvedHost) || port != approvedPort || (network != "tcp" && network != "tcp4" && network != "tcp6") {
			return nil, errors.New("source destination is not approved")
		}
		addresses, err := resolve(ctx, host)
		if err != nil {
			return nil, errors.New("source name lookup failed")
		}
		for _, resolved := range addresses {
			resolved = resolved.Unmap()
			if (testScope && !resolved.IsLoopback()) || (!testScope && !publicSourceAddress(resolved)) {
				continue
			}
			return connect(ctx, network, net.JoinHostPort(resolved.String(), port))
		}
		return nil, errors.New("source address is not approved")
	}
}

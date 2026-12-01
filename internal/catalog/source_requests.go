package catalog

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

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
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

type sourceRequestState struct {
	ID          string    `bson:"_id"`
	NextStartAt time.Time `bson:"next_start_at"`
	AdmissionID string    `bson:"admission_request_id"`
	BlockReason string    `bson:"block_reason"`
	RetryAt     time.Time `bson:"retry_at"`
}

func admissionDenial(state sourceRequestState, active bool, now time.Time) string {
	if state.BlockReason != "" {
		return "source_paused"
	}
	if state.AdmissionID != "" {
		if active {
			return "source_busy"
		}
		return "source_paused"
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
	states *mongo.Collection
	mu     sync.Mutex
	active map[string]string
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
	var state sourceRequestState
	err := g.states.FindOne(ctx, bson.M{"_id": sourceID}).Decode(&state)
	if errors.Is(err, mongo.ErrNoDocuments) {
		state = sourceRequestState{ID: sourceID, NextStartAt: now}
		_, err = g.states.InsertOne(ctx, bson.M{"_id": sourceID, "next_start_at": now, "updated_at": now})
		if mongo.IsDuplicateKeyError(err) {
			err = g.states.FindOne(ctx, bson.M{"_id": sourceID}).Decode(&state)
		}
	}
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
			var attempt struct {
				RetryAt time.Time `bson:"retry_at"`
			}
			err := g.states.Database().Collection("collection_attempts").FindOne(ctx, bson.M{"_id": state.AdmissionID, "source_id": sourceID}).Decode(&attempt)
			if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
				return err
			}
			if attempt.RetryAt.After(retryAt) {
				retryAt = attempt.RetryAt
			}
			filter := bson.M{"_id": sourceID, "admission_request_id": state.AdmissionID, "block_reason": bson.M{"$exists": false}}
			block := bson.M{"block_id": state.AdmissionID, "block_reason": "unresolved_admission", "retry_at": retryAt, "updated_at": now}
			_, err = g.states.UpdateOne(ctx, filter, bson.M{"$set": block})
			if err != nil {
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
	filter := bson.M{"_id": sourceID, "admission_request_id": bson.M{"$exists": false}, "block_reason": bson.M{"$exists": false}, "next_start_at": bson.M{"$lte": now}}
	reservation := bson.M{"admission_request_id": requestID, "next_start_at": now.Add(interval + requestLimit), "updated_at": now}
	result, err := g.states.UpdateOne(ctx, filter, bson.M{"$set": reservation})
	if err != nil {
		return err
	}
	if result.MatchedCount != 1 {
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
	fields := bson.M{"next_start_at": startedAt.Add(interval), "updated_at": time.Now().UTC()}
	if retryAt.After(startedAt.Add(interval)) {
		fields["next_start_at"] = retryAt
	}
	update := bson.M{"$set": fields}
	if blocked {
		if retryAt.Before(startedAt.Add(interval)) {
			retryAt = startedAt.Add(interval)
		}
		fields["block_id"] = requestID
		fields["block_reason"] = "source_blocked"
		fields["retry_at"] = retryAt
	} else {
		update["$unset"] = bson.M{"admission_request_id": ""}
	}
	result, err := g.states.UpdateOne(ctx, bson.M{"_id": sourceID, "admission_request_id": requestID}, update)
	if err != nil {
		return err
	}
	if result.MatchedCount != 1 {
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
	filter := bson.M{"_id": sourceID, "admission_request_id": requestID}
	update := bson.M{"$set": bson.M{"next_start_at": now, "updated_at": now}, "$unset": bson.M{"admission_request_id": ""}}
	result, err := g.states.UpdateOne(ctx, filter, update)
	if err != nil {
		return err
	}
	if result.MatchedCount != 1 {
		return errors.New("source admission changed")
	}
	return nil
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

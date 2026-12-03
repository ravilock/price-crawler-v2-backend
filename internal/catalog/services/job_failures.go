package services

import (
	"math/rand"
	"net/http"
	"strings"
	"time"
)

// maxCollectionAttempts is the first attempt plus the FR-006 retry budget.
const maxCollectionAttempts = int32(4)

const (
	retryBaseDelay = 10 * time.Second
	retryMaxDelay  = 10 * time.Minute
	retryJitter    = 5 * time.Second
)

// failureClass tells the worker how to close or defer one cycle.
type failureClass int

const (
	failureRetry failureClass = iota
	failurePause
	failureTerminal
)

// sourceFailure is the classified outcome of one store response.
type sourceFailure struct {
	Class      failureClass
	Reason     string
	RetryAfter time.Time
}

// classifySourceResponse separates temporary errors from blocks and terminal
// errors under FR-006 and FR-007. Ordinary throttling and 5xx responses retry;
// HTTP 403, a CAPTCHA, and an explicit block pause the source.
func classifySourceResponse(status int, header http.Header, body []byte, now time.Time) sourceFailure {
	lower := strings.ToLower(string(body))
	if status == http.StatusForbidden || status == http.StatusUnauthorized || strings.Contains(lower, "captcha") {
		return sourceFailure{Class: failurePause, Reason: "source_blocked", RetryAfter: retryAfterHeader(header, now)}
	}
	if status == http.StatusTooManyRequests || (status >= 500 && status <= 599) {
		return sourceFailure{Class: failureRetry, Reason: "source_unreachable", RetryAfter: retryAfterHeader(header, now)}
	}
	return sourceFailure{Class: failureTerminal, Reason: "source_data_invalid"}
}

// retryAllowed reports whether the FR-006 retry budget has room.
func retryAllowed(attemptCount int32) bool { return attemptCount < maxCollectionAttempts }

// retryBackoff returns exponential backoff with jitter for one attempt.
func retryBackoff(attemptCount int32) time.Duration {
	attempt := max(attemptCount, 1)
	base := time.Duration(int64(1)<<uint(attempt)) * retryBaseDelay
	if base > retryMaxDelay || base <= 0 {
		base = retryMaxDelay
	}
	return base + time.Duration(rand.Int63n(int64(retryJitter)))
}

// nextRetryAt obeys both the backoff and any Retry-After value.
func nextRetryAt(now time.Time, attemptCount int32, retryAfter time.Time) time.Time {
	at := now.Add(retryBackoff(attemptCount))
	if retryAfter.After(at) {
		at = retryAfter
	}
	return at
}

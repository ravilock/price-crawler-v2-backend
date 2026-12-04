package services

import (
	"os"
	"strconv"
	"strings"
)

// defaultMaxActiveOfferLimit caps how many active offers a source policy may
// request when MAX_ACTIVE_OFFER_LIMIT is not configured.
const defaultMaxActiveOfferLimit = 600

// maxActiveOfferLimit returns the configured cap on a source's active offer
// limit. It is read from MAX_ACTIVE_OFFER_LIMIT and defaults to 600.
func maxActiveOfferLimit() int32 {
	if raw := strings.TrimSpace(os.Getenv("MAX_ACTIVE_OFFER_LIMIT")); raw != "" {
		if parsed, err := strconv.ParseInt(raw, 10, 32); err == nil && parsed >= 1 {
			return int32(parsed)
		}
	}
	return defaultMaxActiveOfferLimit
}

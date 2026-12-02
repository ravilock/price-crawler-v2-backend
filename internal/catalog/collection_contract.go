package catalog

import "time"

type CollectionResult struct {
	RequestID   string     `json:"requestId"`
	OfferID     string     `json:"offerId"`
	Status      string     `json:"status"`
	Reason      string     `json:"reason,omitempty"`
	CollectedAt *time.Time `json:"collectedAt,omitempty"`
	RetryAt     *time.Time `json:"retryAt,omitempty"`
}

type CollectionError struct {
	Code    string
	RetryAt *time.Time
}

func (e *CollectionError) Error() string { return e.Code }

package catalog

import (
	"errors"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"net"
	"net/url"
	"path"
	"slices"
	"strings"
	"time"
)

var (
	ErrURLNotApproved       = errors.New("URL not approved")
	ErrOfferLimit           = errors.New("offer limit reached")
	ErrDiscoveryNotApproved = errors.New("discovery not approved")
)

type DuplicateOfferError struct{ ID string }

func (e *DuplicateOfferError) Error() string { return "duplicate offer" }

type OfferValidationError struct{ Fields map[string]string }

func (e *OfferValidationError) Error() string { return "invalid offer" }
func (e *OfferValidationError) Unwrap() error { return ErrInvalidInput }

type sourceDocument = models.SourceRecord
type SourceRecord = models.SourceRecord

type OperatorSource struct {
	ID               string  `json:"id"`
	Name             string  `json:"name"`
	Category         string  `json:"category"`
	Domain           string  `json:"domain,omitempty"`
	DiscoveryMode    *string `json:"discoveryMode"`
	ActiveOfferLimit int32   `json:"activeOfferLimit"`
	State            string  `json:"state"`
}

type SourcePage struct {
	Items      []OperatorSource `json:"items"`
	NextCursor *string          `json:"nextCursor"`
}

type OperatorLink struct {
	ProductID         string `json:"productId"`
	EvidenceMethod    string `json:"evidenceMethod"`
	EvidenceReference string `json:"evidenceReference"`
	GTIN              string `json:"gtin,omitempty"`
	Brand             string `json:"brand,omitempty"`
	Model             string `json:"model,omitempty"`
}

type OperatorOffer struct {
	ID             string             `json:"id"`
	SourceID       string             `json:"sourceId"`
	Source         *OperatorSource    `json:"source,omitempty"`
	URL            string             `json:"url"`
	Linked         bool               `json:"linked"`
	Link           *OperatorLink      `json:"link,omitempty"`
	LastCollection *CollectionSummary `json:"lastCollection,omitempty"`
}

type CollectionSummary struct {
	RequestID string    `bson:"_id" json:"requestId"`
	Status    string    `bson:"status" json:"status"`
	StartedAt time.Time `bson:"started_at" json:"startedAt"`
}

type OfferRecord = models.OfferRecord

func NormalizeOfferURL(source SourceRecord, raw string) (string, error) {
	return normalizeOfferURL(source, raw)
}

type OfferPage struct {
	Items      []OperatorOffer `json:"items"`
	NextCursor *string         `json:"nextCursor"`
}

// OperatorOfferQuery is one operator offer list request. Q matches the latest
// observation title, the linked product title, or the normalized URL.
type OperatorOfferQuery struct {
	Cursor    string
	Limit     int
	Q         string
	Domain    string
	Status    string
	Freshness string
}

// OperatorProductQuery is one operator product list request.
type OperatorProductQuery struct {
	Cursor string
	Limit  int
	Q      string
}

// DashboardCounts holds the four operations counts at one evaluation time.
type DashboardCounts struct {
	FreshOffers       int64
	ExpiredOffers     int64
	FailedCollections int64
	PendingReviews    int64
}

// OperatorCount is one dashboard count with its detail path.
type OperatorCount struct {
	Count      int64  `json:"count"`
	DetailPath string `json:"detailPath"`
}

// OperatorDashboard is the operations summary. Status selects one count entry.
type OperatorDashboard struct {
	AsOf              string         `json:"asOf"`
	FreshOffers       *OperatorCount `json:"freshOffers,omitempty"`
	ExpiredOffers     *OperatorCount `json:"expiredOffers,omitempty"`
	FailedCollections *OperatorCount `json:"failedCollections,omitempty"`
	PendingReviews    *OperatorCount `json:"pendingReviews,omitempty"`
}

func normalizeOfferURL(source sourceDocument, raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.User != nil || u.Opaque != "" || u.Hostname() == "" {
		return "", ErrURLNotApproved
	}
	u.Scheme = strings.ToLower(u.Scheme)
	host := strings.ToLower(u.Hostname())
	cleanPath := strings.TrimSuffix(u.Path, "/")
	if cleanPath == "" {
		cleanPath = "/"
	}
	if (u.Scheme != "http" && u.Scheme != "https") || host != source.Host || u.RawPath != "" || strings.ContainsAny(u.Path, "\\%") || path.Clean(cleanPath) != cleanPath {
		return "", ErrURLNotApproved
	}
	port := u.Port()
	if (u.Scheme == "http" && port == "80") || (u.Scheme == "https" && port == "443") {
		port = ""
	}
	if port != "" {
		allowed := false
		if source.Scope == "test" {
			for _, sample := range source.SampleURLs {
				parsed, e := url.Parse(sample)
				if e == nil && parsed.Scheme == u.Scheme && strings.EqualFold(parsed.Hostname(), host) && parsed.Port() == port {
					allowed = true
					break
				}
			}
		}
		if !allowed {
			return "", ErrURLNotApproved
		}
		u.Host = net.JoinHostPort(host, port)
	} else {
		u.Host = host
	}
	allowed := false
	for _, prefix := range source.AllowedPaths {
		if u.Path == prefix || strings.HasPrefix(u.Path, strings.TrimSuffix(prefix, "/")+"/") {
			allowed = true
			break
		}
	}
	if !allowed {
		return "", ErrURLNotApproved
	}
	query, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return "", ErrURLNotApproved
	}
	for key := range query {
		found := slices.Contains(source.AllowedQueryParameters, key)
		if !found {
			return "", ErrURLNotApproved
		}
	}
	u.RawQuery = query.Encode()
	u.ForceQuery = false
	u.Fragment = ""
	return u.String(), nil
}

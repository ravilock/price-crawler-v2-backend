package services

import (
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// maxOfferImageBytes caps one stored image. The image is kept at its original
// size because this stack only runs locally.
const maxOfferImageBytes = 8 << 20

var errImageNotApproved = errors.New("image is not approved")

// offerImageStore is an optional repository capability. Keeping it separate
// lets workers without image support keep working.
type offerImageStore interface {
	SaveOfferImage(context.Context, bson.ObjectID, models.OfferImage) error
}

// imageDialer resolves the image host and connects only to an address that the
// source policy permits: public addresses for live sources, loopback for the
// controlled test store.
func imageDialer(testScope bool, resolve sourceResolver, connect sourceConnector) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(address)
		if err != nil || (network != "tcp" && network != "tcp4" && network != "tcp6") {
			return nil, errImageNotApproved
		}
		addresses, err := resolve(ctx, host)
		if err != nil {
			return nil, errors.New("image name lookup failed")
		}
		for _, resolved := range addresses {
			resolved = resolved.Unmap()
			if (testScope && !resolved.IsLoopback()) || (!testScope && !publicSourceAddress(resolved)) {
				continue
			}
			return connect(ctx, network, net.JoinHostPort(resolved.String(), port))
		}
		return nil, errImageNotApproved
	}
}

func newImageClient(testScope bool) *http.Client {
	resolve := func(ctx context.Context, host string) ([]netip.Addr, error) {
		return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	}
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	transport := &http.Transport{DialContext: imageDialer(testScope, resolve, dialer.DialContext), DisableKeepAlives: true}
	return &http.Client{Transport: transport, Timeout: 15 * time.Second}
}

// resolveImageURL resolves the page image against the offer URL and rejects a
// destination that is not plain http(s).
func resolveImageURL(base, reference string) (string, error) {
	baseURL, err := url.Parse(base)
	if err != nil {
		return "", errImageNotApproved
	}
	parsed, err := url.Parse(strings.TrimSpace(reference))
	if err != nil {
		return "", errImageNotApproved
	}
	target := baseURL.ResolveReference(parsed)
	if (target.Scheme != "http" && target.Scheme != "https") || target.Host == "" || target.User != nil {
		return "", errImageNotApproved
	}
	return target.String(), nil
}

// fetchOfferImage downloads one approved image and returns it as base64. It is
// best-effort: any failure leaves price collection unaffected.
func fetchOfferImage(ctx context.Context, rawURL string, testScope bool) (*models.OfferImage, error) {
	parsed, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.User != nil || parsed.Fragment != "" {
		return nil, errImageNotApproved
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, parsed.String(), nil)
	if err != nil {
		return nil, errImageNotApproved
	}
	request.Header.Set("Accept", "image/*")
	response, err := newImageClient(testScope).Do(request)
	if err != nil {
		return nil, err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return nil, errImageNotApproved
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, maxOfferImageBytes+1))
	if err != nil || len(data) == 0 || len(data) > maxOfferImageBytes {
		return nil, errImageNotApproved
	}
	contentType, ok := offerImageContentType(response.Header.Get("Content-Type"), data)
	if !ok {
		return nil, errImageNotApproved
	}
	return &models.OfferImage{
		SourceURL:   parsed.String(),
		ContentType: contentType,
		DataBase64:  base64.StdEncoding.EncodeToString(data),
		FetchedAt:   time.Now().UTC(),
	}, nil
}

// offerImageContentType trusts the sniffed bytes first and the declared header
// second. SVG and every other type are rejected.
func offerImageContentType(declared string, data []byte) (string, bool) {
	declared = strings.ToLower(strings.TrimSpace(strings.Split(declared, ";")[0]))
	sniffed := strings.ToLower(strings.TrimSpace(strings.Split(http.DetectContentType(data), ";")[0]))
	if allowedOfferImageType(sniffed) {
		return sniffed, true
	}
	if allowedOfferImageType(declared) {
		return declared, true
	}
	return "", false
}

func allowedOfferImageType(value string) bool {
	return value == "image/jpeg" || value == "image/png" || value == "image/webp"
}

// captureOfferImage downloads the offer page image and stores it on the offer.
// It is best-effort: any failure is logged and never fails the price cycle.
func (s *CollectionService) captureOfferImage(ctx context.Context, offer offerDocument, source sourceDocument, observed controlledObservation) {
	if strings.TrimSpace(observed.ImageURL) == "" {
		return
	}
	store, ok := s.repository.(offerImageStore)
	if !ok {
		return
	}
	resolved, err := resolveImageURL(offer.URL, observed.ImageURL)
	if err != nil {
		return
	}
	if offer.Image != nil && offer.Image.SourceURL == resolved {
		return
	}
	fetchCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	image, err := fetchOfferImage(fetchCtx, resolved, source.Scope == "test")
	if err != nil {
		s.logImageFailure(source, offer.ID)
		return
	}
	saveCtx, saveCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer saveCancel()
	if err := store.SaveOfferImage(saveCtx, offer.ID, *image); err != nil {
		s.logImageFailure(source, offer.ID)
	}
}

func (s *CollectionService) logImageFailure(source sourceDocument, offerID bson.ObjectID) {
	s.logEvent(storeLogEvent{Stage: storeStageWorkerRequest, Source: source.ID, Operation: storeOperationCollection, OfferID: offerID.Hex(), Time: time.Now().UTC(), Outcome: storeOutcomeFailed})
}

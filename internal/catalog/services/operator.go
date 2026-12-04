package services

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/assemblers"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type OperatorRepository interface {
	InsertProduct(context.Context, catalog.ProductRecord) error
	FindProduct(context.Context, bson.ObjectID) (catalog.ProductRecord, error)
	ListOperatorProducts(context.Context, catalog.OperatorProductQuery) (catalog.OperatorProductPage, error)
	InsertOfferLink(context.Context, bson.ObjectID, catalog.LinkRecord) (bool, error)
	FindOfferLink(context.Context, bson.ObjectID) (*catalog.LinkRecord, error)
	ListSources(context.Context, string, int) (catalog.SourcePage, error)
	LockOfferCapacity() func()
	FindActiveSource(context.Context, string) (catalog.SourceRecord, error)
	FindOfferByURL(context.Context, string) (catalog.OfferRecord, error)
	FindOfferByID(context.Context, bson.ObjectID) (catalog.OfferRecord, error)
	CountActiveOffers(context.Context, string) (int64, error)
	InsertOffer(context.Context, catalog.OfferRecord, time.Time) error
	ActivateOffer(context.Context, bson.ObjectID, time.Time) (bool, error)
	GetOffer(context.Context, string) (catalog.OperatorOffer, error)
	ListOffers(context.Context, catalog.OperatorOfferQuery) (catalog.OfferPage, error)
	DashboardCounts(context.Context, string, time.Time) (catalog.DashboardCounts, error)
}

type Operator struct {
	OperatorRepository
	capacity *OfferCapacityService
	now      func() time.Time
}

func NewOperator(repository OperatorRepository, capacity ...*OfferCapacityService) *Operator {
	service := &Operator{OperatorRepository: repository, now: func() time.Time { return time.Now().UTC() }}
	if len(capacity) != 0 {
		service.capacity = capacity[0]
	}
	return service
}

// Dashboard returns the four operations counts with their detail paths. A
// status selects one count entry.
func (s *Operator) Dashboard(ctx context.Context, domain, status string) (catalog.OperatorDashboard, error) {
	status = strings.ToLower(strings.TrimSpace(status))
	switch status {
	case "", "current", "expired", "failed", "pending":
	default:
		return catalog.OperatorDashboard{}, catalog.ErrInvalidInput
	}
	domain = strings.ToLower(strings.TrimSpace(domain))
	asOf := s.now()
	counts, err := s.DashboardCounts(ctx, domain, asOf)
	if err != nil {
		return catalog.OperatorDashboard{}, err
	}
	dashboard := catalog.OperatorDashboard{AsOf: asOf.UTC().Format(time.RFC3339)}
	const base = "/api/v1/operations/catalog"
	domainQuery := ""
	if domain != "" {
		domainQuery = "&domain=" + url.QueryEscape(domain)
	}
	entries := map[string]*catalog.OperatorCount{
		"current": {Count: counts.FreshOffers, DetailPath: base + "/offers?freshness=current" + domainQuery},
		"expired": {Count: counts.ExpiredOffers, DetailPath: base + "/offers?freshness=expired" + domainQuery},
		"failed":  {Count: counts.FailedCollections, DetailPath: base + "/jobs?operation=product_retrieval&status=failed" + domainQuery},
		"pending": {Count: counts.PendingReviews, DetailPath: base + "/reviews?status=pending" + domainQuery},
	}
	switch status {
	case "current":
		dashboard.FreshOffers = entries["current"]
	case "expired":
		dashboard.ExpiredOffers = entries["expired"]
	case "failed":
		dashboard.FailedCollections = entries["failed"]
	case "pending":
		dashboard.PendingReviews = entries["pending"]
	default:
		dashboard.FreshOffers = entries["current"]
		dashboard.ExpiredOffers = entries["expired"]
		dashboard.FailedCollections = entries["failed"]
		dashboard.PendingReviews = entries["pending"]
	}
	return dashboard, nil
}

func (s *Operator) RegisterOffer(ctx context.Context, sourceID, rawURL string) (catalog.OperatorOffer, error) {
	fields := make(map[string]string)
	if strings.TrimSpace(sourceID) == "" {
		fields["sourceId"] = "required"
	}
	if strings.TrimSpace(rawURL) == "" {
		fields["url"] = "required"
	}
	if len(fields) != 0 {
		return catalog.OperatorOffer{}, &catalog.OfferValidationError{Fields: fields}
	}
	source, err := s.FindActiveSource(ctx, sourceID)
	if err != nil {
		return catalog.OperatorOffer{}, err
	}
	normalized, err := catalog.NormalizeOfferURL(source, rawURL)
	if err != nil {
		return catalog.OperatorOffer{}, err
	}
	if s.capacity != nil {
		return s.registerWithCapacity(ctx, source, normalized)
	}
	unlock := s.LockOfferCapacity()
	defer unlock()
	existing, err := s.FindOfferByURL(ctx, normalized)
	if err == nil {
		return catalog.OperatorOffer{}, &catalog.DuplicateOfferError{ID: existing.ID.Hex()}
	}
	if !errors.Is(err, catalog.ErrOfferNotFound) {
		return catalog.OperatorOffer{}, err
	}
	count, err := s.CountActiveOffers(ctx, sourceID)
	if err != nil {
		return catalog.OperatorOffer{}, err
	}
	if source.Limit < 1 || source.Limit > maxActiveOfferLimit() || count >= int64(source.Limit) {
		return catalog.OperatorOffer{}, catalog.ErrOfferLimit
	}
	offer := catalog.OfferRecord{ID: bson.NewObjectID(), SourceID: sourceID, URL: normalized}
	if err := s.InsertOffer(ctx, offer, time.Now().UTC()); err != nil {
		return catalog.OperatorOffer{}, err
	}
	return assemblers.OperatorOffer(offer), nil
}

func (s *Operator) registerWithCapacity(ctx context.Context, source catalog.SourceRecord, normalized string) (catalog.OperatorOffer, error) {
	lease, err := s.capacity.Reserve(ctx, source.ID, source.Limit)
	if err != nil {
		return catalog.OperatorOffer{}, err
	}
	released := false
	defer func() {
		if !released {
			_ = lease.Release(context.Background())
		}
	}()
	existing, err := s.FindOfferByURL(ctx, normalized)
	if err == nil {
		if releaseErr := lease.Release(ctx); releaseErr != nil {
			return catalog.OperatorOffer{}, releaseErr
		}
		released = true
		return catalog.OperatorOffer{}, &catalog.DuplicateOfferError{ID: existing.ID.Hex()}
	}
	if !errors.Is(err, catalog.ErrOfferNotFound) {
		return catalog.OperatorOffer{}, err
	}
	offer := catalog.OfferRecord{ID: bson.NewObjectID(), SourceID: source.ID, URL: normalized}
	if err := s.InsertOffer(ctx, offer, time.Now().UTC()); err != nil {
		if existing, lookupErr := s.FindOfferByURL(ctx, normalized); lookupErr == nil {
			if releaseErr := lease.Release(ctx); releaseErr != nil {
				return catalog.OperatorOffer{}, releaseErr
			}
			released = true
			return catalog.OperatorOffer{}, &catalog.DuplicateOfferError{ID: existing.ID.Hex()}
		}
		return catalog.OperatorOffer{}, err
	}
	if err := lease.Commit(ctx); err != nil {
		return catalog.OperatorOffer{}, err
	}
	released = true
	return assemblers.OperatorOffer(offer), nil
}

// ReactivateOffer applies the current capacity limit. An active offer stays
// active; a lower limit never deactivates saved offers.
func (s *Operator) ReactivateOffer(ctx context.Context, rawOfferID, reason string) error {
	if strings.TrimSpace(reason) == "" {
		return catalog.ErrInvalidInput
	}
	offerID, err := bson.ObjectIDFromHex(rawOfferID)
	if err != nil {
		return catalog.ErrInvalidInput
	}
	offer, err := s.FindOfferByID(ctx, offerID)
	if err != nil {
		return err
	}
	if offer.Active {
		return nil
	}
	source, err := s.FindActiveSource(ctx, offer.SourceID)
	if err != nil {
		return err
	}
	if s.capacity == nil {
		count, err := s.CountActiveOffers(ctx, offer.SourceID)
		if err != nil {
			return err
		}
		if source.Limit < 1 || source.Limit > maxActiveOfferLimit() || count >= int64(source.Limit) {
			return catalog.ErrOfferLimit
		}
		matched, err := s.ActivateOffer(ctx, offerID, time.Now().UTC())
		if err != nil {
			return err
		}
		if !matched {
			return catalog.ErrOfferNotFound
		}
		return nil
	}
	lease, err := s.capacity.Reserve(ctx, source.ID, source.Limit)
	if err != nil {
		return err
	}
	matched, err := s.ActivateOffer(ctx, offerID, time.Now().UTC())
	if err != nil || !matched {
		_ = lease.Release(context.Background())
		if err != nil {
			return err
		}
		return catalog.ErrOfferNotFound
	}
	if err := lease.Commit(ctx); err != nil {
		return err
	}
	return nil
}

func (s *Operator) ApproveLink(ctx context.Context, offerID string, actorID bson.ObjectID, input catalog.LinkInput) error {
	offer, err := bson.ObjectIDFromHex(offerID)
	if err != nil || actorID.IsZero() {
		return catalog.ErrInvalidInput
	}
	productID, err := bson.ObjectIDFromHex(input.ProductID)
	if err != nil {
		return catalog.ErrInvalidInput
	}
	product, err := s.FindProduct(ctx, productID)
	if err != nil {
		return err
	}
	if err := validateLink(product, input); err != nil {
		return err
	}
	link := catalog.LinkRecord{ProductID: productID, EvidenceMethod: input.EvidenceMethod,
		EvidenceReference: strings.TrimSpace(input.EvidenceReference), ActorID: actorID, VerifiedAt: time.Now().UTC()}
	if input.EvidenceMethod == "gtin" {
		link.GTIN = input.ObservedGTIN
	} else {
		link.Brand = catalog.NormalizeText(input.ObservedBrand)
		link.Model = catalog.NormalizeText(input.ObservedModel)
	}
	inserted, err := s.InsertOfferLink(ctx, offer, link)
	if err != nil || inserted {
		return err
	}
	saved, err := s.FindOfferLink(ctx, offer)
	if err != nil {
		return err
	}
	if saved != nil && linksMatch(*saved, link) {
		return nil
	}
	return catalog.ErrLinkConflict
}

func validateLink(product catalog.ProductRecord, input catalog.LinkInput) error {
	if strings.TrimSpace(input.EvidenceReference) == "" {
		return &catalog.OfferValidationError{Fields: map[string]string{"evidenceReference": "required"}}
	}
	switch input.EvidenceMethod {
	case "gtin":
		if !catalog.ValidGTIN(input.ObservedGTIN) {
			return &catalog.OfferValidationError{Fields: map[string]string{"observedGtin": "format"}}
		}
		if !catalog.ValidGTIN(product.GTIN) {
			return &catalog.OfferValidationError{Fields: map[string]string{"productId": "format"}}
		}
		if input.ObservedGTIN != product.GTIN {
			return catalog.ErrIdentityMismatch
		}
	case "brand_model":
		fields := make(map[string]string)
		if catalog.NormalizeText(input.ObservedBrand) == "" {
			fields["observedBrand"] = "required"
		}
		if catalog.NormalizeText(input.ObservedModel) == "" {
			fields["observedModel"] = "required"
		}
		if catalog.NormalizeText(product.Brand) == "" || catalog.NormalizeText(product.Model) == "" {
			fields["productId"] = "format"
		}
		if len(fields) != 0 {
			return &catalog.OfferValidationError{Fields: fields}
		}
		if catalog.NormalizeText(input.ObservedBrand) != catalog.NormalizeText(product.Brand) || catalog.NormalizeText(input.ObservedModel) != catalog.NormalizeText(product.Model) {
			return catalog.ErrIdentityMismatch
		}
	default:
		return &catalog.OfferValidationError{Fields: map[string]string{"evidenceMethod": "format"}}
	}
	return nil
}

func linksMatch(a, b catalog.LinkRecord) bool {
	return a.ProductID == b.ProductID && a.EvidenceMethod == b.EvidenceMethod && a.EvidenceReference == b.EvidenceReference &&
		a.GTIN == b.GTIN && a.Brand == b.Brand && a.Model == b.Model
}

func (s *Operator) CreateProduct(ctx context.Context, productID string, input catalog.ProductInput) (catalog.OperatorProduct, bool, error) {
	id, err := bson.ObjectIDFromHex(productID)
	if err != nil {
		return catalog.OperatorProduct{}, false, catalog.ErrInvalidInput
	}
	doc, fields := prepareProduct(input)
	if len(fields) != 0 {
		return catalog.OperatorProduct{}, false, &catalog.ProductValidationError{Fields: fields}
	}
	doc.ID = id
	if err := s.InsertProduct(ctx, doc); err != nil {
		if !errors.Is(err, catalog.ErrDuplicateProduct) {
			return catalog.OperatorProduct{}, false, err
		}
		saved, err := s.FindProduct(ctx, id)
		if err != nil {
			return catalog.OperatorProduct{}, false, err
		}
		if !productsMatch(saved, doc) {
			return catalog.OperatorProduct{}, false, catalog.ErrProductConflict
		}
		return assemblers.OperatorProduct(saved), false, nil
	}
	return assemblers.OperatorProduct(doc), true, nil
}

func prepareProduct(input catalog.ProductInput) (catalog.ProductRecord, map[string]string) {
	fields := make(map[string]string)
	doc := catalog.ProductRecord{Title: catalog.NormalizeText(input.Title), Variant: catalog.Variant{Description: strings.TrimSpace(input.Variant.Description)}, Packaging: catalog.Packaging{Description: strings.TrimSpace(input.Packaging.Description), UnitCount: input.Packaging.UnitCount}}
	if doc.Title == "" {
		fields["title"] = "required"
	}
	if doc.Variant.Description == "" {
		fields["variant.description"] = "required"
	}
	if doc.Packaging.Description == "" {
		fields["packaging.description"] = "required"
	}
	if doc.Packaging.UnitCount < 1 {
		fields["packaging.unitCount"] = "unit_count"
	}
	for _, optional := range []struct {
		name  string
		value *string
		dest  *string
	}{
		{"brand", input.Brand, &doc.Brand}, {"model", input.Model, &doc.Model},
	} {
		if optional.value != nil {
			*optional.dest = strings.TrimSpace(*optional.value)
			if *optional.dest == "" {
				fields[optional.name] = "required"
			}
		}
	}
	if input.GTIN != nil {
		doc.GTIN = *input.GTIN
		if !catalog.ValidGTIN(doc.GTIN) {
			fields["gtin"] = "format"
		}
	}
	// A manual product already holds user-visible text, so its display values
	// match its identity values. The search keys fold that text for matching.
	doc.DisplayTitle = strings.TrimSpace(input.Title)
	doc.DisplayVariant = strings.TrimSpace(input.Variant.Description)
	doc.DisplayPackaging = strings.TrimSpace(input.Packaging.Description)
	doc.Search = catalog.ProductSearchKeys(doc.DisplayTitle, doc.Brand, doc.Model)
	return doc, fields
}

func productsMatch(a, b catalog.ProductRecord) bool {
	return catalog.NormalizeText(a.Title) == catalog.NormalizeText(b.Title) &&
		catalog.NormalizeText(a.Brand) == catalog.NormalizeText(b.Brand) &&
		catalog.NormalizeText(a.Model) == catalog.NormalizeText(b.Model) && a.GTIN == b.GTIN &&
		catalog.NormalizeText(a.Variant.Description) == catalog.NormalizeText(b.Variant.Description) &&
		catalog.NormalizeText(a.Packaging.Description) == catalog.NormalizeText(b.Packaging.Description) &&
		a.Packaging.UnitCount == b.Packaging.UnitCount
}

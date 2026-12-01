package catalog

import (
	"context"
	"errors"
	"net"
	"net/url"
	"path"
	"slices"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var (
	ErrURLNotApproved = errors.New("URL not approved")
	ErrOfferLimit     = errors.New("offer limit reached")
)

type DuplicateOfferError struct{ ID string }

func (e *DuplicateOfferError) Error() string { return "duplicate offer" }

type OfferValidationError struct{ Fields map[string]string }

func (e *OfferValidationError) Error() string { return "invalid offer" }
func (e *OfferValidationError) Unwrap() error { return ErrInvalidInput }

type sourceDocument struct {
	ID                     string   `bson:"_id"`
	Host                   string   `bson:"host"`
	Scope                  string   `bson:"scope"`
	Name                   string   `bson:"store_name"`
	Category               string   `bson:"category"`
	Active                 bool     `bson:"active"`
	Limit                  int32    `bson:"active_offer_limit"`
	AllowedPaths           []string `bson:"allowed_paths"`
	AllowedQueryParameters []string `bson:"allowed_query_parameters"`
	SampleURLs             []string `bson:"sample_urls"`
	MinimumIntervalSeconds int32    `bson:"minimum_interval_seconds"`
	RedirectHosts          []string `bson:"redirect_hosts"`
	AdapterVersion         string   `bson:"adapter_version"`
}

type OperatorSource struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Category string `json:"category"`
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

type offerDocument struct {
	ID       bson.ObjectID `bson:"_id"`
	SourceID string        `bson:"source_id"`
	URL      string        `bson:"normalized_url"`
	Link     *offerLink    `bson:"link"`
}

type OfferPage struct {
	Items      []OperatorOffer `json:"items"`
	NextCursor *string         `json:"nextCursor"`
}

func (o offerDocument) operator() OperatorOffer {
	result := OperatorOffer{ID: o.ID.Hex(), SourceID: o.SourceID, URL: o.URL, Linked: o.Link != nil}
	if o.Link != nil {
		result.Link = &OperatorLink{ProductID: o.Link.ProductID.Hex(), EvidenceMethod: o.Link.EvidenceMethod, EvidenceReference: o.Link.EvidenceReference, GTIN: o.Link.GTIN, Brand: o.Link.Brand, Model: o.Link.Model}
	}
	return result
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

func (s *PublicStore) ListSources(ctx context.Context, cursor string, limit int) (SourcePage, error) {
	page := SourcePage{Items: []OperatorSource{}}
	if limit < 1 || limit > 100 {
		return page, ErrInvalidInput
	}
	filter := bson.M{"active": true}
	if cursor != "" {
		last, err := decodeCursor(cursor, "operator_sources", "")
		if err != nil {
			return page, err
		}
		filter["_id"] = bson.M{"$gt": last.ID}
	}
	rows, err := s.products.Database().Collection("catalog_sources").Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}).SetLimit(int64(limit+1)))
	if err != nil {
		return page, err
	}
	defer func() { _ = rows.Close(ctx) }()
	var docs []sourceDocument
	if err := rows.All(ctx, &docs); err != nil {
		return page, err
	}
	if len(docs) > limit {
		docs = docs[:limit]
		page.NextCursor = encodeCursor(pageCursor{Route: "operator_sources", ID: docs[len(docs)-1].ID})
	}
	for _, source := range docs {
		page.Items = append(page.Items, OperatorSource{ID: source.ID, Name: source.Name, Category: source.Category})
	}
	return page, nil
}

func (s *PublicStore) RegisterOffer(ctx context.Context, sourceID, rawURL string) (OperatorOffer, error) {
	fields := make(map[string]string)
	if strings.TrimSpace(sourceID) == "" {
		fields["sourceId"] = "required"
	}
	if strings.TrimSpace(rawURL) == "" {
		fields["url"] = "required"
	}
	if len(fields) != 0 {
		return OperatorOffer{}, &OfferValidationError{Fields: fields}
	}
	// The deployment uses one API process for the offer capacity check.
	s.offerMu.Lock()
	defer s.offerMu.Unlock()
	db := s.products.Database()
	var source sourceDocument
	if err := db.Collection("catalog_sources").FindOne(ctx, bson.M{"_id": sourceID, "active": true}).Decode(&source); err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return OperatorOffer{}, ErrURLNotApproved
		}
		return OperatorOffer{}, err
	}
	normalized, err := normalizeOfferURL(source, rawURL)
	if err != nil {
		return OperatorOffer{}, err
	}
	offers := db.Collection("catalog_offers")
	var existing offerDocument
	err = offers.FindOne(ctx, bson.M{"normalized_url": normalized}).Decode(&existing)
	if err == nil {
		return OperatorOffer{}, &DuplicateOfferError{ID: existing.ID.Hex()}
	}
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return OperatorOffer{}, err
	}
	count, err := offers.CountDocuments(ctx, bson.M{"source_id": sourceID, "active": true})
	if err != nil {
		return OperatorOffer{}, err
	}
	if source.Limit < 1 || source.Limit > 100 || count >= int64(source.Limit) {
		return OperatorOffer{}, ErrOfferLimit
	}
	now, id := time.Now().UTC(), bson.NewObjectID()
	_, err = offers.InsertOne(ctx, bson.M{"_id": id, "source_id": sourceID, "normalized_url": normalized, "active": true, "created_at": now, "updated_at": now})
	if mongo.IsDuplicateKeyError(err) {
		if lookup := offers.FindOne(ctx, bson.M{"normalized_url": normalized}).Decode(&existing); lookup != nil {
			return OperatorOffer{}, lookup
		}
		return OperatorOffer{}, &DuplicateOfferError{ID: existing.ID.Hex()}
	}
	if err != nil {
		return OperatorOffer{}, err
	}
	return (offerDocument{ID: id, SourceID: sourceID, URL: normalized}).operator(), nil
}

func (s *PublicStore) GetOffer(ctx context.Context, offerID string) (OperatorOffer, error) {
	id, err := bson.ObjectIDFromHex(offerID)
	if err != nil {
		return OperatorOffer{}, ErrInvalidInput
	}
	var doc offerDocument
	if err := s.products.Database().Collection("catalog_offers").FindOne(ctx, bson.M{"_id": id}).Decode(&doc); err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return OperatorOffer{}, ErrOfferNotFound
		}
		return OperatorOffer{}, err
	}
	result := doc.operator()
	var source sourceDocument
	err = s.products.Database().Collection("catalog_sources").FindOne(ctx, bson.M{"_id": doc.SourceID}).Decode(&source)
	if err != nil {
		return OperatorOffer{}, err
	}
	result.Source = &OperatorSource{ID: source.ID, Name: source.Name, Category: source.Category}
	var last CollectionSummary
	err = s.products.Database().Collection("collection_attempts").FindOne(ctx, bson.M{"offer_id": id}, options.FindOne().SetSort(bson.D{{Key: "started_at", Value: -1}, {Key: "_id", Value: -1}})).Decode(&last)
	if err == nil {
		var decision struct {
			Decision string `bson:"decision"`
		}
		decisionErr := s.products.Database().Collection("offer_publications").FindOne(ctx, bson.M{"_id": last.RequestID, "offer_id": id}).Decode(&decision)
		if decisionErr == nil {
			last.Status = decision.Decision
		} else if !errors.Is(decisionErr, mongo.ErrNoDocuments) {
			return OperatorOffer{}, decisionErr
		}
		result.LastCollection = &last
	} else if !errors.Is(err, mongo.ErrNoDocuments) {
		return OperatorOffer{}, err
	}
	return result, nil
}

func (s *PublicStore) ListOffers(ctx context.Context, cursor string, limit int) (OfferPage, error) {
	page := OfferPage{Items: []OperatorOffer{}}
	if limit < 1 || limit > 100 {
		return page, ErrInvalidInput
	}
	filter := bson.M{}
	if cursor != "" {
		last, err := decodeCursor(cursor, "operator_offers", "")
		if err != nil {
			return page, err
		}
		id, _ := bson.ObjectIDFromHex(last.ID)
		filter["_id"] = bson.M{"$gt": id}
	}
	rows, err := s.products.Database().Collection("catalog_offers").Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}).SetLimit(int64(limit+1)))
	if err != nil {
		return page, err
	}
	defer func() { _ = rows.Close(ctx) }()
	var docs []offerDocument
	if err := rows.All(ctx, &docs); err != nil {
		return page, err
	}
	if len(docs) > limit {
		docs = docs[:limit]
		page.NextCursor = encodeCursor(pageCursor{Route: "operator_offers", ID: docs[len(docs)-1].ID.Hex()})
	}
	for _, doc := range docs {
		page.Items = append(page.Items, doc.operator())
	}
	return page, nil
}

package repositories

import (
	"context"
	"errors"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/requests"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func (s *PublicStore) ListSources(ctx context.Context, cursor string, limit int) (SourcePage, error) {
	page := SourcePage{Items: []OperatorSource{}}
	if limit < 1 || limit > 100 {
		return page, ErrInvalidInput
	}
	filter := bson.M{"active": true}
	if cursor != "" {
		last, err := requests.DecodeCursor(cursor, requests.CursorScope{Route: "operator_sources"})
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
		page.NextCursor = requests.EncodeCursor(requests.CursorScope{Route: "operator_sources"}, requests.CursorPosition{ID: docs[len(docs)-1].ID})
	}
	for _, source := range docs {
		item := OperatorSource{ID: source.ID, Name: source.Name, Category: source.Category, ActiveOfferLimit: source.Limit, State: "active"}
		if source.DiscoveryMode != "" {
			mode := source.DiscoveryMode
			item.DiscoveryMode = &mode
		}
		var state struct {
			BlockID     string `bson:"block_id"`
			BlockReason string `bson:"block_reason"`
		}
		err := s.products.Database().Collection("source_request_state").FindOne(ctx, bson.M{"_id": source.ID}).Decode(&state)
		if err == nil && (state.BlockID != "" || state.BlockReason != "") {
			item.State = "blocked"
		} else if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
			return page, err
		}
		page.Items = append(page.Items, item)
	}
	return page, nil
}

func (s *PublicStore) LockOfferCapacity() func() {
	s.offerMu.Lock()
	return s.offerMu.Unlock
}

func (s *PublicStore) FindActiveSource(ctx context.Context, sourceID string) (SourceRecord, error) {
	var source sourceDocument
	if err := s.products.Database().Collection("catalog_sources").FindOne(ctx, bson.M{"_id": sourceID, "active": true}).Decode(&source); err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return SourceRecord{}, ErrURLNotApproved
		}
		return SourceRecord{}, err
	}
	return source, nil
}

func (s *PublicStore) FindOfferByURL(ctx context.Context, normalized string) (OfferRecord, error) {
	var existing offerDocument
	err := s.products.Database().Collection("catalog_offers").FindOne(ctx, bson.M{"normalized_url": normalized}).Decode(&existing)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return OfferRecord{}, ErrOfferNotFound
	}
	return existing, err
}

func (s *PublicStore) CountActiveOffers(ctx context.Context, sourceID string) (int64, error) {
	return s.products.Database().Collection("catalog_offers").CountDocuments(ctx, bson.M{"source_id": sourceID, "active": true})
}

func (s *PublicStore) FindOfferByID(ctx context.Context, offerID bson.ObjectID) (OfferRecord, error) {
	var offer offerDocument
	if err := s.products.Database().Collection("catalog_offers").FindOne(ctx, bson.M{"_id": offerID}).Decode(&offer); err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return OfferRecord{}, ErrOfferNotFound
		}
		return OfferRecord{}, err
	}
	return offer, nil
}

func (s *PublicStore) ActivateOffer(ctx context.Context, offerID bson.ObjectID, now time.Time) (bool, error) {
	result, err := s.products.Database().Collection("catalog_offers").UpdateOne(ctx,
		bson.M{"_id": offerID, "active": false},
		bson.M{"$set": bson.M{"active": true, "next_due_at": now, "updated_at": now}})
	return err == nil && result.MatchedCount == 1, err
}

func (s *PublicStore) InsertDiscoveredOffer(ctx context.Context, offerID bson.ObjectID, sourceID, normalized string, now time.Time) (bool, error) {
	_, err := s.products.Database().Collection("catalog_offers").InsertOne(ctx, bson.M{
		"_id": offerID, "source_id": sourceID, "normalized_url": normalized, "active": true,
		"next_due_at": now, "created_at": now, "updated_at": now,
	})
	if mongo.IsDuplicateKeyError(err) {
		return false, nil
	}
	return err == nil, err
}

func (s *PublicStore) InsertOffer(ctx context.Context, offer OfferRecord, now time.Time) error {
	offers := s.products.Database().Collection("catalog_offers")
	_, err := offers.InsertOne(ctx, bson.M{"_id": offer.ID, "source_id": offer.SourceID, "normalized_url": offer.URL, "active": true, "next_due_at": now, "created_at": now, "updated_at": now})
	if mongo.IsDuplicateKeyError(err) {
		existing, lookup := s.FindOfferByURL(ctx, offer.URL)
		if lookup != nil {
			return lookup
		}
		return &DuplicateOfferError{ID: existing.ID.Hex()}
	}
	return err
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
	result := OperatorOfferFromRecord(doc)
	var source sourceDocument
	err = s.products.Database().Collection("catalog_sources").FindOne(ctx, bson.M{"_id": doc.SourceID}).Decode(&source)
	if err != nil {
		return OperatorOffer{}, err
	}
	result.Source = &OperatorSource{ID: source.ID, Name: source.Name, Category: source.Category, ActiveOfferLimit: source.Limit, State: "active"}
	if source.DiscoveryMode != "" {
		mode := source.DiscoveryMode
		result.Source.DiscoveryMode = &mode
	}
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
		last, err := requests.DecodeCursor(cursor, requests.CursorScope{Route: "operator_offers"})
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
		page.NextCursor = requests.EncodeCursor(requests.CursorScope{Route: "operator_offers"}, requests.CursorPosition{ID: docs[len(docs)-1].ID.Hex()})
	}
	for _, doc := range docs {
		page.Items = append(page.Items, OperatorOfferFromRecord(doc))
	}
	return page, nil
}

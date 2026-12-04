package repositories

import (
	"context"
	"errors"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func (s *PublicStore) InsertOfferLink(ctx context.Context, offer bson.ObjectID, link LinkRecord) (bool, error) {
	if err := flushPendingChange(ctx, s.products.Database(), catalogOfferCollection, offer); err != nil {
		return false, err
	}
	audit := newChangeAudit(ctx, models.AuditActionOfferLink, models.AuditEntityOffer, offer.Hex(), nil,
		bson.M{"product_id": link.ProductID.Hex(), "evidence_method": link.EvidenceMethod, "evidence_reference": link.EvidenceReference})
	offers := s.products.Database().Collection("catalog_offers")
	result, err := offers.UpdateOne(ctx, bson.M{"_id": offer, "link": bson.M{"$exists": false}}, bson.M{"$set": bson.M{"link": link, "updated_at": link.VerifiedAt, "pending_audit": audit}})
	if err != nil {
		return false, err
	}
	return result.MatchedCount == 1, nil
}

func (s *PublicStore) FindOfferLink(ctx context.Context, offer bson.ObjectID) (*LinkRecord, error) {
	var saved struct {
		Link *offerLink `bson:"link"`
	}
	if err := s.products.Database().Collection("catalog_offers").FindOne(ctx, bson.M{"_id": offer}).Decode(&saved); err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, ErrOfferNotFound
		}
		return nil, err
	}
	return saved.Link, nil
}

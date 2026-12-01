package catalog

import (
	"context"
	"errors"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

var (
	ErrIdentityMismatch = errors.New("identity mismatch")
	ErrOfferNotFound    = errors.New("offer not found")
	ErrLinkConflict     = errors.New("link conflict")
)

type LinkInput struct {
	ProductID         string    `json:"productId"`
	EvidenceMethod    string    `json:"evidenceMethod"`
	EvidenceReference string    `json:"evidenceReference"`
	ObservedGTIN      string    `json:"observedGtin"`
	ObservedBrand     string    `json:"observedBrand"`
	ObservedModel     string    `json:"observedModel"`
	ObservedVariant   Variant   `json:"observedVariant"`
	ObservedPackaging Packaging `json:"observedPackaging"`
}

func validateLink(product productDocument, input LinkInput) error {
	if strings.TrimSpace(input.EvidenceReference) == "" {
		return &OfferValidationError{Fields: map[string]string{"evidenceReference": "required"}}
	}
	switch input.EvidenceMethod {
	case "gtin":
		if !validGTIN(input.ObservedGTIN) {
			return &OfferValidationError{Fields: map[string]string{"observedGtin": "format"}}
		}
		if !validGTIN(product.GTIN) {
			return &OfferValidationError{Fields: map[string]string{"productId": "format"}}
		}
		if input.ObservedGTIN != product.GTIN {
			return ErrIdentityMismatch
		}
	case "brand_model":
		fields := make(map[string]string)
		if normalizeText(input.ObservedBrand) == "" {
			fields["observedBrand"] = "required"
		}
		if normalizeText(input.ObservedModel) == "" {
			fields["observedModel"] = "required"
		}
		if normalizeText(product.Brand) == "" || normalizeText(product.Model) == "" {
			fields["productId"] = "format"
		}
		if len(fields) != 0 {
			return &OfferValidationError{Fields: fields}
		}
		if normalizeText(input.ObservedBrand) != normalizeText(product.Brand) ||
			normalizeText(input.ObservedModel) != normalizeText(product.Model) {
			return ErrIdentityMismatch
		}
	default:
		return &OfferValidationError{Fields: map[string]string{"evidenceMethod": "format"}}
	}
	return nil
}

type offerLink struct {
	ProductID         bson.ObjectID `bson:"product_id"`
	EvidenceMethod    string        `bson:"evidence_method"`
	EvidenceReference string        `bson:"evidence_reference"`
	ActorID           bson.ObjectID `bson:"actor_id"`
	VerifiedAt        time.Time     `bson:"verified_at"`
	GTIN              string        `bson:"gtin,omitempty"`
	Brand             string        `bson:"brand,omitempty"`
	Model             string        `bson:"model,omitempty"`
}

func sameLink(a, b offerLink) bool {
	return a.ProductID == b.ProductID && a.EvidenceMethod == b.EvidenceMethod && a.EvidenceReference == b.EvidenceReference &&
		a.GTIN == b.GTIN && a.Brand == b.Brand && a.Model == b.Model
}

func (s *PublicStore) ApproveLink(ctx context.Context, offerID string, actorID bson.ObjectID, input LinkInput) error {
	offer, err := bson.ObjectIDFromHex(offerID)
	if err != nil || actorID.IsZero() {
		return ErrInvalidInput
	}
	productID, err := bson.ObjectIDFromHex(input.ProductID)
	if err != nil {
		return ErrInvalidInput
	}
	var product productDocument
	if err := s.products.FindOne(ctx, bson.M{"_id": productID}).Decode(&product); err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return ErrNotFound
		}
		return err
	}
	if err := validateLink(product, input); err != nil {
		return err
	}
	link := offerLink{ProductID: productID, EvidenceMethod: input.EvidenceMethod, EvidenceReference: strings.TrimSpace(input.EvidenceReference), ActorID: actorID, VerifiedAt: time.Now().UTC()}
	if input.EvidenceMethod == "gtin" {
		link.GTIN = input.ObservedGTIN
	} else {
		link.Brand = normalizeText(input.ObservedBrand)
		link.Model = normalizeText(input.ObservedModel)
	}
	offers := s.products.Database().Collection("catalog_offers")
	result, err := offers.UpdateOne(ctx, bson.M{"_id": offer, "link": bson.M{"$exists": false}}, bson.M{"$set": bson.M{"link": link, "updated_at": link.VerifiedAt}})
	if err != nil {
		return err
	}
	if result.MatchedCount == 1 {
		return nil
	}
	var saved struct {
		Link *offerLink `bson:"link"`
	}
	if err := offers.FindOne(ctx, bson.M{"_id": offer}).Decode(&saved); err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return ErrOfferNotFound
		}
		return err
	}
	if saved.Link != nil && sameLink(*saved.Link, link) {
		return nil
	}
	return ErrLinkConflict
}

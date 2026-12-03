package services

import (
	"context"
	"testing"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type autoLinkStub struct {
	byGTIN       map[string][]productDocument
	byBrandModel map[string][]productDocument
	inserted     []productDocument
	links        []offerLink
}

func (s *autoLinkStub) FindProductsByGTIN(_ context.Context, gtin string) ([]productDocument, error) {
	return s.byGTIN[gtin], nil
}

func (s *autoLinkStub) FindProductsByBrandModel(_ context.Context, brand, model string) ([]productDocument, error) {
	return s.byBrandModel[catalog.NormalizeText(brand)+"|"+catalog.NormalizeText(model)], nil
}

func (s *autoLinkStub) InsertProduct(_ context.Context, doc productDocument) error {
	s.inserted = append(s.inserted, doc)
	return nil
}

func (s *autoLinkStub) InsertOfferLink(_ context.Context, _ bson.ObjectID, link offerLink) (bool, error) {
	s.links = append(s.links, link)
	return true, nil
}

func TestAutoLinkGTINMatchesExistingProduct(t *testing.T) {
	product := productDocument{ID: bson.NewObjectID(), Title: "widget", GTIN: "00012345600012"}
	stub := &autoLinkStub{byGTIN: map[string][]productDocument{"00012345600012": {product}}}
	service := &CollectionService{autoLink: stub}
	observed := controlledObservation{Identity: collectedIdentity{GTIN: "00012345600012", Brand: "Acme", Model: "M1"}}

	require.True(t, service.tryAutoLink(context.Background(), offerDocument{ID: bson.NewObjectID()}, observed))
	require.Empty(t, stub.inserted)
	require.Len(t, stub.links, 1)
	require.Equal(t, product.ID, stub.links[0].ProductID)
	require.Equal(t, "gtin", stub.links[0].EvidenceMethod)
	require.Equal(t, "auto:gtin:00012345600012", stub.links[0].EvidenceReference)
}

func TestAutoLinkGTINCreatesProduct(t *testing.T) {
	stub := &autoLinkStub{}
	service := &CollectionService{autoLink: stub}
	observed := controlledObservation{Identity: collectedIdentity{GTIN: "00012345600012", Brand: "Acme", Model: "M1", Title: "Acme M1 widget"}}

	require.True(t, service.tryAutoLink(context.Background(), offerDocument{ID: bson.NewObjectID()}, observed))
	require.Len(t, stub.inserted, 1)
	require.Equal(t, "acme m1 widget", stub.inserted[0].Title)
	require.Equal(t, "00012345600012", stub.inserted[0].GTIN)
	require.Equal(t, "Standard", stub.inserted[0].Variant.Description)
	require.Equal(t, int32(1), stub.inserted[0].Packaging.UnitCount)
	require.Len(t, stub.links, 1)
}

func TestAutoLinkAmbiguousProductStaysForReview(t *testing.T) {
	stub := &autoLinkStub{byGTIN: map[string][]productDocument{"00012345600012": {
		{ID: bson.NewObjectID(), GTIN: "00012345600012"},
		{ID: bson.NewObjectID(), GTIN: "00012345600012"},
	}}}
	service := &CollectionService{autoLink: stub}

	require.False(t, service.tryAutoLink(context.Background(), offerDocument{ID: bson.NewObjectID()}, controlledObservation{Identity: collectedIdentity{GTIN: "00012345600012"}}))
	require.Empty(t, stub.links)
	require.Empty(t, stub.inserted)
}

func TestAutoLinkBrandModelRequiresVariantAndPackaging(t *testing.T) {
	product := productDocument{ID: bson.NewObjectID(), Brand: "Acme", Model: "M1", Variant: models.Variant{Description: "Blue"}, Packaging: models.Packaging{Description: "One box", UnitCount: 1}}
	stub := &autoLinkStub{byBrandModel: map[string][]productDocument{"acme|m1": {product}}}
	service := &CollectionService{autoLink: stub}

	observed := controlledObservation{Identity: collectedIdentity{Brand: "Acme", Model: "M1"}}
	require.False(t, service.tryAutoLink(context.Background(), offerDocument{ID: bson.NewObjectID()}, observed))

	observed.Identity.Variant = "Blue"
	observed.Identity.Packaging = "One box"
	require.True(t, service.tryAutoLink(context.Background(), offerDocument{ID: bson.NewObjectID()}, observed))
	require.Len(t, stub.links, 1)
	require.Equal(t, "brand_model", stub.links[0].EvidenceMethod)
}

func TestAutoLinkWithoutIdentityStaysForReview(t *testing.T) {
	stub := &autoLinkStub{}
	service := &CollectionService{autoLink: stub}
	require.False(t, service.tryAutoLink(context.Background(), offerDocument{ID: bson.NewObjectID()}, controlledObservation{}))
	require.Empty(t, stub.links)
}

func TestAutoLinkConflictingAttributeStaysForReview(t *testing.T) {
	product := productDocument{ID: bson.NewObjectID(), GTIN: "00012345600012", Brand: "Acme"}
	stub := &autoLinkStub{byGTIN: map[string][]productDocument{"00012345600012": {product}}}
	service := &CollectionService{autoLink: stub}

	observed := controlledObservation{Identity: collectedIdentity{GTIN: "00012345600012", Brand: "Other"}}
	require.False(t, service.tryAutoLink(context.Background(), offerDocument{ID: bson.NewObjectID()}, observed))
	require.Empty(t, stub.links)
}

func TestAutoLinkDisabledWithoutStore(t *testing.T) {
	service := &CollectionService{}
	require.False(t, service.tryAutoLink(context.Background(), offerDocument{ID: bson.NewObjectID()}, controlledObservation{Identity: collectedIdentity{GTIN: "00012345600012"}}))
}

package services

import (
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestLinkEvidenceMatchesProduct(t *testing.T) {
	product := catalog.ProductRecord{Brand: "Example", Model: "A1", GTIN: "00012345600012", Variant: catalog.Variant{Description: "Dark blue"}, Packaging: catalog.Packaging{Description: "One box", UnitCount: 1}}
	input := catalog.LinkInput{EvidenceMethod: "gtin", EvidenceReference: "Document 1", ObservedGTIN: "00012345600012", ObservedVariant: catalog.Variant{Description: " dark  BLUE "}, ObservedPackaging: catalog.Packaging{Description: "ONE BOX", UnitCount: 1}}
	require.NoError(t, validateLink(product, input))
	input.ObservedGTIN = "00012345600013"
	require.ErrorIs(t, validateLink(product, input), catalog.ErrInvalidInput)
	input.ObservedGTIN = "4006381333931"
	require.ErrorIs(t, validateLink(product, input), catalog.ErrIdentityMismatch)
	input.ObservedGTIN = "00012345600012"
	input.ObservedPackaging.UnitCount = 2
	input.ObservedVariant.Description = "Different store text"
	require.NoError(t, validateLink(product, input))
	input.EvidenceMethod = "brand_model"
	input.ObservedBrand, input.ObservedModel = " example ", "a1"
	require.NoError(t, validateLink(product, input))
	input.ObservedVariant = catalog.Variant{}
	input.ObservedPackaging = catalog.Packaging{}
	require.NoError(t, validateLink(product, input))
	input.ObservedModel = "B2"
	require.ErrorIs(t, validateLink(product, input), catalog.ErrIdentityMismatch)
	input.ObservedBrand = " "
	require.ErrorIs(t, validateLink(product, input), catalog.ErrInvalidInput)
	input.EvidenceReference = " "
	require.ErrorIs(t, validateLink(product, input), catalog.ErrInvalidInput)
}

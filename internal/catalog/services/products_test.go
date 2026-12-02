package services

import (
	"testing"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/stretchr/testify/require"
)

func TestProductInput(t *testing.T) {
	brand := "  Example  "
	gtin := "00012345600012"
	input := catalog.ProductInput{Title: "  EXAMPLE   ITEM ", Brand: &brand, GTIN: &gtin,
		Variant: catalog.Variant{Description: " Standard "}, Packaging: catalog.Packaging{Description: " Box ", UnitCount: 1}}
	doc, fields := prepareProduct(input)
	require.Empty(t, fields)
	require.Equal(t, "example item", doc.Title)
	require.Equal(t, gtin, doc.GTIN)
	require.Equal(t, "Example", doc.Brand)

	blank := "  "
	input.Brand = &blank
	input.GTIN = &blank
	input.Variant.Description = " "
	input.Packaging.UnitCount = 0
	_, fields = prepareProduct(input)
	require.Equal(t, map[string]string{"brand": "required", "gtin": "format", "variant.description": "required", "packaging.unitCount": "unit_count"}, fields)
}

func TestValidGTIN(t *testing.T) {
	for _, value := range []string{"96385074", "036000291452", "4006381333931", "00012345600012"} {
		require.True(t, catalog.ValidGTIN(value), value)
	}
	for _, value := range []string{"", "96385075", "036000291453", "123456789", "abcdefgh"} {
		require.False(t, catalog.ValidGTIN(value), value)
	}
}

func TestMatchesSavedProductUsesNormalizedValues(t *testing.T) {
	first := catalog.ProductRecord{Title: "example item", Brand: "Example", Model: "A1", GTIN: "00012345600012", Variant: catalog.Variant{Description: "Dark Blue"}, Packaging: catalog.Packaging{Description: "One box", UnitCount: 1}}
	second := first
	second.Brand = " example "
	second.Variant.Description = " DARK   BLUE "
	require.True(t, productsMatch(first, second))
	second.Packaging.UnitCount = 2
	require.False(t, productsMatch(first, second))
}

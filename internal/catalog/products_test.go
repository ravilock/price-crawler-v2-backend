package catalog

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestProductInput(t *testing.T) {
	brand := "  Example  "
	gtin := "00012345600012"
	input := ProductInput{Title: "  EXAMPLE   ITEM ", Brand: &brand, GTIN: &gtin,
		Variant: Variant{Description: " Standard "}, Packaging: Packaging{Description: " Box ", UnitCount: 1}}
	doc, fields := input.document()
	require.Empty(t, fields)
	require.Equal(t, "example item", doc.Title)
	require.Equal(t, gtin, doc.GTIN)
	require.Equal(t, "Example", doc.Brand)

	blank := "  "
	input.Brand = &blank
	input.GTIN = &blank
	input.Variant.Description = " "
	input.Packaging.UnitCount = 0
	_, fields = input.document()
	require.Equal(t, map[string]string{"brand": "required", "gtin": "format", "variant.description": "required", "packaging.unitCount": "unit_count"}, fields)
}

func TestValidGTIN(t *testing.T) {
	for _, value := range []string{"96385074", "036000291452", "4006381333931", "00012345600012"} {
		require.True(t, validGTIN(value), value)
	}
	for _, value := range []string{"", "96385075", "036000291453", "123456789", "abcdefgh"} {
		require.False(t, validGTIN(value), value)
	}
}

func TestMatchesSavedProductUsesNormalizedValues(t *testing.T) {
	first := productDocument{Title: "example item", Brand: "Example", Model: "A1", GTIN: "00012345600012", Variant: Variant{Description: "Dark Blue"}, Packaging: Packaging{Description: "One box", UnitCount: 1}}
	second := first
	second.Brand = " example "
	second.Variant.Description = " DARK   BLUE "
	require.True(t, matchesSavedProduct(first, second))
	second.Packaging.UnitCount = 2
	require.False(t, matchesSavedProduct(first, second))
}

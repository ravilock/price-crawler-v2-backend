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

func TestAutoProductDisplayDefaults(t *testing.T) {
	product, ok := autoProduct(collectedIdentity{Title: "Filamento Ação", Brand: "Marca", Model: "PLA"})
	require.True(t, ok)
	// The generated identity keys stay stable; the display values are Portuguese.
	require.Equal(t, "Standard", product.Variant.Description)
	require.Equal(t, "One unit", product.Packaging.Description)
	require.Equal(t, catalog.DefaultVariantDisplay, product.DisplayVariant)
	require.Equal(t, catalog.DefaultPackagingDisplay, product.DisplayPackaging)
	require.Equal(t, "Filamento Ação", product.DisplayTitle)
	require.Equal(t, "filamento acao", product.Search.Title)
	require.Equal(t, "Marca", product.Brand)
	require.Equal(t, "marca", product.Search.Brand)

	// Observed text supplies the display values when present.
	observed, ok := autoProduct(collectedIdentity{Title: "Filamento", Variant: "Azul", Packaging: "Caixa", UnitCount: 2})
	require.True(t, ok)
	require.Equal(t, "Azul", observed.Variant.Description)
	require.Equal(t, "Azul", observed.DisplayVariant)
	require.Equal(t, "Caixa", observed.DisplayPackaging)
}

func TestPrepareProductKeepsDisplayText(t *testing.T) {
	input := catalog.ProductInput{Title: "  Filamento PLA 1 kg ", Variant: catalog.Variant{Description: " Azul "},
		Packaging: catalog.Packaging{Description: " Caixa ", UnitCount: 1}}
	doc, fields := prepareProduct(input)
	require.Empty(t, fields)
	require.Equal(t, "filamento pla 1 kg", doc.Title)
	require.Equal(t, "Filamento PLA 1 kg", doc.DisplayTitle)
	require.Equal(t, "filamento pla 1 kg", doc.Search.Title)
}

func TestProductDisplayFallback(t *testing.T) {
	record := catalog.ProductRecord{Title: "item azul", Variant: catalog.Variant{Description: "blue"},
		Packaging: catalog.Packaging{Description: "single"}}
	require.Equal(t, "item azul", record.DisplayTitleValue())
	require.Equal(t, "blue", record.DisplayVariantValue())
	require.Equal(t, "single", record.DisplayPackagingValue())
	record.DisplayTitle, record.DisplayVariant, record.DisplayPackaging = "Item Ação", "Padrão", "Uma unidade"
	require.Equal(t, "Item Ação", record.DisplayTitleValue())
	require.Equal(t, "Padrão", record.DisplayVariantValue())
	require.Equal(t, "Uma unidade", record.DisplayPackagingValue())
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

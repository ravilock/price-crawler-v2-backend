package catalog

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLinkEvidenceMatchesProduct(t *testing.T) {
	product := productDocument{Brand: "Example", Model: "A1", GTIN: "00012345600012", Variant: Variant{Description: "Dark blue"}, Packaging: Packaging{Description: "One box", UnitCount: 1}}
	input := LinkInput{EvidenceMethod: "gtin", EvidenceReference: "Document 1", ObservedGTIN: "00012345600012", ObservedVariant: Variant{Description: " dark  BLUE "}, ObservedPackaging: Packaging{Description: "ONE BOX", UnitCount: 1}}
	require.NoError(t, validateLink(product, input))
	input.ObservedGTIN = "00012345600013"
	require.ErrorIs(t, validateLink(product, input), ErrInvalidInput)
	input.ObservedGTIN = "4006381333931"
	require.ErrorIs(t, validateLink(product, input), ErrIdentityMismatch)
	input.ObservedGTIN = "00012345600012"
	input.ObservedPackaging.UnitCount = 2
	input.ObservedVariant.Description = "Different store text"
	require.NoError(t, validateLink(product, input))
	input.EvidenceMethod = "brand_model"
	input.ObservedBrand, input.ObservedModel = " example ", "a1"
	require.NoError(t, validateLink(product, input))
	input.ObservedVariant = Variant{}
	input.ObservedPackaging = Packaging{}
	require.NoError(t, validateLink(product, input))
	input.ObservedModel = "B2"
	require.ErrorIs(t, validateLink(product, input), ErrIdentityMismatch)
	input.ObservedBrand = " "
	require.ErrorIs(t, validateLink(product, input), ErrInvalidInput)
	input.EvidenceReference = " "
	require.ErrorIs(t, validateLink(product, input), ErrInvalidInput)
}

func TestNormalizeOfferURL(t *testing.T) {
	source := sourceDocument{Host: "shop.example", AllowedPaths: []string{"/products"}, AllowedQueryParameters: []string{"variant"}}
	for _, tc := range []struct {
		raw, want string
		valid     bool
	}{
		{"HTTPS://SHOP.EXAMPLE:443/products/item?variant=blue#detail", "https://shop.example/products/item?variant=blue", true},
		{"https://shop.example/products/item?", "https://shop.example/products/item", true},
		{"https://user:pass@shop.example/products/item", "", false},
		{"https://shop.example:444/products/item", "", false},
		{"https://other.example/products/item", "", false},
		{"https://shop.example/products-elsewhere/item", "", false},
		{"https://shop.example/products/../private", "", false},
		{"https://shop.example/products/%252e%252e/private", "", false},
		{"https://shop.example/products/item/", "https://shop.example/products/item/", true},
		{"https://shop.example/products/item?secret=value", "", false},
	} {
		t.Run(tc.raw, func(t *testing.T) {
			actual, err := normalizeOfferURL(source, tc.raw)
			if tc.valid {
				require.NoError(t, err)
				require.Equal(t, tc.want, actual)
			} else {
				require.ErrorIs(t, err, ErrURLNotApproved)
			}
		})
	}
}

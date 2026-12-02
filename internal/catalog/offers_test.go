package catalog

import (
	"testing"

	"github.com/stretchr/testify/require"
)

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

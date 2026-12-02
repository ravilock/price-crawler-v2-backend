package catalog

import (
	"errors"
	"strings"
)

var ErrProductConflict = errors.New("product conflict")
var ErrDuplicateProduct = errors.New("duplicate product")

type ProductInput struct {
	Title     string    `json:"title"`
	Brand     *string   `json:"brand"`
	Model     *string   `json:"model"`
	GTIN      *string   `json:"gtin"`
	Variant   Variant   `json:"variant"`
	Packaging Packaging `json:"packaging"`
}

type ProductValidationError struct{ Fields map[string]string }

type OperatorProduct struct {
	Product
	GTIN string `json:"gtin,omitempty"`
}

type OperatorProductPage struct {
	Items      []OperatorProduct `json:"items"`
	NextCursor *string           `json:"nextCursor"`
}

func NormalizeText(value string) string { return normalizeText(value) }

func ValidGTIN(value string) bool { return validGTIN(value) }

func (e *ProductValidationError) Error() string { return "invalid product" }

func normalizeText(value string) string {
	return strings.ToLower(strings.Join(strings.Fields(value), " "))
}

// validGTIN applies the GS1 check digit algorithm in section 7.9.1:
// https://ref.gs1.org/standards/genspecs/15.0.0/#page=465
// The sum includes the check digit. A valid sum is a multiple of ten.
func validGTIN(value string) bool {
	if len(value) != 8 && len(value) != 12 && len(value) != 13 && len(value) != 14 {
		return false
	}
	sum := 0
	for i := len(value) - 1; i >= 0; i-- {
		if value[i] < '0' || value[i] > '9' {
			return false
		}
		digit := int(value[i] - '0')
		if (len(value)-1-i)%2 == 1 {
			digit *= 3
		}
		sum += digit
	}
	return sum%10 == 0
}

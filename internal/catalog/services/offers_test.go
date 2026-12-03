package services

import (
	"testing"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/stretchr/testify/require"
)

func TestMatchIdentity(t *testing.T) {
	product := productDocument{
		GTIN: "00012345600012", Brand: "Example", Model: "A1",
		Variant: catalog.Variant{Description: "blue"}, Packaging: catalog.Packaging{Description: "single", UnitCount: 1},
	}
	base := catalog.ReviewDecisionInput{
		EvidenceMethod: "gtin", EvidenceReference: "doc", ObservedGTIN: "00012345600012",
		ObservedVariant: catalog.Variant{Description: " Blue "}, ObservedPackaging: catalog.Packaging{Description: "SINGLE", UnitCount: 1},
	}
	observed, err := matchIdentity(product, base)
	require.NoError(t, err)
	require.Equal(t, "blue", observed.Variant)
	require.Equal(t, "single", observed.Packaging)
	require.EqualValues(t, 1, observed.UnitCount)

	conflict := base
	conflict.ObservedVariant.Description = "red"
	_, err = matchIdentity(product, conflict)
	require.ErrorIs(t, err, catalog.ErrIdentityMismatch)

	conflict = base
	conflict.ObservedPackaging.UnitCount = 2
	_, err = matchIdentity(product, conflict)
	require.ErrorIs(t, err, catalog.ErrIdentityMismatch)

	missing := base
	missing.ObservedVariant = catalog.Variant{}
	var invalid *catalog.OfferValidationError
	require.ErrorAs(t, matchIdentityErr(t, product, missing), &invalid)

	wrongGTIN := base
	wrongGTIN.ObservedGTIN = "4006381333931"
	_, err = matchIdentity(product, wrongGTIN)
	require.ErrorIs(t, err, catalog.ErrIdentityMismatch)

	brandModel := base
	brandModel.EvidenceMethod = "brand_model"
	brandModel.ObservedGTIN = ""
	brandModel.ObservedBrand, brandModel.ObservedModel = " example ", "a1"
	_, err = matchIdentity(product, brandModel)
	require.NoError(t, err)
	brandModel.ObservedModel = "B2"
	_, err = matchIdentity(product, brandModel)
	require.ErrorIs(t, err, catalog.ErrIdentityMismatch)
}

func matchIdentityErr(t *testing.T, product productDocument, input catalog.ReviewDecisionInput) error {
	t.Helper()
	_, err := matchIdentity(product, input)
	return err
}

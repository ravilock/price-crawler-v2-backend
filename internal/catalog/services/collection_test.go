package services

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestHoldPrice(t *testing.T) {
	cases := []struct {
		name      string
		candidate int64
		earlier   []int64
		hold      bool
	}{
		{"fewer than five", 1, []int64{100, 100, 100, 100}, false},
		{"exact threshold", 80, []int64{100, 100, 100, 100, 100}, true},
		{"above threshold", 81, []int64{100, 100, 100, 100, 100}, false},
		{"even median exact threshold", 82, []int64{200, 102, 50, 104, 100, 103}, true},
		{"even median above threshold", 83, []int64{200, 102, 50, 104, 100, 103}, false},
		{"large values", 7205759403792792, []int64{9007199254740990, 9007199254740990, 9007199254740990, 9007199254740990, 9007199254740990}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.hold, holdPrice(tc.candidate, tc.earlier))
		})
	}
}

func TestPublicationStorageError(t *testing.T) {
	client, err := mongo.Connect(options.Client().ApplyURI("mongodb://127.0.0.1:27017").SetServerSelectionTimeout(time.Millisecond))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = savePublication(ctx, client.Database("test"), "request", bson.NewObjectID(), time.Now())
	require.Error(t, err)
}

func TestCollectedIdentity(t *testing.T) {
	product := productDocument{GTIN: "00012345600012", Brand: "Example", Model: "A1"}
	link := offerLink{EvidenceMethod: "gtin", GTIN: "00012345600012"}
	for _, tc := range []struct {
		name   string
		facts  collectedIdentity
		reason string
	}{
		{"matching", collectedIdentity{GTIN: "00012345600012", Brand: "example", Model: "a1"}, ""},
		{"missing required", collectedIdentity{}, "identity_missing"},
		{"invalid required", collectedIdentity{GTIN: "00012345600013"}, "identity_missing"},
		{"conflicting identifier", collectedIdentity{GTIN: "4006381333931"}, "identity_mismatch"},
		{"conflicting additional fact", collectedIdentity{GTIN: "00012345600012", Model: "B2"}, "identity_mismatch"},
	} {
		t.Run(tc.name, func(t *testing.T) { require.Equal(t, tc.reason, collectedIdentityError(product, link, tc.facts)) })
	}
	link = offerLink{EvidenceMethod: "brand_model", Brand: "example", Model: "a1"}
	require.Equal(t, "", collectedIdentityError(product, link, collectedIdentity{Brand: "EXAMPLE", Model: " A1 "}))
	require.Equal(t, "identity_missing", collectedIdentityError(product, link, collectedIdentity{Brand: "example"}))
}

func TestStockSignals(t *testing.T) {
	require.Equal(t, "unknown", stockFromSignals(nil))
	require.Equal(t, "available", stockFromSignals([]string{"available", "available"}))
	require.Equal(t, "unavailable", stockFromSignals([]string{"unavailable"}))
	require.Equal(t, "unknown", stockFromSignals([]string{"available", "unavailable"}))
	require.Equal(t, "unknown", stockFromSignals([]string{"available", "unknown"}))
}

func TestParseControlledOffer(t *testing.T) {
	source := sourceDocument{Scope: "test", Active: true}
	body := `<article data-gtin="00012345600012" data-stock="available" data-currency="BRL" data-price="12.34" data-payment="pix"></article>`
	result, err := parseControlledOffer(source, strings.NewReader(body))
	require.NoError(t, err)
	require.Equal(t, int64(1234), result.PriceCents)
	require.Equal(t, "pix", result.PaymentCondition)
	require.Equal(t, "00012345600012", result.Identity.GTIN)
	result, err = parseControlledOffer(source, strings.NewReader(`<article data-stock="available" data-stock-secondary="unavailable" data-currency="BRL" data-price="12.34" data-payment="pix"></article>`))
	require.NoError(t, err)
	require.Equal(t, "unknown", result.Availability)
	require.Equal(t, []string{"available", "unavailable"}, result.StockSignals)
	result, err = parseControlledOffer(source, strings.NewReader(`<article data-stock="available" data-currency="BRL" data-price="90071992547409.91" data-payment="cash"></article>`))
	require.NoError(t, err)
	require.Equal(t, int64(9007199254740991), result.PriceCents)
	result, err = parseControlledOffer(source, strings.NewReader(`<article data-stock="unavailable"></article>`))
	require.NoError(t, err)
	require.Equal(t, "unavailable", result.Availability)
	require.Zero(t, result.PriceCents)
	for _, body := range []string{
		`<article data-stock="available" data-currency="BRL" data-price="12.345" data-payment="pix"></article>`,
		`<article data-stock="available" data-currency="BRL" data-price="12.34" data-payment="installments"></article>`,
		`<article data-stock="available" data-currency="BRL" data-price="12.34" data-payment="coupon"></article>`,
		`<article data-stock="available" data-currency="BRL" data-price="12.34" data-payment="membership"></article>`,
		`<article data-stock="available" data-currency="BRL" data-price="12.34" data-payment="subscription"></article>`,
		`<article data-stock="available" data-currency="BRL" data-price="12.34" data-payment="account"></article>`,
		`<article data-stock="available" data-currency="BRL" data-price="12.34" data-payment="freight"></article>`,
		`<article data-stock="available" data-currency="USD" data-price="12.34" data-payment="pix"></article>`,
		`<article data-stock="available" data-currency="BRL" data-price="0.00" data-payment="pix"></article>`,
		`<article data-stock="available" data-currency="BRL" data-price="90071992547409.92" data-payment="cash"></article>`,
		`<article data-stock="available" data-currency="BRL" data-price="12.34" data-payment="pix" data-restricted="coupon"></article>`,
	} {
		_, err := parseControlledOffer(source, strings.NewReader(body))
		require.Error(t, err)
	}
	_, err = parseControlledOffer(source, strings.NewReader(strings.Repeat("a", (1<<20)+1)))
	require.Error(t, err)
	_, err = parseControlledOffer(sourceDocument{Scope: "live", Active: true}, strings.NewReader(body))
	require.Error(t, err)
}

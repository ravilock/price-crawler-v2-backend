package services

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func mustDecode(t *testing.T, contentType string, body []byte) string {
	t.Helper()
	text, err := decodeSourceBody(contentType, body)
	require.NoError(t, err)
	return text
}

func TestDecodeSourceBodyPreservesUTF8(t *testing.T) {
	text := "Filamento Ação Padrão"
	require.Equal(t, text, mustDecode(t, "text/html; charset=UTF-8", []byte(text)))
	require.Equal(t, text, mustDecode(t, "text/html; charset=utf-8", []byte(text)))
	require.Equal(t, text, mustDecode(t, "text/html", []byte(text)))
	require.Equal(t, text, mustDecode(t, "", []byte(text)))
	// An unknown label keeps valid UTF-8 bytes unchanged.
	require.Equal(t, text, mustDecode(t, "text/html; charset=shift_jis", []byte(text)))
}

func TestDecodeSourceBodyDecodesLegacyEncodings(t *testing.T) {
	latin := []byte{'A', 0xE7, 0xE3, 'o'}
	for _, label := range []string{"windows-1252", "iso-8859-1", "latin1"} {
		require.Equal(t, "Ação", mustDecode(t, "text/html; charset="+label, latin), label)
	}
	// An undeclared body that is not valid UTF-8 uses the HTML default.
	require.Equal(t, "Ação", mustDecode(t, "text/html", latin))
}

func TestDecodeSourceBodyEnforcesByteLimit(t *testing.T) {
	_, err := decodeSourceBody("text/html; charset=utf-8", make([]byte, maxSourceBytes+1))
	require.Error(t, err)
	require.Len(t, mustDecode(t, "text/html; charset=utf-8", make([]byte, maxSourceBytes)), maxSourceBytes)

	// An unknown label with invalid bytes fails closed.
	_, err = decodeSourceBody("text/html; charset=shift_jis", []byte{0xff, 0xfe, 0xfd})
	require.Error(t, err)
}

func TestParseRoboCoreResponseDecodesAccents(t *testing.T) {
	page := `<meta itemprop="name" content="Filamento Ação"><meta itemprop="priceCurrency" content="BRL"><meta itemprop="price" content="10.00"><meta itemprop="availability" content="https://schema.org/InStock"><script>"<span>R$</span>10<span class='comma-hidden'>,</span><span class='super_cents'>00</span> <div class='no_pix'>PIX</div>"</script>`
	encoded := []byte(strings.ReplaceAll(page, "Ação", "A\xe7\xe3o"))
	observed, err := parseRoboCoreResponse("text/html; charset=windows-1252", encoded)
	require.NoError(t, err)
	require.Equal(t, "Filamento Ação", observed.Identity.Title)
	require.EqualValues(t, 1000, observed.PriceCents)
}

func TestRoboCoreOffer(t *testing.T) {
	page := `<meta itemprop="name" content="Filamento Hyper PETG"><meta property="og:image" content="https://cdn.example/petg.png"><meta itemprop="gtin13" content="6971636402305"><meta itemprop="priceCurrency" content="BRL"><meta itemprop="price" content="113.05"><meta itemprop="availability" content="https://schema.org/InStock"><table><tr><td><b>Marca:</b></td><td>Creality</td></tr><tr><td><b>Modelo:</b></td><td>Hyper PETG</td></tr></table><script>"<span>R$</span>113<span class='comma-hidden'>,</span><span class='super_cents'>05</span> <div class='no_pix'>PIX</div>"</script>`
	got, err := parseRoboCoreOffer(page)
	require.NoError(t, err)
	require.Equal(t, "6971636402305", got.Identity.GTIN)
	require.Equal(t, "Creality", got.Identity.Brand)
	require.Equal(t, "Hyper PETG", got.Identity.Model)
	require.Equal(t, "Filamento Hyper PETG", got.Identity.Title)
	require.Equal(t, "https://cdn.example/petg.png", got.ImageURL)
	require.Equal(t, "available", got.Availability)
	require.EqualValues(t, 11305, got.PriceCents)
	require.Equal(t, "pix", got.PaymentCondition)
	conflict, err := parseRoboCoreOffer(page + `<meta itemprop="availability" content="https://schema.org/OutOfStock">`)
	require.NoError(t, err)
	require.Equal(t, "unknown", conflict.Availability)
	require.Equal(t, []string{"available", "unavailable"}, conflict.StockSignals)
	require.EqualValues(t, 11305, conflict.PriceCents)
	unavailable, err := parseRoboCoreOffer(strings.Replace(page, "https://schema.org/InStock", "https://schema.org/OutOfStock", 1))
	require.NoError(t, err)
	require.Equal(t, "unavailable", unavailable.Availability)
	require.EqualValues(t, 11305, unavailable.PriceCents)
	_, err = parseRoboCoreOffer(strings.Replace(page, `content="113.05"`, `content="119.00"`, 1))
	require.Error(t, err)
	_, err = parseRoboCoreOffer(strings.Replace(page, "no_pix", "other", 1))
	require.Error(t, err)
}

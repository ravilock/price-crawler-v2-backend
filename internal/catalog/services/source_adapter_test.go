package services

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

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

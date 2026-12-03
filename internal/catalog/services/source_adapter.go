package services

import (
	"errors"
	"regexp"
	"strconv"
	"strings"

	"golang.org/x/net/html"
)

var roboPix = regexp.MustCompile(`(?i)<span[^>]*>R\$</span>([0-9]+)<span class='comma-hidden'>,</span><span class='super_cents'>([0-9]{2})</span>\s*<div class='no_pix'>PIX`)

func parseRoboCoreOffer(body string) (controlledObservation, error) {
	invalid := errors.New("invalid source data")
	doc, err := html.Parse(strings.NewReader(body))
	if err != nil {
		return controlledObservation{}, invalid
	}
	fields := map[string]string{}
	var signals []string
	identity := collectedIdentity{}
	var content func(*html.Node) string
	content = func(n *html.Node) string {
		if n.Type == html.TextNode {
			return n.Data
		}
		var result strings.Builder
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			result.WriteString(content(c))
		}
		return strings.TrimSpace(result.String())
	}
	var walk func(*html.Node)
	walk = func(n *html.Node) {
		if n.Type == html.ElementNode && n.Data == "tr" {
			var cells []string
			for c := n.FirstChild; c != nil; c = c.NextSibling {
				if c.Type == html.ElementNode && c.Data == "td" {
					cells = append(cells, content(c))
				}
			}
			if len(cells) == 2 {
				var field *string
				switch strings.ToLower(strings.TrimSpace(cells[0])) {
				case "marca:":
					field = &identity.Brand
				case "modelo:":
					field = &identity.Model
				case "variante:":
					field = &identity.Variant
				case "embalagem:":
					field = &identity.Packaging
				}
				if field != nil {
					if *field != "" && normalizeText(*field) != normalizeText(cells[1]) {
						*field = "\x00conflict"
					} else {
						*field = cells[1]
					}
				}
			}
		}
		if n.Type == html.ElementNode && n.Data == "meta" {
			key, value := "", ""
			for _, a := range n.Attr {
				if a.Key == "itemprop" {
					key = a.Val
				}
				if a.Key == "content" {
					value = a.Val
				}
			}
			switch key {
			case "availability":
				switch value {
				case "https://schema.org/InStock":
					signals = append(signals, "available")
				case "https://schema.org/OutOfStock":
					signals = append(signals, "unavailable")
				default:
					signals = append(signals, "unknown")
				}
			case "gtin8", "gtin12", "gtin13", "gtin14", "price", "priceCurrency":
				if old, exists := fields[key]; exists && old != value {
					fields[key] = "conflict"
				} else {
					fields[key] = value
				}
			}
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			walk(c)
		}
	}
	walk(doc)
	if identity.Brand == "\x00conflict" || identity.Model == "\x00conflict" {
		return controlledObservation{}, invalid
	}
	for _, k := range []string{"gtin8", "gtin12", "gtin13", "gtin14"} {
		if fields[k] != "" {
			if identity.GTIN != "" && identity.GTIN != fields[k] {
				return controlledObservation{}, invalid
			}
			identity.GTIN = fields[k]
		}
	}
	result := controlledObservation{Identity: identity, StockSignals: signals, Availability: stockFromSignals(signals)}
	if result.Availability != "available" && (fields["priceCurrency"] == "" || fields["price"] == "" || !roboPix.MatchString(body)) {
		return result, nil
	}
	if fields["priceCurrency"] != "BRL" {
		return controlledObservation{}, invalid
	}
	match := roboPix.FindAllStringSubmatch(body, -1)
	if len(match) == 0 {
		return controlledObservation{}, invalid
	}
	price := match[0][1] + "." + match[0][2]
	for _, m := range match {
		if m[1]+"."+m[2] != price {
			return controlledObservation{}, invalid
		}
	}
	if fields["price"] != price {
		return controlledObservation{}, invalid
	}
	whole, err := strconv.ParseInt(match[0][1], 10, 64)
	if err != nil || whole > 90071992547409 {
		return controlledObservation{}, invalid
	}
	fraction, _ := strconv.ParseInt(match[0][2], 10, 64)
	result.PriceCents = whole*100 + fraction
	if result.PriceCents < 1 || result.PriceCents > 9007199254740991 {
		return controlledObservation{}, invalid
	}
	result.PaymentCondition = "pix"
	return result, nil
}

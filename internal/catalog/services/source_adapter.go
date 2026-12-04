package services

import (
	"bytes"
	"errors"
	"io"
	"mime"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"golang.org/x/net/html"
	"golang.org/x/net/html/charset"
)

// maxSourceBytes is the byte limit on one source response body. The API and
// worker paths read the body with the same limit before decoding.
const maxSourceBytes = 1 << 20

var errInvalidSourceData = errors.New("invalid source data")

// approvedSourceCharsets lists the labels the decoder translates to UTF-8.
// Text that is already valid UTF-8 stays unchanged.
var approvedSourceCharsets = map[string]bool{
	"utf-8": true, "utf8": true, "us-ascii": true, "ascii": true,
	"windows-1252": true, "iso-8859-1": true, "latin1": true, "iso-8859-15": true,
}

// decodeSourceBody converts one response body to UTF-8 text. It preserves valid
// UTF-8, decodes an approved legacy encoding from the declaration, and treats an
// undeclared non-UTF-8 body as windows-1252, the HTML default.
func decodeSourceBody(contentType string, body []byte) (string, error) {
	if len(body) > maxSourceBytes {
		return "", errInvalidSourceData
	}
	label := declaredCharset(contentType)
	if label == "" {
		if utf8.Valid(body) {
			return string(body), nil
		}
		label = "windows-1252"
	}
	if !approvedSourceCharsets[label] {
		// Keep valid UTF-8 when the source declares an unknown label.
		if utf8.Valid(body) {
			return string(body), nil
		}
		return "", errInvalidSourceData
	}
	if label == "utf-8" || label == "utf8" || label == "us-ascii" || label == "ascii" {
		if utf8.Valid(body) {
			return string(body), nil
		}
		// A wrong declaration; fall back to the HTML default.
		label = "windows-1252"
	}
	reader, err := charset.NewReaderLabel(label, bytes.NewReader(body))
	if err != nil {
		return "", errInvalidSourceData
	}
	decoded, err := io.ReadAll(io.LimitReader(reader, int64(maxSourceBytes*3)+1))
	if err != nil {
		return "", errInvalidSourceData
	}
	return string(decoded), nil
}

func declaredCharset(contentType string) string {
	_, params, err := mime.ParseMediaType(contentType)
	if err != nil {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(params["charset"]))
}

// parseRoboCoreResponse decodes one captured page and reads the RoboCore offer.
func parseRoboCoreResponse(contentType string, body []byte) (controlledObservation, error) {
	text, err := decodeSourceBody(contentType, body)
	if err != nil {
		return controlledObservation{}, err
	}
	return parseRoboCoreOffer(text)
}

var roboPix = regexp.MustCompile(`(?i)<span[^>]*>R\$</span>([0-9]+)<span class='comma-hidden'>,</span><span class='super_cents'>([0-9]{2})</span>\s*<div class='no_pix'>PIX`)

func parseRoboCoreOffer(body string) (controlledObservation, error) {
	invalid := errors.New("invalid source data")
	doc, err := html.Parse(strings.NewReader(body))
	if err != nil {
		return controlledObservation{}, invalid
	}
	fields := map[string]string{}
	var signals []string
	var imageURL, title string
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
			key, property, value := "", "", ""
			for _, a := range n.Attr {
				switch a.Key {
				case "itemprop":
					key = a.Val
				case "property":
					property = a.Val
				case "content":
					value = a.Val
				}
			}
			if value != "" && imageURL == "" && (property == "og:image" || key == "image") {
				imageURL = value
			}
			if value != "" && title == "" && (key == "name" || property == "og:title") {
				title = value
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
		if n.Type == html.ElementNode && n.Data == "title" && title == "" {
			title = content(n)
		}
		if n.Type == html.ElementNode && n.Data == "img" && imageURL == "" {
			source, itemprop := "", ""
			for _, a := range n.Attr {
				switch a.Key {
				case "src":
					source = a.Val
				case "itemprop":
					itemprop = a.Val
				}
			}
			if source != "" && itemprop == "image" {
				imageURL = source
			}
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			walk(c)
		}
	}
	walk(doc)
	identity.Title = strings.TrimSpace(title)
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
	result := controlledObservation{Identity: identity, StockSignals: signals, Availability: stockFromSignals(signals), ImageURL: imageURL}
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

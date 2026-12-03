package services

import (
	"errors"
	"io"
	"strconv"
	"strings"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"golang.org/x/net/html"
)

type controlledObservation = models.ControlledObservation

// parseControlledOffer reads the isolated test store format.
func parseControlledOffer(source sourceDocument, body io.Reader) (controlledObservation, error) {
	invalid := errors.New("invalid source data")
	if source.Scope != "test" || !source.Active {
		return controlledObservation{}, invalid
	}
	data, err := io.ReadAll(io.LimitReader(body, (1<<20)+1))
	if err != nil || len(data) > 1<<20 {
		return controlledObservation{}, invalid
	}
	document, err := html.Parse(strings.NewReader(string(data)))
	if err != nil {
		return controlledObservation{}, invalid
	}
	var articles []*html.Node
	var visit func(*html.Node)
	visit = func(node *html.Node) {
		if node.Type == html.ElementNode && node.Data == "article" {
			articles = append(articles, node)
		}
		for child := node.FirstChild; child != nil; child = child.NextSibling {
			visit(child)
		}
	}
	visit(document)
	if len(articles) != 1 {
		return controlledObservation{}, invalid
	}
	fields := make(map[string]string)
	for _, attr := range articles[0].Attr {
		if _, exists := fields[attr.Key]; exists {
			return controlledObservation{}, invalid
		}
		fields[attr.Key] = attr.Val
	}
	var signals []string
	for _, field := range []string{"data-stock", "data-stock-secondary"} {
		if value := fields[field]; value != "" {
			if value != "available" && value != "unavailable" && value != "unknown" {
				value = "unknown"
			}
			signals = append(signals, value)
		}
	}
	availability := stockFromSignals(signals)
	unitCount := int32(0)
	if raw := fields["data-units"]; raw != "" {
		if parsed, err := strconv.ParseInt(raw, 10, 32); err == nil && parsed >= 1 {
			unitCount = int32(parsed)
		}
	}
	identity := collectedIdentity{
		GTIN: fields["data-gtin"], Brand: fields["data-brand"], Model: fields["data-model"], Title: fields["data-title"],
		Variant: fields["data-variant"], Packaging: fields["data-package"], UnitCount: unitCount,
	}
	if fields["data-price"] == "" && fields["data-payment"] == "" && fields["data-currency"] == "" && availability != "available" {
		return controlledObservation{Identity: identity, Availability: availability, StockSignals: signals, ImageURL: fields["data-image"]}, nil
	}
	if fields["data-currency"] != "BRL" || (fields["data-payment"] != "pix" && fields["data-payment"] != "cash") || fields["data-restricted"] != "" {
		return controlledObservation{}, invalid
	}
	parts := strings.Split(fields["data-price"], ".")
	if len(parts) != 2 || len(parts[1]) != 2 || len(parts[0]) == 0 {
		return controlledObservation{}, invalid
	}
	for _, part := range parts {
		for _, digit := range part {
			if digit < '0' || digit > '9' {
				return controlledObservation{}, invalid
			}
		}
	}
	whole, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || whole > 90071992547409 {
		return controlledObservation{}, invalid
	}
	fraction, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return controlledObservation{}, invalid
	}
	amount := whole*100 + fraction
	if amount < 1 || amount > 9007199254740991 {
		return controlledObservation{}, invalid
	}
	return controlledObservation{Identity: identity, Availability: availability, StockSignals: signals, PriceCents: amount, PaymentCondition: fields["data-payment"], ImageURL: fields["data-image"]}, nil
}

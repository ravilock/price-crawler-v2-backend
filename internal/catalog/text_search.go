package catalog

import (
	"regexp"
	"strings"
	"unicode"

	"golang.org/x/text/unicode/norm"
)

// FoldText returns the folded search key for display text. The fold removes
// case and accent differences, so two spellings of the same text share one
// key. The fold applies Unicode NFD decomposition, removes combining marks,
// converts to lowercase, and collapses whitespace runs.
//
// The fold never changes a GTIN. A GTIN keeps its digits and leading zeros,
// and matches by exact equality with MatchesGTIN.
func FoldText(value string) string {
	decomposed := norm.NFD.String(value)
	var folded strings.Builder
	folded.Grow(len(decomposed))
	for _, r := range decomposed {
		if unicode.Is(unicode.Mn, r) {
			continue
		}
		folded.WriteRune(r)
	}
	return strings.Join(strings.Fields(strings.ToLower(folded.String())), " ")
}

// FoldQuery normalizes a search query with the same rules as stored keys.
// The caller folds both the stored text and the query before matching, so
// MatchesLiteral compares like with like.
func FoldQuery(value string) string { return FoldText(value) }

// LiteralPattern escapes folded text for a database substring match. The
// pattern treats every character as literal text, so a query never acts as a
// regular expression.
func LiteralPattern(folded string) string { return regexp.QuoteMeta(folded) }

// MatchesLiteral reports whether foldedText contains foldedQuery as a literal
// substring. An empty query matches any text.
func MatchesLiteral(foldedText, foldedQuery string) bool {
	return strings.Contains(foldedText, foldedQuery)
}

// MatchesGTIN reports whether query equals gtin as an exact string. The match
// keeps leading zeros and never folds the value.
func MatchesGTIN(query, gtin string) bool {
	return gtin != "" && query == gtin
}

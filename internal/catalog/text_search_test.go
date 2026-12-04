package catalog

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFoldTextNormalizesCaseAccentsAndWhitespace(t *testing.T) {
	for _, tc := range []struct {
		name  string
		input string
		want  string
	}{
		{name: "lowercase", input: "FILAMENTO PLA", want: "filamento pla"},
		{name: "composed accent", input: "Padrão", want: "padrao"},
		{name: "decomposed accent", input: "Padra\u0303o", want: "padrao"},
		{name: "cedilla", input: "Ação e Coração", want: "acao e coracao"},
		{name: "extra whitespace", input: "  uma   unidade\t", want: "uma unidade"},
		{name: "empty", input: "   ", want: ""},
		{name: "digits keep leading zeros", input: "00012345600012", want: "00012345600012"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, FoldText(tc.input))
		})
	}
}

func TestFoldQueryUsesTheSameFoldAsStoredKeys(t *testing.T) {
	require.Equal(t, FoldText("Padrão"), FoldQuery("PADRÃO"))
}

func TestLiteralPatternEscapesRegularExpressionCharacters(t *testing.T) {
	// A query such as "a.b" must match the literal dot, not any character.
	require.Equal(t, `a\.b`, LiteralPattern(FoldQuery("A.B")))
	require.Equal(t, `\+\?`, LiteralPattern(FoldQuery("+?")))
	require.Equal(t, `a-b_c`, LiteralPattern(FoldQuery("a-b_c")))
}

func TestMatchesLiteralComparesFoldedTextOnly(t *testing.T) {
	stored := FoldText("Filamento PLA 1 kg")
	require.True(t, MatchesLiteral(stored, FoldQuery("pla")))
	require.True(t, MatchesLiteral(stored, FoldQuery(" 1 KG ")))
	require.True(t, MatchesLiteral(stored, ""))
	require.False(t, MatchesLiteral(stored, FoldQuery("ABS")))
}

func TestMatchesGTINKeepsExactStringWithLeadingZeros(t *testing.T) {
	require.True(t, MatchesGTIN("00012345600012", "00012345600012"))
	require.False(t, MatchesGTIN("12345600012", "00012345600012"))
	require.False(t, MatchesGTIN("", "00012345600012"))
	require.False(t, MatchesGTIN(" 00012345600012 ", "00012345600012"))
}

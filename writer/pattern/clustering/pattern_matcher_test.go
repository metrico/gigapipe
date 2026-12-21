package clustering

import (
	"runtime"
	"slices"
	"strings"
	"testing"
)

func TestMatcherParts(t *testing.T) {
	w := func(v string) Token { return Token{Value: v, Type: Word} }
	gap := Token{Value: Placeholder, Type: Generalized}
	for _, tc := range []struct {
		name           string
		tokens         []Token
		parts          []string
		prefix, suffix bool
	}{
		{"empty", nil, []string{""}, false, false},
		{"literal", []Token{w("a"), w("b")}, []string{"ab"}, false, false},
		{"gap inside", []Token{w("a"), gap, w("b")}, []string{"a", "b"}, false, false},
		{"gaps together", []Token{w("a"), gap, gap, w("b")}, []string{"a", "b"}, false, false},
		{"gap first", []Token{gap, w("a")}, []string{"a"}, true, false},
		{"gap last", []Token{w("a"), gap}, []string{"a", ""}, false, true},
		{"only a gap", []Token{gap}, []string{""}, true, true},
	} {
		m := newPatternMatcherV1(tc.tokens)
		if !slices.Equal(m.parts, tc.parts) || m.unknownPrefix != tc.prefix || m.unknownSuffix != tc.suffix {
			t.Errorf("%s: got %q prefix=%v suffix=%v", tc.name, m.parts, m.unknownPrefix, m.unknownSuffix)
		}
	}
}

func TestMatcherAllocationIsLinearInTheLine(t *testing.T) {
	line := strings.Repeat("ab ", 400<<10/3)
	tokens := Lex(line, nil)
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	newPatternMatcherV1(tokens)
	runtime.ReadMemStats(&after)
	if got := after.TotalAlloc - before.TotalAlloc; got > 8*uint64(len(line)) {
		t.Fatalf("building the matcher for a %d byte line allocated %d bytes", len(line), got)
	}
}

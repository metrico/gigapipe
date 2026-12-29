package regexmatch

import (
	"regexp"
	"testing"
)

func TestAnchorLabelRegex(t *testing.T) {
	tests := []struct {
		pattern, value string
		want           bool
	}{
		{"ad", "load-generator", false},
		{"ad", "ad", true},
		{"a|b", "ab", false},
		{"a|b", "b", true},
		{"a.*", "a\nb", true},
	}
	for _, tt := range tests {
		re := regexp.MustCompile(AnchorLabelRegex(tt.pattern))
		if got := re.MatchString(tt.value); got != tt.want {
			t.Errorf("%q against %q: got %v, want %v", tt.pattern, tt.value, got, tt.want)
		}
	}
	if got := AnchorLabelRegex("x"); got != "(?s)^(?:x)$" {
		t.Errorf("AnchorLabelRegex(x) = %q", got)
	}
}

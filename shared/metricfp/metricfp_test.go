package metricfp

import "testing"

// Expected values were computed by ClickHouse's cityHash64 and bit functions.
func TestPrefixPinned(t *testing.T) {
	cases := []struct {
		name string
		fp   uint64
		want uint64
	}{
		{"up", 12345678901234567890, 15142414269831645906},
		{"up", 3735928559, 15141101950955536111}, // 32-bit Bernstein-sized fingerprint
	}
	for _, c := range cases {
		if got := Prefix(c.name, c.fp); got != c.want {
			t.Errorf("Prefix(%q, %d) = %d, want %d", c.name, c.fp, got, c.want)
		}
	}
}

func TestPrefixTakesTopBitsFromNameAndLowBitsFromHash(t *testing.T) {
	const cityUp uint64 = 15141577472833707455 // cityHash64('up')
	const low = uint64(1)<<52 - 1
	for _, fp := range []uint64{0, 1, 3735928559, 12345678901234567890, ^uint64(0)} {
		got := Prefix("up", fp)
		if got>>52 != cityUp>>52 {
			t.Errorf("fp %d: top bits %x, want %x", fp, got>>52, cityUp>>52)
		}
		if got&low != fp&low {
			t.Errorf("fp %d: low bits changed", fp)
		}
	}
}

func TestPrefixSameNameSharesPrefix(t *testing.T) {
	if Prefix("http_requests_total", 1)>>52 != Prefix("http_requests_total", 1<<60)>>52 {
		t.Error("series of one metric got different prefixes")
	}
}

func TestPrefixEmptyNameKeepsFingerprint(t *testing.T) {
	for _, fp := range []uint64{0, 3735928559, ^uint64(0)} {
		if got := Prefix("", fp); got != fp {
			t.Errorf("Prefix(\"\", %d) = %d", fp, got)
		}
	}
}

func TestSQL(t *testing.T) {
	want := "if(name = '', fingerprint, bitOr(bitShiftLeft(bitShiftRight(cityHash64(name), 52), 52), bitAnd(fingerprint, 0x000FFFFFFFFFFFFF)))"
	if got := SQL("name", "fingerprint"); got != want {
		t.Errorf("SQL = %s", got)
	}
}

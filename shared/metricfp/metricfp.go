// Package metricfp holds the name prefix the writer puts on every metric fingerprint.
package metricfp

import (
	"fmt"

	"github.com/go-faster/city"
)

// PrefixBits is how many top fingerprint bits come from the metric name.
// Stored fingerprints depend on it, so the format is fixed.
const PrefixBits = 12

const lowMask uint64 = 1<<(64-PrefixBits) - 1

// Prefix replaces the top PrefixBits of fp with those of cityHash64(name).
// An empty name returns fp unchanged.
func Prefix(name string, fp uint64) uint64 {
	if name == "" {
		return fp
	}
	return city.CH64([]byte(name))&^lowMask | fp&lowMask
}

// SQL returns the ClickHouse expression that computes Prefix(nameExpr, fpExpr).
func SQL(nameExpr, fpExpr string) string {
	return fmt.Sprintf("if(%[1]s = '', %[2]s, bitOr(bitShiftLeft(bitShiftRight(cityHash64(%[1]s), %[3]d), %[3]d), bitAnd(%[2]s, 0x%016[4]X)))",
		nameExpr, fpExpr, 64-PrefixBits, lowMask)
}

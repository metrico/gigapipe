// Package traceqlconfig holds the server settings of TraceQL evaluation.
package traceqlconfig

import (
	"fmt"
	"os"
	"strconv"
)

const (
	// AncestryRoundsEnv sets the ancestry rounds R of structural operators:
	// traces up to 2^R spans deep resolve.
	AncestryRoundsEnv = "GIGAPIPE_TRACEQL_ANCESTRY_ROUNDS"
	// DefaultAncestryRounds applies when AncestryRoundsEnv is unset.
	DefaultAncestryRounds = 20
	maxAncestryRounds     = 32

	// AutocompleteMaxBytesEnv caps the bytes of the tag names or values one
	// autocomplete request returns; 0 means no cap.
	AutocompleteMaxBytesEnv = "GIGAPIPE_TRACEQL_AUTOCOMPLETE_MAX_BYTES"
	// DefaultAutocompleteMaxBytes applies when AutocompleteMaxBytesEnv is unset.
	DefaultAutocompleteMaxBytes = 1_000_000
)

var (
	ancestryRounds       = DefaultAncestryRounds
	autocompleteMaxBytes = DefaultAutocompleteMaxBytes
)

// Init reads the settings from the environment. Call it at startup.
func Init() error {
	ancestryRounds = DefaultAncestryRounds
	if v := os.Getenv(AncestryRoundsEnv); v != "" {
		rounds, err := strconv.Atoi(v)
		if err != nil || rounds < 1 || rounds > maxAncestryRounds {
			return fmt.Errorf("%s=%q: want an integer from 1 to %d", AncestryRoundsEnv, v, maxAncestryRounds)
		}
		ancestryRounds = rounds
	}
	autocompleteMaxBytes = DefaultAutocompleteMaxBytes
	if v := os.Getenv(AutocompleteMaxBytesEnv); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return fmt.Errorf("%s=%q: want a number of bytes, 0 for no limit", AutocompleteMaxBytesEnv, v)
		}
		autocompleteMaxBytes = n
	}
	return nil
}

// AncestryRounds returns the configured pointer-jumping rounds.
func AncestryRounds() int {
	return ancestryRounds
}

// AutocompleteMaxBytes returns the configured cap of an autocomplete response,
// 0 for none.
func AutocompleteMaxBytes() int {
	return autocompleteMaxBytes
}

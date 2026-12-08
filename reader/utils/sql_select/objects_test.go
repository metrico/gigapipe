package sql_select

import (
	"math"
	"testing"
)

func TestFloatValKeepsEveryDigit(t *testing.T) {
	for _, tc := range []struct {
		val  float64
		want string
	}{
		{0, "0.0"},
		{5, "5.0"},
		{-0.5, "-0.5"},
		{0.95, "0.95"},
		{1e-9, "1e-09"},
		{-1e-9, "-1e-09"},
		{0.0000001, "1e-07"},
		{123456789.123456789, "1.2345678912345679e+08"},
		{1e20, "1e+20"},
		{100000, "100000.0"},
		{math.Inf(1), "inf"},
		{math.Inf(-1), "-inf"},
		{math.NaN(), "nan"},
	} {
		got, err := NewFloatVal(tc.val).String(DefaultCtx())
		if err != nil || got != tc.want {
			t.Errorf("%v: got %q, %v, want %q", tc.val, got, err, tc.want)
		}
	}
}

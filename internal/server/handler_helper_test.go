package server

import (
	"math"
	"strconv"
	"testing"

	"github.com/zeebo/assert"
)

// parseScore parses Redis-style score bounds including special values
func parseScore(s string) (float64, error) {
	switch s {
	case "-inf":
		return float64(math.Inf(-1)), nil
	case "+inf", "inf":
		return float64(math.Inf(1)), nil
	case "-inf(", "-inf[":
		return float64(math.Inf(-1)), nil
	case "+inf(", "+inf[":
		return float64(math.Inf(1)), nil
	}
	if len(s) > 0 && s[0] == '(' {
		s = s[1:]
	}
	return strconv.ParseFloat(s, 64)
}

func TestParseScore(t *testing.T) {
	t.Parallel()
	tests := []struct {
		input    string
		expected float64
		hasError bool
	}{
		// Regular numbers
		{"0", 0, false},
		{"1", 1, false},
		{"-1", -1, false},
		{"3.14", 3.14, false},
		{"-2.5", -2.5, false},
		{"100", 100, false},

		// Special values
		{"-inf", math.Inf(-1), false},
		{"+inf", math.Inf(1), false},
		{"inf", math.Inf(1), false},

		// Exclusive special values
		{"-inf(", math.Inf(-1), false},
		{"-inf[", math.Inf(-1), false},
		{"+inf(", math.Inf(1), false},
		{"+inf[", math.Inf(1), false},

		// Invalid
		{"abc", 0, true},
		{"", 0, true},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			result, err := parseScore(tt.input)
			if tt.hasError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				// Handle NaN comparison
				if math.IsNaN(result) {
					assert.True(t, math.IsNaN(tt.expected))
				} else if math.IsInf(result, 1) {
					assert.True(t, math.IsInf(tt.expected, 1))
				} else if math.IsInf(result, -1) {
					assert.True(t, math.IsInf(tt.expected, -1))
				} else {
					assert.Equal(t, tt.expected, result)
				}
			}
		})
	}
}

func TestParseScoreExclusive(t *testing.T) {
	t.Parallel()
	tests := []struct {
		input       string
		expectedVal float64
		expectedExc bool
		hasError    bool
	}{
		// Regular inclusive
		{"0", 0, false, false},
		{"1", 1, false, false},
		{"3.14", 3.14, false, false},

		// Exclusive with parenthesis
		{"(0", 0, true, false},
		{"(1", 1, true, false},
		{"(3.14", 3.14, true, false},

		// "[" is lex-range syntax, not valid for score ranges
		{"[0", 0, false, true},
		{"[1", 1, false, true},

		// Special values
		{"-inf", math.Inf(-1), false, false},
		{"+inf", math.Inf(1), false, false},
		{"(-inf", math.Inf(-1), true, false},
		{"(+inf", math.Inf(1), true, false},

		// Invalid
		{"abc", 0, false, true},
		{"nan", 0, false, true},
		{"(nan", 0, false, true},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			result, exclusive, err := parseScoreExclusive(tt.input)
			if tt.hasError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.Equal(t, tt.expectedExc, exclusive)
				// Handle NaN/Infinity comparison
				if math.IsInf(result, 1) {
					assert.True(t, math.IsInf(tt.expectedVal, 1))
				} else if math.IsInf(result, -1) {
					assert.True(t, math.IsInf(tt.expectedVal, -1))
				} else {
					assert.Equal(t, tt.expectedVal, result)
				}
			}
		})
	}
}

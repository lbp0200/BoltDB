package proto

import (
	"testing"

	"github.com/zeebo/assert"
)

func TestFormatRedisDouble(t *testing.T) {
	t.Parallel()
	cases := []struct {
		in   float64
		want string
	}{
		{0, "0"},
		{1.5, "1.5"},
		{2, "2"},
		{1e-4, "0.0001"},
		{1e-5, "0.00001"},
		{1e-6, "0.000001"},
		{1e-7, "1e-7"},
		{1.23e-5, "1.23e-5"},
		{0.000123, "0.000123"},
		{0.30000000000000004, "0.30000000000000004"},
		{1e15, "1000000000000000"},
		{1e18, "1000000000000000000"},
		{1e19, "1e+19"},
		{1e20, "1e+20"},
		{12345678901234567, "12345678901234568"},
		{-1e-7, "-1e-7"},
		{-0.00001, "-0.00001"},
	}
	for _, tc := range cases {
		assert.Equal(t, tc.want, FormatRedisDouble(tc.in))
	}
}

package store

import "testing"

func TestMatchPatternRedisSemantics(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		key     string
		pattern string
		want    bool
	}{
		{name: "exact", key: "hello", pattern: "hello", want: true},
		{name: "single star", key: "hello", pattern: "*", want: true},
		{name: "empty pattern empty key", key: "", pattern: "", want: true},
		{name: "empty pattern", key: "a", pattern: "", want: false},
		{name: "question", key: "hello", pattern: "h?llo", want: true},
		{name: "question length", key: "hello", pattern: "h?llo!", want: false},
		{name: "star middle", key: "hello", pattern: "h*llo", want: true},
		{name: "star empty", key: "abc", pattern: "a*c", want: true},
		{name: "star suffix", key: "abc", pattern: "abc*", want: true},
		{name: "multiple stars", key: "abcdef", pattern: "a**c**f", want: true},
		{name: "class match", key: "cat", pattern: "c[ab]t", want: true},
		{name: "class miss", key: "cxt", pattern: "c[ab]t", want: false},
		{name: "class negated match", key: "cxt", pattern: "c[^ab]t", want: true},
		{name: "class negated miss", key: "cat", pattern: "c[^ab]t", want: false},
		{name: "class range", key: "cat", pattern: "c[a-z]t", want: true},
		{name: "class range miss", key: "cAt", pattern: "c[a-z]t", want: false},
		{name: "class reversed range", key: "cbt", pattern: "c[z-a]t", want: true},
		{name: "class escaped bracket", key: "a]c", pattern: `a[\]x]c`, want: true},
		{name: "escaped star literal", key: "a*c", pattern: `a\*c`, want: true},
		{name: "escaped star no wildcard", key: "abc", pattern: `a\*c`, want: false},
		{name: "escaped question", key: "a?c", pattern: `a\?c`, want: true},
		{name: "escaped question literal", key: "abc", pattern: `a\?c`, want: false},
		{name: "unterminated class no match", key: "a[c", pattern: "a[c", want: false},
		{name: "unterminated class matched", key: "ac", pattern: "a[c", want: true},
		{name: "question matches one byte", key: "中", pattern: "?", want: false},
		{name: "three questions match utf8", key: "中", pattern: "???", want: true},
		{name: "star matches utf8", key: "中文", pattern: "中*", want: true},
		{name: "class with star", key: "abc", pattern: "a[bc]*", want: true},
		{name: "case sensitive", key: "ABC", pattern: "abc", want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := matchPattern(tt.key, tt.pattern); got != tt.want {
				t.Errorf("matchPattern(%q, %q) = %v, want %v", tt.key, tt.pattern, got, tt.want)
			}
		})
	}
}

// TestMatchPatternNoExponentialBacktrack guards against the pathological
// pattern that made the old recursive matcher hang.
func TestMatchPatternNoExponentialBacktrack(t *testing.T) {
	t.Parallel()
	key := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaab"
	pattern := "*a*a*a*a*a*a*a*a*a*a*a*a*a*a*a*a*a*a*a*a*c"
	if matchPattern(key, pattern) {
		t.Fatal("unexpected match")
	}
}

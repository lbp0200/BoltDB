package acl

// GlobMatch 实现 Redis stringmatchlen 语义的通配符匹配（字节级、大小写敏感），
// 支持 '*'、'?'、字符类（[abc]、[^a]、[a-z]）和反斜杠转义。
// 与 internal/store/scan.go 的 matchPattern 保持同一 Redis util.c 语义。
func GlobMatch(pattern, subject string) bool {
	if pattern == "*" {
		return true
	}
	skipLongerMatches := false
	return stringMatchLen(pattern, subject, &skipLongerMatches, 0)
}

func stringMatchLen(pattern, str string, skipLongerMatches *bool, depth int) bool {
	if depth > 1000 {
		return false
	}
	pi, si := 0, 0
	for pi < len(pattern) && si < len(str) {
		switch pattern[pi] {
		case '*':
			for pi+1 < len(pattern) && pattern[pi+1] == '*' {
				pi++
			}
			if pi+1 == len(pattern) {
				return true
			}
			for si < len(str) {
				if stringMatchLen(pattern[pi+1:], str[si:], skipLongerMatches, depth+1) {
					return true
				}
				if *skipLongerMatches {
					return false
				}
				si++
			}
			*skipLongerMatches = true
			return false
		case '?':
			si++
		case '[':
			pi++
			negate := false
			if pi < len(pattern) && pattern[pi] == '^' {
				negate = true
				pi++
			}
			match := false
			for {
				if pi >= len(pattern) {
					pi = len(pattern) - 1
					break
				}
				if pattern[pi] == '\\' && pi+1 < len(pattern) {
					pi++
					if pattern[pi] == str[si] {
						match = true
					}
				} else if pattern[pi] == ']' {
					break
				} else if pi+2 < len(pattern) && pattern[pi+1] == '-' {
					start, end := int(pattern[pi]), int(pattern[pi+2])
					c := int(str[si])
					if start > end {
						start, end = end, start
					}
					if c >= start && c <= end {
						match = true
					}
					pi += 2
				} else if pattern[pi] == str[si] {
					match = true
				}
				pi++
			}
			if negate {
				match = !match
			}
			if !match {
				return false
			}
			si++
		case '\\':
			if pi+1 < len(pattern) {
				pi++
			}
			if pattern[pi] != str[si] {
				return false
			}
			si++
		default:
			if pattern[pi] != str[si] {
				return false
			}
			si++
		}
		pi++
		if si == len(str) {
			for pi < len(pattern) && pattern[pi] == '*' {
				pi++
			}
			break
		}
	}
	return pi == len(pattern) && si == len(str)
}

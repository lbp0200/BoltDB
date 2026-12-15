package main

import (
	"bufio"
	"fmt"
	"os"
	"strings"
)

func main() {
	scanner := bufio.NewScanner(os.Stdin)
	var currentName string

	for scanner.Scan() {
		line := scanner.Text()
		trimmed := strings.TrimSpace(line)

		noisePrefixes := []string{"badger", "Level", "Discard", "Set next", "Lifetime", "[ ]", "[B]"}
		if hasAnyPrefix(trimmed, noisePrefixes...) {
			continue
		}

		headerPrefixes := []string{"goos:", "goarch:", "pkg:", "cpu:", "ok ", "FAIL"}
		if hasAnyPrefix(line, headerPrefixes...) {
			fmt.Println(line)
			continue
		}

		if strings.HasPrefix(line, "Benchmark") {
			name, _, _ := strings.Cut(line, "\t")
			name = strings.TrimSpace(name)
			if strings.Contains(name, "-") {
				currentName = name
			}
			continue
		}

		isDigitRow := len(trimmed) > 0 && trimmed[0] >= '0' && trimmed[0] <= '9'
		if currentName != "" && isDigitRow {
			fields := strings.Fields(trimmed)
			if len(fields) >= 3 {
				fmt.Printf(
					"%s\t%s\t%s\t%s\t%s\n",
					currentName,
					fields[0],
					fields[1],
					fields[2],
					strings.Join(fields[3:], " "),
				)
				currentName = ""
			}
		}
	}
}

func hasAnyPrefix(s string, prefixes ...string) bool {
	for _, prefix := range prefixes {
		if strings.HasPrefix(s, prefix) {
			return true
		}
	}
	return false
}

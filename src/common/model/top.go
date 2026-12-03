package model

import "slices"

// the n words with the highest count, highest first. a tie goes to the
// word that sorts first
func Top(words map[string]uint32, n int) []Q4Result {
	top := make([]Q4Result, 0, n+1)
	for word, count := range words {
		if len(top) == n && isSmaller(top[n-1], word, count) {
			continue
		}
		i := slices.IndexFunc(top, func(e Q4Result) bool { return !isSmaller(e, word, count) })
		if i == -1 {
			i = len(top)
		}

		top = slices.Insert(top, i, Q4Result{Word: word, Count: count})

		if len(top) > n {
			top = top[:n]
		}
	}
	return top
}

// whether (bWord, bCount) goes after a in the top
func isSmaller(a Q4Result, bWord string, bCount uint32) bool {
	if a.Count != bCount {
		return a.Count > bCount
	}
	return a.Word < bWord
}

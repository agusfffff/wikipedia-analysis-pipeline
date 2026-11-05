// Package tokenize turns an article abstract into its significant words:
// it lowercases, splits on punctuation (like the \b\w+\b regex of the
// reference notebook), removes stopwords from the union of the English and
// French lists (regardless of the article's language, also like the
// notebook), drops pure-number tokens, drops single-character tokens and
// drops duplicates, preserving the order of first appearance. WordItems
// wraps that list with the per-article and per-word numbering the downstream
// queries need.
package tokenize

import (
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/bbalet/stopwords"

	"tp-wikimedia/common/messageprotocol/inner"
)

var (
	// Python's \w in the notebook is Unicode-aware: letters, numbers and
	// underscore, including accented letters and digits other than ASCII.
	wordRegex   = regexp.MustCompile(`[\p{L}\p{N}_]+`)
	numberRegex = regexp.MustCompile(`^[\p{Nd}]+$`)

	// stopwordMemo caches the union stopword check; the abstract vocabulary
	// is bounded, so this stays small.
	stopwordMemo = make(map[string]bool)
)

// isStopword reports whether word belongs to the union of the English and
// French stopword lists. bbalet does not export its lists, so membership is
// probed by cleaning the word alone: a stopword is removed entirely and
// CleanString returns only whitespace.
func isStopword(word string) bool {
	if stop, ok := stopwordMemo[word]; ok {
		return stop
	}
	stop := strings.TrimSpace(stopwords.CleanString(word, "en", false)) == "" ||
		strings.TrimSpace(stopwords.CleanString(word, "fr", false)) == ""
	stopwordMemo[word] = stop
	return stop
}

// Words returns the abstract's significant words. The language parameter is
// kept for API compatibility; filtering always applies the union of the
// English and French lists, matching the reference notebook. Alphanumeric
// tokens containing digits (e.g. km2, 3d) are kept, like the notebook; only
// pure-number tokens are dropped.
func Words(text string, language string) []string {
	tokens := wordRegex.FindAllString(strings.ToLower(text), -1)

	seen := make(map[string]struct{})
	words := make([]string, 0)
	for _, word := range tokens {
		if numberRegex.MatchString(word) || isStopword(word) {
			continue
		}
		if utf8.RuneCountInString(word) == 1 {
			continue
		}
		if _, dup := seen[word]; dup {
			continue
		}
		seen[word] = struct{}{}
		words = append(words, word)
	}
	return words
}

// WordItems expands an abstract item into one WordItem per significant word,
// numbering each word within the article's deduplicated word list.
func WordItems(item inner.AbstractItem) []inner.WordItem {
	words := Words(item.Abstract, item.Language)
	items := make([]inner.WordItem, len(words))
	for i, word := range words {
		items[i] = inner.WordItem{
			URL:           item.URL,
			Language:      item.Language,
			DateModified:  item.DateModified,
			Word:          word,
			ArticleNumber: item.ArticleNumber,
			TotalArticles: item.TotalArticles,
			WordNumber:    uint32(i + 1),
			TotalWords:    uint32(len(words)),
		}
	}
	return items
}

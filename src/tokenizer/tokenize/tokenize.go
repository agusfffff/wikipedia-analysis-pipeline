// Package tokenize turns an article abstract into its significant words:
// it lowercases, strips punctuation, removes the language's stopwords
// (English and French lists) and drops duplicates, preserving the order of
// first appearance. WordItems wraps that list with the per-article and
// per-word numbering the downstream queries need.
package tokenize

import (
	"strings"

	"github.com/bbalet/stopwords"

	"tp-wikimedia/common/messageprotocol/inner"
)

// Words returns the abstract's significant words for the article's language.
// English and French abstracts are filtered with their stopword list; any
// other language is only tokenized (lowercased, punctuation and numbers
// dropped), never filtered.
func Words(text string, language string) []string {
	tokens := strings.Fields(stopwords.CleanString(text, language, false))

	seen := make(map[string]struct{})
	words := make([]string, 0)
	for _, word := range tokens {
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

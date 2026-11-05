package tokenize

import (
	"reflect"
	"testing"

	"tp-wikimedia/common/messageprotocol/inner"
)

func TestRemovesEnglishStopwords(t *testing.T) {
	words := Words("The quick brown fox jumps over the lazy dog", "en")
	want := []string{"quick", "brown", "fox", "jumps", "lazy", "dog"}
	if !reflect.DeepEqual(words, want) {
		t.Errorf("got %v, want %v", words, want)
	}
}

func TestRemovesFrenchStopwords(t *testing.T) {
	words := Words("Le chat mange du poisson et il dort bien", "fr")
	want := []string{"chat", "mange", "poisson", "dort"}
	if !reflect.DeepEqual(words, want) {
		t.Errorf("got %v, want %v", words, want)
	}
}

func TestDeduplicatesPreservingFirstOccurrenceOrder(t *testing.T) {
	words := Words("dog cat bird cat dog snake", "en")
	want := []string{"dog", "cat", "bird", "snake"}
	if !reflect.DeepEqual(words, want) {
		t.Errorf("got %v, want %v", words, want)
	}
}

func TestSplitsOnPunctuationAndLowercases(t *testing.T) {
	words := Words("Distributed, Systems; Are GREAT!", "en")
	want := []string{"distributed", "systems", "great"}
	if !reflect.DeepEqual(words, want) {
		t.Errorf("got %v, want %v", words, want)
	}
}

func TestDropsNumericTokens(t *testing.T) {
	words := Words("world war 2 ended in 1945", "en")
	want := []string{"world", "war", "ended"}
	if !reflect.DeepEqual(words, want) {
		t.Errorf("got %v, want %v", words, want)
	}
}

func TestKeepsAlphanumericTokensWithDigits(t *testing.T) {
	// The notebook only drops tokens that are pure numbers; km2/3d survive.
	words := Words("asteroid km2 big 3d shape 42", "en")
	want := []string{"asteroid", "km2", "big", "3d", "shape"}
	if !reflect.DeepEqual(words, want) {
		t.Errorf("got %v, want %v", words, want)
	}
}

func TestAppliesUnionOfEnglishAndFrenchStopwordsRegardlessOfLanguage(t *testing.T) {
	// "est" is a French stopword: the notebook removes it even from English
	// text, because it unions both lists for every abstract.
	enWords := Words("the concert est tonight", "en")
	if !reflect.DeepEqual(enWords, []string{"concert", "tonight"}) {
		t.Errorf("en: got %v, want [concert tonight]", enWords)
	}
	frWords := Words("le may arrive demain", "fr")
	if !reflect.DeepEqual(frWords, []string{"arrive", "demain"}) {
		t.Errorf("fr: got %v, want [arrive demain]", frWords)
	}
}

func TestSplitsHyphenatedAndApostropheWords(t *testing.T) {
	// The notebook's \b\w+\b splits on hyphens and apostrophes instead of
	// keeping them inside the token. ("well" is a bbalet English stopword
	// and single-character tokens are dropped, so "n" and "t" disappear.)
	words := Words("foo-bar rock-n-roll don't", "en")
	want := []string{"foo", "bar", "rock", "roll", "don"}
	if !reflect.DeepEqual(words, want) {
		t.Errorf("got %v, want %v", words, want)
	}
}

func TestDropsSingleCharacterTokens(t *testing.T) {
	// Letters standing alone (not even stopwords) carry no signal.
	words := Words("x q w r pg 13", "en")
	want := []string{"pg"}
	if !reflect.DeepEqual(words, want) {
		t.Errorf("got %v, want %v", words, want)
	}
}

func TestKeepsAccentedWords(t *testing.T) {
	words := Words("Astéroïde Bélanger découvert", "fr")
	want := []string{"astéroïde", "bélanger", "découvert"}
	if !reflect.DeepEqual(words, want) {
		t.Errorf("got %v, want %v", words, want)
	}
}

func TestEmptyAbstractYieldsNoWords(t *testing.T) {
	words := Words("   ", "en")
	if len(words) != 0 {
		t.Errorf("got %v, want empty", words)
	}
}

func TestWordItemsNumberWordsWithinArticle(t *testing.T) {
	item := inner.AbstractItem{
		URL:           "http://example.com/a",
		Language:      "en",
		DateModified:  "2023-01-01",
		Abstract:      "dog cat dog",
		ArticleNumber: 3,
		TotalArticles: 10,
	}

	got := WordItems(item)
	if len(got) != 2 {
		t.Fatalf("got %d word items, want 2", len(got))
	}

	first := got[0]
	if first.WordNumber != 1 || first.TotalWords != 2 {
		t.Errorf("first item numbering = (%d, %d), want (1, 2)", first.WordNumber, first.TotalWords)
	}
	second := got[1]
	if second.WordNumber != 2 || second.TotalWords != 2 {
		t.Errorf("second item numbering = (%d, %d), want (2, 2)", second.WordNumber, second.TotalWords)
	}
}

func TestWordItemsCarryArticleMetadata(t *testing.T) {
	item := inner.AbstractItem{
		URL:           "http://example.com/a",
		Language:      "fr",
		DateModified:  "2024-05-05",
		Abstract:      "chat chien",
		ArticleNumber: 7,
		TotalArticles: 20,
	}

	got := WordItems(item)
	if len(got) != 2 {
		t.Fatalf("got %d word items, want 2", len(got))
	}

	for _, w := range got {
		if w.URL != item.URL || w.Language != item.Language || w.DateModified != item.DateModified {
			t.Errorf("word item lost article metadata: %+v", w)
		}
		if w.ArticleNumber != 7 || w.TotalArticles != 20 {
			t.Errorf("word item article numbering = (%d, %d), want (7, 20)", w.ArticleNumber, w.TotalArticles)
		}
	}
}

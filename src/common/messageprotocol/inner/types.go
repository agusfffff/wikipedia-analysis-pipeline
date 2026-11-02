package inner

// BioItem represents an article destined for Q2 biography filtering.
type BioItem struct {
	Name     string
	URL      string
	ImageURL string
	Sections string
}

// ImageDownloadItem represents an article candidate with confirmed biography.
type ImageDownloadItem struct {
	Name     string
	URL      string
	ImageURL string
}

// AbstractItem represents an article abstract destined for tokenization.
// ArticleNumber is the article's 1-based position in the client's dataset and
// TotalArticles how many articles with abstract the dataset has.
type AbstractItem struct {
	URL           string
	Language      string
	DateModified  string
	Abstract      string
	ArticleNumber uint32
	TotalArticles uint32
}

// WordItem represents a single tokenized word of an article, with the article
// and word numbering needed downstream to know when a client is fully processed.
// WordNumber is the word's 1-based position in the article's deduplicated word
// list and TotalWords the size of that list.
type WordItem struct {
	URL           string
	Language      string
	DateModified  string
	Word          string
	ArticleNumber uint32
	TotalArticles uint32
	WordNumber    uint32
	TotalWords    uint32
}

// TokenizedArticle represents an article after tokenization and stopword removal.
type TokenizedArticle struct {
	URL          string
	Language     string
	DateModified string
	Words        []string
}

// WordLanguagesPair groups a word with the languages it appeared in.
type WordLanguagesPair struct {
	Word      string
	Languages []string
}

// WordCountPair groups a word with its batch occurrence frequency.
type WordCountPair struct {
	Word  string
	Count uint32
}

// CountWordsPair represents word count per article URL.
type CountWordsPair struct {
	URL       string
	WordCount uint32
}

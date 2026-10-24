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
type AbstractItem struct {
	URL          string
	Language     string
	DateModified string
	Abstract     string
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

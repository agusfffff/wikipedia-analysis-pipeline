package model

// QueryID identifies each query in the pipeline.
type QueryID uint32

const (
	Query1 QueryID = 1
	Query2 QueryID = 2
	Query3 QueryID = 3
	Query4 QueryID = 4
	Query5 QueryID = 5
)

// Q1Result: English articles <= 2020 (URL, DateModified).
type Q1Result struct {
	URL          string
	DateModified string
}

// Q2Result: Biography articles <= 2020 with downloaded image bytes.
type Q2Result struct {
	Name       string
	URL        string
	ImageBytes []byte
}

// Q3Result: Unique words shared between English and French abstracts.
type Q3Result struct {
	Word string
}

// Q4Result: Word and occurrence count in the Top 20 most frequent words.
type Q4Result struct {
	Word  string
	Count uint32
}

// Q5Result: Articles >= 2021 whose abstract word count exceeds the <= 2020 average.
type Q5Result struct {
	URL       string
	WordCount uint32
}

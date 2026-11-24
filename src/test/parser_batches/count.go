package main

import (
	"errors"
	"io"

	"tp-wikimedia/common/model"
	"tp-wikimedia/parser/parser"
)

// batchTotals counts the batches read and, per parser path, how many of them
// carried at least one article for that path.
type batchTotals struct {
	Batches  int
	Q1       int
	Bio      int
	Abstract int
}

// countBatches reads the dataset in client-sized batches and classifies each
// one with the parser's own logic.
func countBatches(reader DatasetReader, batchSize int) (batchTotals, error) {
	var totals batchTotals
	for {
		raws, err := reader.ReadBatch(batchSize)
		if err != nil && !errors.Is(err, io.EOF) {
			return totals, err
		}
		if len(raws) > 0 {
			totals.add(classify(raws))
		}
		if err != nil || len(raws) == 0 {
			return totals, nil
		}
	}
}

func classify(raws []model.RawArticle) [parser.ClassCount][]model.Article {
	articles := make([]model.Article, len(raws))
	for i := range raws {
		articles[i] = raws[i].ToArticle()
	}
	return parser.GroupByClass(articles)
}

func (t *batchTotals) add(groups [parser.ClassCount][]model.Article) {
	t.Batches++
	if len(groups[parser.ClassQ1]) > 0 {
		t.Q1++
	}
	if len(groups[parser.ClassBio]) > 0 {
		t.Bio++
	}
	if len(groups[parser.ClassAbstract]) > 0 {
		t.Abstract++
	}
}

package main

import (
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/parquet-go/parquet-go"
	"tp-wikimedia/common/model"
)

// loadDataset reads up to n articles from a Kaggle parquet file, the same way the client does.
func loadDataset(path string, n int) ([]model.Article, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	pf, err := parquet.OpenFile(f, info.Size())
	if err != nil {
		return nil, fmt.Errorf("opening parquet %s: %w", path, err)
	}
	gr := parquet.NewGenericReader[model.RawArticle](pf)
	defer gr.Close()

	raw := make([]model.RawArticle, n)
	read, err := gr.Read(raw)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	out := make([]model.Article, read)
	for i := range out {
		out[i] = raw[i].ToArticle()
	}
	return out, nil
}

// synthetic generates articles with the given average abstract and sections
// sizes. The mix (languages, years, bio) is a guess: prefer -dataset.
func synthetic(n, abstractLen, sectionsLen int, seed int64) []model.Article {
	rng := rand.New(rand.NewSource(seed))
	words := strings.Fields("the of and in to was is for on as by with he she his her from at that which " +
		"le la les de des du et en un une est dans pour par sur au avec qui " +
		"history city river football album species village film university born church")

	text := func(size int) string {
		var b strings.Builder
		for b.Len() < size {
			b.WriteString(words[rng.Intn(len(words))])
			b.WriteByte(' ')
		}
		return b.String()
	}
	jitter := func(avg int) int { return avg/2 + rng.Intn(avg+1) } // [avg/2, 1.5*avg]

	out := make([]model.Article, n)
	for i := range out {
		lang := "en"
		switch p := rng.Float64(); {
		case p > 0.9:
			lang = "es"
		case p > 0.55:
			lang = "fr"
		}
		year := 2015 + rng.Intn(11)
		date := strconv.FormatInt(time.Date(year, time.Month(1+rng.Intn(12)), 1, 0, 0, 0, 0, time.UTC).UnixMilli(), 10)

		abstract := ""
		if rng.Float64() > 0.05 {
			abstract = text(jitter(abstractLen))
		}
		firstSection := "Introduction"
		if rng.Float64() < 0.15 {
			firstSection = "Biography"
		}
		sections := fmt.Sprintf(`[{"name":%q,"has_parts":[{"type":"paragraph","value":%q}]}]`,
			firstSection, text(jitter(sectionsLen)))

		out[i] = model.Article{
			URL:          fmt.Sprintf("https://%s.wikipedia.org/wiki/Article_%d", lang, i),
			Name:         fmt.Sprintf("Article %d", i),
			DateModified: date,
			Language:     lang,
			Sections:     sections,
			ImageURL:     fmt.Sprintf("https://upload.wikimedia.org/wikipedia/commons/a/ab/Image_%d.jpg", i),
			Abstract:     abstract,
		}
	}
	return out
}

func loadArticles(dataset string, n, abstractLen, sectionsLen int) ([]model.Article, error) {
	if dataset != "" {
		return loadDataset(dataset, n)
	}
	return synthetic(n, abstractLen, sectionsLen, 42), nil
}

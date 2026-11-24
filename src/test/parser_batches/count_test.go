package main

import (
	"io"
	"testing"

	"tp-wikimedia/common/model"
)

// fakeReader returns one queued batch per call and io.EOF with the last one
type fakeReader struct {
	batches [][]model.RawArticle
}

func (f *fakeReader) ReadBatch(int) ([]model.RawArticle, error) {
	if len(f.batches) == 0 {
		return nil, io.EOF
	}
	batch := f.batches[0]
	f.batches = f.batches[1:]
	if len(f.batches) == 0 {
		return batch, io.EOF
	}
	return batch, nil
}

func (f *fakeReader) Close() error { return nil }

func raw(lang, date, abstract string) model.RawArticle {
	return model.RawArticle{
		InLanguage:   model.RawLanguage{Identifier: lang},
		DateModified: date,
		Abstract:     abstract,
	}
}

func TestCountsTotalBatchesAndBatchesWithDataPerPath(t *testing.T) {
	reader := &fakeReader{batches: [][]model.RawArticle{
		{raw("en", "2019-01-01", "an abstract")},   // q1 + abstract
		{raw("fr", "2023-01-01", "un résumé")},      // abstract
		{raw("de", "2023-01-01", "eine Übersicht")}, // nothing
	}}

	got, err := countBatches(reader, 500)
	if err != nil {
		t.Fatal(err)
	}

	want := batchTotals{Batches: 3, Q1: 1, Bio: 0, Abstract: 2}
	if got != want {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

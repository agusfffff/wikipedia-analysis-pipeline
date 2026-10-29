package main

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func sampleCSVContent() string {
	return `url,name,date_created,date_modified,abstract,sections,identifier,in_language,image
https://en.wikipedia.org/wiki/Albert_Einstein,Albert Einstein,2020-01-01,2020-05-01,"German physicist","[{""name"":""Biography""}]",1001,"{""identifier"":""en""}","{""content_url"":""https://img/einstein.jpg""}"
https://fr.wikipedia.org/wiki/Marie_Curie,Marie Curie,2019-02-01,2020-06-01,"Physicienne et chimiste","[{""name"":""Biographie""}]",1002,fr,https://img/curie.jpg
https://en.wikipedia.org/wiki/Isaac_Newton,Isaac Newton,2021-03-01,2021-07-01,"English polymath","[]",1003,en,"{""content_url"":""https://img/newton.jpg""}"
`
}

func TestCSVReader_ReadBatch(t *testing.T) {
	r := strings.NewReader(sampleCSVContent())
	csvReader := NewCSVReader(r)

	// Batch 1: size 2 -> should return 2 articles
	batch1, err := csvReader.ReadBatch(2)
	if err != nil {
		t.Fatalf("Batch 1 read failed: %v", err)
	}
	if len(batch1) != 2 {
		t.Fatalf("Expected 2 articles in batch 1, got %d", len(batch1))
	}

	art1 := batch1[0]
	if art1.Name != "Albert Einstein" || art1.InLanguage.Identifier != "en" || art1.Image.ContentURL != "https://img/einstein.jpg" || art1.Identifier != 1001 {
		t.Errorf("Article 1 parsed incorrectly: %+v", art1)
	}

	art2 := batch1[1]
	if art2.Name != "Marie Curie" || art2.InLanguage.Identifier != "fr" || art2.Image.ContentURL != "https://img/curie.jpg" || art2.Identifier != 1002 {
		t.Errorf("Article 2 parsed incorrectly: %+v", art2)
	}

	// Batch 2: size 2 -> should return 1 article (last one)
	batch2, err := csvReader.ReadBatch(2)
	if err != nil {
		t.Fatalf("Batch 2 read failed: %v", err)
	}
	if len(batch2) != 1 {
		t.Fatalf("Expected 1 article in batch 2, got %d", len(batch2))
	}
	if batch2[0].Name != "Isaac Newton" || batch2[0].InLanguage.Identifier != "en" || batch2[0].Image.ContentURL != "https://img/newton.jpg" {
		t.Errorf("Article 3 parsed incorrectly: %+v", batch2[0])
	}

	// Batch 3: should return io.EOF
	batch3, err := csvReader.ReadBatch(2)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("Expected io.EOF on exhausted reader, got batch=%v, err=%v", batch3, err)
	}
}

func TestCSVReader_EmptyReader(t *testing.T) {
	r := strings.NewReader("")
	csvReader := NewCSVReader(r)

	batch, err := csvReader.ReadBatch(10)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("Expected io.EOF on empty reader, got batch=%v, err=%v", batch, err)
	}
}

func TestNewDatasetReader_DirectoryAndFile(t *testing.T) {
	tempDir := t.TempDir()
	csvPath := filepath.Join(tempDir, "articles.csv")

	if err := os.WriteFile(csvPath, []byte(sampleCSVContent()), 0644); err != nil {
		t.Fatalf("Failed to create temp csv: %v", err)
	}

	// Test passing directory
	readerDir, err := NewDatasetReader(tempDir)
	if err != nil {
		t.Fatalf("NewDatasetReader(dir) failed: %v", err)
	}
	defer readerDir.Close()

	batch, err := readerDir.ReadBatch(10)
	if err != nil || len(batch) != 3 {
		t.Fatalf("Failed to read from directory dataset: len=%d, err=%v", len(batch), err)
	}

	// Test passing direct file path
	readerFile, err := NewDatasetReader(csvPath)
	if err != nil {
		t.Fatalf("NewDatasetReader(file) failed: %v", err)
	}
	defer readerFile.Close()

	batchF, err := readerFile.ReadBatch(10)
	if err != nil || len(batchF) != 3 {
		t.Fatalf("Failed to read from direct file dataset: len=%d, err=%v", len(batchF), err)
	}
}

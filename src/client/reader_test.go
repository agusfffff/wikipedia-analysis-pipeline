package main

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
	"tp-wikimedia/common/model"
)

func sampleCSVContent() string {
	return `url,name,date_created,date_modified,abstract,sections,identifier,in_language,image
https://en.wikipedia.org/wiki/Albert_Einstein,Albert Einstein,2020-01-01,2020-05-01,"German physicist","[{""name"":""Biography""}]",1001,"{""identifier"":""en""}","{""content_url"":""https://img/einstein.jpg""}"
https://fr.wikipedia.org/wiki/Marie_Curie,Marie Curie,2019-02-01,2020-06-01,"Physicienne et chimiste","[{""name"":""Biographie""}]",1002,fr,https://img/curie.jpg
https://en.wikipedia.org/wiki/Isaac_Newton,Isaac Newton,2021-03-01,2021-07-01,"English polymath","[]",1003,en,"{""content_url"":""https://img/newton.jpg""}"
`
}

func sampleRawArticles() []model.RawArticle {
	return []model.RawArticle{
		{
			Identifier:   1001,
			Name:         "Albert Einstein",
			URL:          "https://en.wikipedia.org/wiki/Albert_Einstein",
			DateCreated:  "2020-01-01",
			DateModified: "2020-05-01",
			Abstract:     "German physicist",
			Sections:     `[{"name":"Biography"}]`,
			InLanguage:   model.RawLanguage{Identifier: "en"},
			Image: model.RawImage{
				ContentURL: "https://img/einstein.jpg",
				Identifier: 501,
				Width:      800,
				Height:     600,
			},
		},
		{
			Identifier:   1002,
			Name:         "Marie Curie",
			URL:          "https://fr.wikipedia.org/wiki/Marie_Curie",
			DateCreated:  "2019-02-01",
			DateModified: "2020-06-01",
			Abstract:     "Physicienne et chimiste",
			Sections:     `[{"name":"Biographie"}]`,
			InLanguage:   model.RawLanguage{Identifier: "fr"},
			Image: model.RawImage{
				ContentURL: "https://img/curie.jpg",
				Identifier: 502,
			},
		},
		{
			Identifier:   1003,
			Name:         "Isaac Newton",
			URL:          "https://en.wikipedia.org/wiki/Isaac_Newton",
			DateCreated:  "2021-03-01",
			DateModified: "2021-07-01",
			Abstract:     "English polymath",
			Sections:     "[]",
			InLanguage:   model.RawLanguage{Identifier: "en"},
			Image: model.RawImage{
				ContentURL: "https://img/newton.jpg",
				Identifier: 503,
			},
		},
	}
}

func createTestParquetFile(filePath string, articles []model.RawArticle) error {
	f, err := os.Create(filePath)
	if err != nil {
		return err
	}
	defer f.Close()

	writer := parquet.NewGenericWriter[model.RawArticle](f)
	if _, err := writer.Write(articles); err != nil {
		return err
	}
	return writer.Close()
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

func TestParquetReader_ReadBatch(t *testing.T) {
	tempDir := t.TempDir()
	parquetPath := filepath.Join(tempDir, "articles.parquet")

	articles := sampleRawArticles()
	if err := createTestParquetFile(parquetPath, articles); err != nil {
		t.Fatalf("Failed to create test parquet file: %v", err)
	}

	reader, err := NewParquetFileReader(parquetPath)
	if err != nil {
		t.Fatalf("NewParquetFileReader failed: %v", err)
	}
	defer reader.Close()

	// Batch 1: size 2 -> should return 2 articles
	batch1, err := reader.ReadBatch(2)
	if err != nil {
		t.Fatalf("Batch 1 read failed: %v", err)
	}
	if len(batch1) != 2 {
		t.Fatalf("Expected 2 articles in batch 1, got %d", len(batch1))
	}

	if batch1[0].Name != "Albert Einstein" || batch1[0].Identifier != 1001 || batch1[0].InLanguage.Identifier != "en" || batch1[0].Image.ContentURL != "https://img/einstein.jpg" {
		t.Errorf("Article 1 mismatch in parquet: %+v", batch1[0])
	}
	if batch1[1].Name != "Marie Curie" || batch1[1].Identifier != 1002 || batch1[1].InLanguage.Identifier != "fr" || batch1[1].Image.ContentURL != "https://img/curie.jpg" {
		t.Errorf("Article 2 mismatch in parquet: %+v", batch1[1])
	}

	// Batch 2: size 2 -> should return 1 article
	batch2, err := reader.ReadBatch(2)
	if err != nil {
		t.Fatalf("Batch 2 read failed: %v", err)
	}
	if len(batch2) != 1 {
		t.Fatalf("Expected 1 article in batch 2, got %d", len(batch2))
	}
	if batch2[0].Name != "Isaac Newton" || batch2[0].Identifier != 1003 {
		t.Errorf("Article 3 mismatch in parquet: %+v", batch2[0])
	}

	// Batch 3: should return io.EOF
	batch3, err := reader.ReadBatch(2)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("Expected io.EOF on exhausted parquet reader, got batch=%v, err=%v", batch3, err)
	}
}

func TestParquetReader_DirectoryAndFile(t *testing.T) {
	tempDir := t.TempDir()
	parquetPath := filepath.Join(tempDir, "dataset.parquet")

	articles := sampleRawArticles()
	if err := createTestParquetFile(parquetPath, articles); err != nil {
		t.Fatalf("Failed to create test parquet file: %v", err)
	}

	// 1. Passing directory containing .parquet
	readerDir, err := NewDatasetReader(tempDir)
	if err != nil {
		t.Fatalf("NewDatasetReader(dir) failed: %v", err)
	}
	defer readerDir.Close()

	batchDir, err := readerDir.ReadBatch(10)
	if err != nil || len(batchDir) != 3 {
		t.Fatalf("Failed to read from directory parquet dataset: len=%d, err=%v", len(batchDir), err)
	}

	// 2. Passing direct .parquet file
	readerFile, err := NewDatasetReader(parquetPath)
	if err != nil {
		t.Fatalf("NewDatasetReader(file) failed: %v", err)
	}
	defer readerFile.Close()

	batchFile, err := readerFile.ReadBatch(10)
	if err != nil || len(batchFile) != 3 {
		t.Fatalf("Failed to read from file parquet dataset: len=%d, err=%v", len(batchFile), err)
	}
}

func readAllArticles(t *testing.T, r DatasetReader, batchSize int) []model.RawArticle {
	t.Helper()
	var all []model.RawArticle
	for {
		batch, err := r.ReadBatch(batchSize)
		if errors.Is(err, io.EOF) {
			return all
		}
		if err != nil {
			t.Fatalf("ReadBatch failed: %v", err)
		}
		all = append(all, batch...)
	}
}

func TestNewDatasetReader_ReadsAllParquetFilesInDir(t *testing.T) {
	tempDir := t.TempDir()
	articles := sampleRawArticles()

	// Two parquet files in the same directory; batchSize 2 forces reads that
	// span the file boundary (2 + 1 in file A, then 3 in file B).
	if err := createTestParquetFile(filepath.Join(tempDir, "a.parquet"), articles[:2]); err != nil {
		t.Fatalf("Failed to create parquet file A: %v", err)
	}
	if err := createTestParquetFile(filepath.Join(tempDir, "b.parquet"), articles[2:]); err != nil {
		t.Fatalf("Failed to create parquet file B: %v", err)
	}

	reader, err := NewDatasetReader(tempDir)
	if err != nil {
		t.Fatalf("NewDatasetReader(dir) failed: %v", err)
	}
	defer reader.Close()

	got := readAllArticles(t, reader, 2)
	if len(got) != len(articles) {
		t.Fatalf("Expected %d articles across both files, got %d", len(articles), len(got))
	}
	for i, want := range articles {
		if got[i].Identifier != want.Identifier || got[i].Name != want.Name {
			t.Errorf("Article %d = %+v, want %+v", i, got[i], want)
		}
	}
}

func TestNewDatasetReader_ReadsAllCSVFilesInDir(t *testing.T) {
	tempDir := t.TempDir()
	rows := strings.Split(strings.TrimSuffix(sampleCSVContent(), "\n"), "\n")

	if err := os.WriteFile(filepath.Join(tempDir, "a.csv"), []byte(strings.Join(rows[:2], "\n")+"\n"), 0644); err != nil {
		t.Fatalf("Failed to create csv file A: %v", err)
	}
	if err := os.WriteFile(filepath.Join(tempDir, "b.csv"), []byte(rows[0]+"\n"+strings.Join(rows[2:], "\n")+"\n"), 0644); err != nil {
		t.Fatalf("Failed to create csv file B: %v", err)
	}

	reader, err := NewDatasetReader(tempDir)
	if err != nil {
		t.Fatalf("NewDatasetReader(dir) failed: %v", err)
	}
	defer reader.Close()

	got := readAllArticles(t, reader, 2)
	if len(got) != 3 {
		t.Fatalf("Expected 3 articles across both csv files, got %d", len(got))
	}
	if got[2].Identifier != 1003 {
		t.Errorf("Article 3 = %+v, want Isaac Newton (1003)", got[2])
	}
}

package main

import (
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"tp-wikimedia/common/model"
)

// DatasetReader is the general interface for reading batches of raw articles from datasets.
// This interface allows future integration of other formats without modifying client logic.
type DatasetReader interface {
	ReadBatch(batchSize int) ([]model.RawArticle, error)
	Close() error
}

// CSVReader reads raw articles from a CSV source.
type CSVReader struct {
	reader     *csv.Reader
	closer     io.Closer
	headerMap  map[string]int
	headerRead bool
	eofReached bool
}

// NewCSVReader creates a new CSVReader from an io.Reader.
func NewCSVReader(r io.Reader) *CSVReader {
	cr := csv.NewReader(r)
	cr.LazyQuotes = true
	cr.FieldsPerRecord = -1
	return &CSVReader{reader: cr}
}

// NewCSVFileReader creates a CSVReader for a specific file on disk.
func NewCSVFileReader(filePath string) (*CSVReader, error) {
	f, err := os.Open(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to open dataset file %s: %w", filePath, err)
	}
	r := NewCSVReader(f)
	r.closer = f
	return r, nil
}

// NewDatasetReader opens a dataset by path.
func NewDatasetReader(path string) (DatasetReader, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("dataset path error: %w", err)
	}

	if info.IsDir() {
		entries, err := os.ReadDir(path)
		if err != nil {
			return nil, fmt.Errorf("failed to read dataset directory %s: %w", path, err)
		}
		for _, entry := range entries {
			if !entry.IsDir() && strings.HasSuffix(strings.ToLower(entry.Name()), ".csv") {
				return NewCSVFileReader(filepath.Join(path, entry.Name()))
			}
		}
		return nil, fmt.Errorf("no supported dataset files (.csv) found in %s", path)
	}

	ext := strings.ToLower(filepath.Ext(path))
	if ext == ".csv" {
		return NewCSVFileReader(path)
	}
	return nil, fmt.Errorf("unsupported dataset format %q (supported: .csv)", ext)
}

// Close closes the underlying dataset file if applicable.
func (r *CSVReader) Close() error {
	if r.closer != nil {
		return r.closer.Close()
	}
	return nil
}

// ReadBatch reads up to batchSize raw articles. Returns io.EOF when no more articles remain.
func (r *CSVReader) ReadBatch(batchSize int) ([]model.RawArticle, error) {
	if r.eofReached {
		return nil, io.EOF
	}

	if !r.headerRead {
		header, err := r.reader.Read()
		if err != nil {
			if errors.Is(err, io.EOF) {
				r.eofReached = true
				return nil, io.EOF
			}
			return nil, fmt.Errorf("failed to read CSV header: %w", err)
		}
		r.headerMap = make(map[string]int, len(header))
		for i, col := range header {
			cleanCol := strings.ToLower(strings.TrimSpace(col))
			r.headerMap[cleanCol] = i
		}
		r.headerRead = true
	}

	articles := make([]model.RawArticle, 0, batchSize)

	for len(articles) < batchSize {
		record, err := r.reader.Read()
		if err != nil {
			if errors.Is(err, io.EOF) {
				r.eofReached = true
				break
			}
			return nil, fmt.Errorf("error reading CSV row: %w", err)
		}

		art := r.parseRecord(record)
		articles = append(articles, art)
	}

	if len(articles) == 0 && r.eofReached {
		return nil, io.EOF
	}

	return articles, nil
}

func (r *CSVReader) getCol(record []string, colNames ...string) string {
	for _, col := range colNames {
		if idx, ok := r.headerMap[col]; ok && idx < len(record) {
			return record[idx]
		}
	}
	return ""
}

func (r *CSVReader) parseRecord(record []string) model.RawArticle {
	var art model.RawArticle

	art.Abstract = r.getCol(record, "abstract")
	art.AdditionalEntities = r.getCol(record, "additional_entities")
	art.DateCreated = r.getCol(record, "date_created")
	art.DateModified = r.getCol(record, "date_modified")
	art.Description = r.getCol(record, "description")
	art.Event = r.getCol(record, "event")
	art.Infoboxes = r.getCol(record, "infoboxes")
	art.IsPartOf = r.getCol(record, "is_part_of")
	art.License = r.getCol(record, "license")
	art.MainEntity = r.getCol(record, "main_entity")
	art.Name = r.getCol(record, "name", "title")
	art.References = r.getCol(record, "references")
	art.Sections = r.getCol(record, "sections")
	art.Tables = r.getCol(record, "tables")
	art.URL = r.getCol(record, "url")
	art.Version = r.getCol(record, "version")

	if idStr := r.getCol(record, "identifier", "id"); idStr != "" {
		if id, err := strconv.ParseInt(idStr, 10, 64); err == nil {
			art.Identifier = id
		}
	}

	// Language: could be plain code ("en") or JSON {"identifier": "en"}
	langStr := r.getCol(record, "in_language", "in_language.identifier", "language")
	trimmedLang := strings.TrimSpace(langStr)
	if strings.HasPrefix(trimmedLang, "{") {
		cleanJSON := strings.ReplaceAll(trimmedLang, `\"`, `"`)
		if err := json.Unmarshal([]byte(cleanJSON), &art.InLanguage); err != nil {
			art.InLanguage.Identifier = trimmedLang
		}
	} else if langStr != "" {
		art.InLanguage.Identifier = langStr
	}

	// Image: could be JSON {"content_url": "...", "identifier": ...} or plain URL
	imageStr := r.getCol(record, "image", "image.content_url", "image_url")
	trimmedImg := strings.TrimSpace(imageStr)
	if strings.HasPrefix(trimmedImg, "{") {
		cleanJSON := strings.ReplaceAll(trimmedImg, `\"`, `"`)
		if err := json.Unmarshal([]byte(cleanJSON), &art.Image); err != nil {
			art.Image.ContentURL = trimmedImg
		}
	} else if imageStr != "" {
		art.Image.ContentURL = imageStr
	}

	return art
}

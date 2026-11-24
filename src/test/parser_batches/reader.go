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

	"github.com/parquet-go/parquet-go"
	"tp-wikimedia/common/model"
)

// DatasetReader is the general interface for reading batches of raw articles from datasets.
// This interface allows seamless integration of different formats (CSV, Parquet) without modifying client logic.
type DatasetReader interface {
	ReadBatch(batchSize int) ([]model.RawArticle, error)
	Close() error
}

// ParquetReader reads raw articles from a Parquet source using parquet-go.
type ParquetReader struct {
	file           *os.File
	reader         *parquet.GenericReader[model.RawArticle]
	size           uint64
	totalRows      uint64
	rowsRead       uint64
	bytesAccounted uint64
	lastBatchBytes uint64
}

// NewParquetReader creates a ParquetReader from an io.ReaderAt and size.
func NewParquetReader(r io.ReaderAt, size int64) (*ParquetReader, error) {
	pfile, err := parquet.OpenFile(r, size)
	if err != nil {
		return nil, fmt.Errorf("failed to open parquet file view: %w", err)
	}
	gr := parquet.NewGenericReader[model.RawArticle](pfile)
	var sz, rows uint64
	if size > 0 {
		sz = uint64(size)
	}
	if nr := pfile.NumRows(); nr > 0 {
		rows = uint64(nr)
	}
	return &ParquetReader{reader: gr, size: sz, totalRows: rows}, nil
}

// NewParquetFileReader creates a ParquetReader for a specific file on disk.
func NewParquetFileReader(filePath string) (*ParquetReader, error) {
	f, err := os.Open(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to open parquet dataset file %s: %w", filePath, err)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("failed to stat parquet dataset file %s: %w", filePath, err)
	}

	pfile, err := parquet.OpenFile(f, info.Size())
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("failed to open parquet file view for %s: %w", filePath, err)
	}

	gr := parquet.NewGenericReader[model.RawArticle](pfile)
	var sz, rows uint64
	if info.Size() > 0 {
		sz = uint64(info.Size())
	}
	if nr := pfile.NumRows(); nr > 0 {
		rows = uint64(nr)
	}
	return &ParquetReader{
		file:      f,
		reader:    gr,
		size:      sz,
		totalRows: rows,
	}, nil
}

// EstimatedBytes returns the file size in bytes of this Parquet dataset.
func (r *ParquetReader) EstimatedBytes() uint64 {
	return r.size
}

// LastBatchDiskBytes returns the disk bytes accounted for by the most recent ReadBatch call.
func (r *ParquetReader) LastBatchDiskBytes() uint64 {
	return r.lastBatchBytes
}

// ReadBatch reads up to batchSize raw articles from the Parquet source.
func (r *ParquetReader) ReadBatch(batchSize int) ([]model.RawArticle, error) {
	batch := make([]model.RawArticle, batchSize)
	n, err := r.reader.Read(batch)
	if err != nil && !errors.Is(err, io.EOF) {
		r.lastBatchBytes = 0
		return nil, fmt.Errorf("error reading parquet batch: %w", err)
	}
	if n == 0 && errors.Is(err, io.EOF) {
		r.lastBatchBytes = 0
		return nil, io.EOF
	}
	r.rowsRead += uint64(n)
	if r.size > 0 && r.totalRows > 0 {
		var newAccounted uint64
		if r.rowsRead >= r.totalRows || errors.Is(err, io.EOF) {
			newAccounted = r.size
		} else {
			newAccounted = (r.size * r.rowsRead) / r.totalRows
		}
		if newAccounted >= r.bytesAccounted {
			r.lastBatchBytes = newAccounted - r.bytesAccounted
			r.bytesAccounted = newAccounted
		} else {
			r.lastBatchBytes = 0
		}
	}
	return batch[:n], nil
}

// Close closes the underlying Parquet file and reader.
func (r *ParquetReader) Close() error {
	var firstErr error
	if r.reader != nil {
		if err := r.reader.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		r.reader = nil
	}
	if r.file != nil {
		if err := r.file.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		r.file = nil
	}
	return firstErr
}

type countingReader struct {
	r         io.Reader
	bytesRead uint64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if n > 0 {
		c.bytesRead += uint64(n)
	}
	return n, err
}

// CSVReader reads raw articles from a CSV source.
type CSVReader struct {
	reader         *csv.Reader
	counter        *countingReader
	closer         io.Closer
	headerMap      map[string]int
	headerRead     bool
	eofReached     bool
	size           uint64
	lastBatchBytes uint64
}

// NewCSVReader creates a new CSVReader from an io.Reader.
func NewCSVReader(r io.Reader) *CSVReader {
	var sz uint64
	if lr, ok := r.(interface{ Len() int }); ok && lr.Len() > 0 {
		sz = uint64(lr.Len())
	}
	counter := &countingReader{r: r}
	cr := csv.NewReader(counter)
	cr.LazyQuotes = true
	cr.FieldsPerRecord = -1
	return &CSVReader{reader: cr, counter: counter, size: sz}
}

// NewCSVFileReader creates a CSVReader for a specific file on disk.
func NewCSVFileReader(filePath string) (*CSVReader, error) {
	f, err := os.Open(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to open dataset file %s: %w", filePath, err)
	}
	r := NewCSVReader(f)
	r.closer = f
	if info, err := f.Stat(); err == nil && info.Size() > 0 {
		r.size = uint64(info.Size())
	}
	return r, nil
}

// EstimatedBytes returns the size in bytes of this CSV dataset.
func (r *CSVReader) EstimatedBytes() uint64 {
	return r.size
}

// LastBatchDiskBytes returns the exact raw bytes read from the CSV stream in the last ReadBatch call.
func (r *CSVReader) LastBatchDiskBytes() uint64 {
	return r.lastBatchBytes
}

// lazyMultiReader chains several dataset files by path, opening each file
// lazily on demand when reached, and closing it as soon as io.EOF is reached.
// This prevents opening hundreds of files upfront at startup, drastically reducing memory usage.
type lazyMultiReader struct {
	paths            []string
	fileSizes        []uint64
	open             func(string) (DatasetReader, error)
	idx              int
	current          DatasetReader
	currentAccounted uint64
	lastBatchBytes   uint64
	totalBytes       uint64
}

func (m *lazyMultiReader) EstimatedBytes() uint64 {
	return m.totalBytes
}

func (m *lazyMultiReader) LastBatchDiskBytes() uint64 {
	return m.lastBatchBytes
}

func (m *lazyMultiReader) ReadBatch(batchSize int) ([]model.RawArticle, error) {
	m.lastBatchBytes = 0
	for m.idx < len(m.paths) {
		if m.current == nil {
			r, err := m.open(m.paths[m.idx])
			if err != nil {
				return nil, fmt.Errorf("failed to open dataset file %s: %w", m.paths[m.idx], err)
			}
			m.current = r
			m.currentAccounted = 0
		}

		batch, err := m.current.ReadBatch(batchSize)
		var delta uint64
		if pr, ok := m.current.(interface{ LastBatchDiskBytes() uint64 }); ok {
			delta = pr.LastBatchDiskBytes()
		}
		m.currentAccounted += delta

		if len(batch) > 0 {
			if errors.Is(err, io.EOF) {
				if m.idx < len(m.fileSizes) && m.fileSizes[m.idx] > m.currentAccounted {
					delta += m.fileSizes[m.idx] - m.currentAccounted
				}
				_ = m.current.Close()
				m.current = nil
				m.currentAccounted = 0
				m.idx++
			}
			m.lastBatchBytes = delta
			return batch, nil
		}
		if errors.Is(err, io.EOF) {
			if m.idx < len(m.fileSizes) && m.fileSizes[m.idx] > m.currentAccounted {
				delta += m.fileSizes[m.idx] - m.currentAccounted
			}
			_ = m.current.Close()
			m.current = nil
			m.currentAccounted = 0
			m.idx++
			continue
		}
		return nil, err
	}
	return nil, io.EOF
}

func (m *lazyMultiReader) Close() error {
	if m.current != nil {
		err := m.current.Close()
		m.current = nil
		return err
	}
	return nil
}

// NewDatasetReader opens a dataset by path (supporting directories, .parquet, or .csv).
// A directory is read as every supported file it contains, in name order.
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
		if readers := openDirEntries(entries, path, ".parquet", func(p string) (DatasetReader, error) {
			return NewParquetFileReader(p)
		}); readers != nil {
			return readers, nil
		}
		if readers := openDirEntries(entries, path, ".csv", func(p string) (DatasetReader, error) {
			return NewCSVFileReader(p)
		}); readers != nil {
			return readers, nil
		}
		return nil, fmt.Errorf("no supported dataset files (.parquet or .csv) found in %s", path)
	}

	ext := strings.ToLower(filepath.Ext(path))
	if ext == ".parquet" {
		return NewParquetFileReader(path)
	}
	if ext == ".csv" {
		return NewCSVFileReader(path)
	}
	return nil, fmt.Errorf("unsupported dataset format %q (supported: .parquet, .csv)", ext)
}

// openDirEntries collects file paths with the given suffix and returns a lazyMultiReader.
// Entries from os.ReadDir arrive in filename order, so the dataset is read in
// a deterministic sequence. Returns nil when no file matches.
func openDirEntries(entries []os.DirEntry, dir, suffix string, open func(string) (DatasetReader, error)) DatasetReader {
	var paths []string
	var fileSizes []uint64
	var totalBytes uint64
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(strings.ToLower(entry.Name()), suffix) {
			continue
		}
		fullPath := filepath.Join(dir, entry.Name())
		paths = append(paths, fullPath)
		var fSize uint64
		if info, err := entry.Info(); err == nil && info.Size() > 0 {
			fSize = uint64(info.Size())
			totalBytes += fSize
		}
		fileSizes = append(fileSizes, fSize)
	}
	if len(paths) == 0 {
		return nil
	}
	return &lazyMultiReader{
		paths:      paths,
		fileSizes:  fileSizes,
		open:       open,
		totalBytes: totalBytes,
	}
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
	r.lastBatchBytes = 0
	if r.eofReached {
		return nil, io.EOF
	}
	var before uint64
	if r.counter != nil {
		before = r.counter.bytesRead
	}
	defer func() {
		if r.counter != nil && r.counter.bytesRead >= before {
			r.lastBatchBytes = r.counter.bytesRead - before
		}
	}()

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

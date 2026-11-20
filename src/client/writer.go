package main

import (
	"encoding/csv"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"sync"

	"tp-wikimedia/common/model"
)

const queryCount = 5

var (
	filenameRegex = regexp.MustCompile(`[^a-zA-Z0-9_\-]+`)
	querySpecs    = [queryCount]struct {
		fileName string
		header   []string
	}{
		{"q1.csv", []string{"url", "date_modified"}},
		{"q2.csv", []string{"name", "url", "image_file"}},
		{"q3.csv", []string{"word"}},
		{"q4.csv", []string{"word", "count"}},
		{"q5.csv", []string{"url", "word_count"}},
	}
)

func sanitizeFilename(name string) string {
	cleaned := filenameRegex.ReplaceAllString(name, "_")
	if len(cleaned) > 100 {
		cleaned = cleaned[:100]
	}
	if cleaned == "" {
		cleaned = "image"
	}
	return cleaned
}

// ResultWriter manages writing the query results to CSV and saving image files.
type ResultWriter struct {
	mu        sync.Mutex
	outputDir string
	imagesDir string
	files     [queryCount]*os.File
	writers   [queryCount]*csv.Writer
	q2Counter int
}

// NewResultWriter creates and initializes a ResultWriter in outputDir.
func NewResultWriter(outputDir string) (*ResultWriter, error) {
	if err := os.MkdirAll(outputDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create output directory %s: %w", outputDir, err)
	}

	imagesDir := filepath.Join(outputDir, "images")
	if err := os.MkdirAll(imagesDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create images directory %s: %w", imagesDir, err)
	}

	w := &ResultWriter{
		outputDir: outputDir,
		imagesDir: imagesDir,
	}

	if err := w.initWriters(); err != nil {
		_ = w.Close()
		return nil, err
	}

	return w, nil
}

func (w *ResultWriter) initWriters() error {
	for i, spec := range querySpecs {
		f, err := os.Create(filepath.Join(w.outputDir, spec.fileName))
		if err != nil {
			return fmt.Errorf("failed to create %s: %w", spec.fileName, err)
		}
		w.files[i] = f
		w.writers[i] = csv.NewWriter(f)
		_ = w.writers[i].Write(spec.header)
	}
	return nil
}

// WriteQ1 writes a Q1 result record.
func (w *ResultWriter) WriteQ1(res *model.Q1Result) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writers[0].Write([]string{res.URL, res.DateModified})
}

// WriteQ2 writes a Q2 result record and persists downloaded image bytes to images/ if present.
func (w *ResultWriter) WriteQ2(res *model.Q2Result) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	var imageRelPath string
	if len(res.ImageBytes) > 0 {
		w.q2Counter++
		imageFileName := fmt.Sprintf("%d_%s.jpg", w.q2Counter, sanitizeFilename(res.Name))
		imagePath := filepath.Join(w.imagesDir, imageFileName)
		if err := os.WriteFile(imagePath, res.ImageBytes, 0644); err == nil {
			imageRelPath = filepath.Join("images", imageFileName)
		}
	}

	return w.writers[1].Write([]string{res.Name, res.URL, imageRelPath})
}

// WriteQ3 writes a Q3 unique shared word.
func (w *ResultWriter) WriteQ3(res *model.Q3Result) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writers[2].Write([]string{res.Word})
}

// WriteQ4 writes a Q4 Top 20 word and count.
func (w *ResultWriter) WriteQ4(res *model.Q4Result) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writers[3].Write([]string{res.Word, strconv.FormatUint(uint64(res.Count), 10)})
}

// WriteQ4Top writes a batch of Q4 Top 20 words and counts.
func (w *ResultWriter) WriteQ4Top(items []model.Q4Result) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, item := range items {
		if err := w.writers[3].Write([]string{item.Word, strconv.FormatUint(uint64(item.Count), 10)}); err != nil {
			return err
		}
	}
	return nil
}

// WriteQ5 writes a Q5 article url and word count.
func (w *ResultWriter) WriteQ5(res *model.Q5Result) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writers[4].Write([]string{res.URL, strconv.FormatUint(uint64(res.WordCount), 10)})
}

// Flush flushes all buffered CSV writers.
func (w *ResultWriter) Flush() {
	w.mu.Lock()
	defer w.mu.Unlock()

	for _, cw := range w.writers {
		if cw != nil {
			cw.Flush()
		}
	}
}

// Close flushes and closes all result files.
func (w *ResultWriter) Close() error {
	w.Flush()

	w.mu.Lock()
	defer w.mu.Unlock()

	var firstErr error
	for _, f := range w.files {
		if f != nil {
			if err := f.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

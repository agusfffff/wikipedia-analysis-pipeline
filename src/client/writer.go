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

var filenameRegex = regexp.MustCompile(`[^a-zA-Z0-9_\-]+`)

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

	q1File   *os.File
	q1Writer *csv.Writer

	q2File   *os.File
	q2Writer *csv.Writer

	q3File   *os.File
	q3Writer *csv.Writer

	q4File   *os.File
	q4Writer *csv.Writer

	q5File   *os.File
	q5Writer *csv.Writer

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
	var err error

	// Q1: url, date_modified
	w.q1File, err = os.Create(filepath.Join(w.outputDir, "q1.csv"))
	if err != nil {
		return fmt.Errorf("failed to create q1.csv: %w", err)
	}
	w.q1Writer = csv.NewWriter(w.q1File)
	_ = w.q1Writer.Write([]string{"url", "date_modified"})

	// Q2: name, url, image_file
	w.q2File, err = os.Create(filepath.Join(w.outputDir, "q2.csv"))
	if err != nil {
		return fmt.Errorf("failed to create q2.csv: %w", err)
	}
	w.q2Writer = csv.NewWriter(w.q2File)
	_ = w.q2Writer.Write([]string{"name", "url", "image_file"})

	// Q3: word
	w.q3File, err = os.Create(filepath.Join(w.outputDir, "q3.csv"))
	if err != nil {
		return fmt.Errorf("failed to create q3.csv: %w", err)
	}
	w.q3Writer = csv.NewWriter(w.q3File)
	_ = w.q3Writer.Write([]string{"word"})

	// Q4: word, count
	w.q4File, err = os.Create(filepath.Join(w.outputDir, "q4.csv"))
	if err != nil {
		return fmt.Errorf("failed to create q4.csv: %w", err)
	}
	w.q4Writer = csv.NewWriter(w.q4File)
	_ = w.q4Writer.Write([]string{"word", "count"})

	// Q5: url, word_count
	w.q5File, err = os.Create(filepath.Join(w.outputDir, "q5.csv"))
	if err != nil {
		return fmt.Errorf("failed to create q5.csv: %w", err)
	}
	w.q5Writer = csv.NewWriter(w.q5File)
	_ = w.q5Writer.Write([]string{"url", "word_count"})

	return nil
}

// WriteQ1 writes a Q1 result record.
func (w *ResultWriter) WriteQ1(res *model.Q1Result) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.q1Writer.Write([]string{res.URL, res.DateModified})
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

	return w.q2Writer.Write([]string{res.Name, res.URL, imageRelPath})
}

// WriteQ3 writes a Q3 unique shared word.
func (w *ResultWriter) WriteQ3(res *model.Q3Result) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.q3Writer.Write([]string{res.Word})
}

// WriteQ4 writes a Q4 Top 20 word and count.
func (w *ResultWriter) WriteQ4(res *model.Q4Result) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.q4Writer.Write([]string{res.Word, strconv.FormatUint(uint64(res.Count), 10)})
}

// WriteQ4Top writes a batch of Q4 Top 20 words and counts.
func (w *ResultWriter) WriteQ4Top(items []model.Q4Result) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, item := range items {
		if err := w.q4Writer.Write([]string{item.Word, strconv.FormatUint(uint64(item.Count), 10)}); err != nil {
			return err
		}
	}
	return nil
}

// WriteQ5 writes a Q5 article url and word count.
func (w *ResultWriter) WriteQ5(res *model.Q5Result) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.q5Writer.Write([]string{res.URL, strconv.FormatUint(uint64(res.WordCount), 10)})
}

// Flush flushes all buffered CSV writers.
func (w *ResultWriter) Flush() {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.q1Writer != nil {
		w.q1Writer.Flush()
	}
	if w.q2Writer != nil {
		w.q2Writer.Flush()
	}
	if w.q3Writer != nil {
		w.q3Writer.Flush()
	}
	if w.q4Writer != nil {
		w.q4Writer.Flush()
	}
	if w.q5Writer != nil {
		w.q5Writer.Flush()
	}
}

// Close flushes and closes all result files.
func (w *ResultWriter) Close() error {
	w.Flush()

	w.mu.Lock()
	defer w.mu.Unlock()

	var firstErr error
	closeFile := func(f *os.File) {
		if f != nil {
			if err := f.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}

	closeFile(w.q1File)
	closeFile(w.q2File)
	closeFile(w.q3File)
	closeFile(w.q4File)
	closeFile(w.q5File)

	return firstErr
}


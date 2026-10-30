package main

import (
	"encoding/csv"
	"os"
	"path/filepath"
	"testing"

	"tp-wikimedia/common/model"
)

func TestResultWriter_FullLifecycle(t *testing.T) {
	tempDir := t.TempDir()

	writer, err := NewResultWriter(tempDir)
	if err != nil {
		t.Fatalf("NewResultWriter failed: %v", err)
	}

	// 1. Write Q1
	if err := writer.WriteQ1(&model.Q1Result{URL: "https://wiki/1", DateModified: "2020-01-01"}); err != nil {
		t.Fatalf("WriteQ1 failed: %v", err)
	}

	// 2. Write Q2 (with image bytes)
	fakeImgBytes := []byte{0xFF, 0xD8, 0xFF, 0xE0, 0x01, 0x02}
	if err := writer.WriteQ2(&model.Q2Result{Name: "Alan Turing", URL: "https://wiki/turing", ImageBytes: fakeImgBytes}); err != nil {
		t.Fatalf("WriteQ2 failed: %v", err)
	}

	// Write Q2 (without image bytes)
	if err := writer.WriteQ2(&model.Q2Result{Name: "Ada Lovelace", URL: "https://wiki/lovelace", ImageBytes: nil}); err != nil {
		t.Fatalf("WriteQ2 without image failed: %v", err)
	}

	// 3. Write Q3
	if err := writer.WriteQ3(&model.Q3Result{Word: "science"}); err != nil {
		t.Fatalf("WriteQ3 failed: %v", err)
	}

	// 4. Write Q4 (individual and top batch)
	if err := writer.WriteQ4(&model.Q4Result{Word: "algorithm", Count: 42}); err != nil {
		t.Fatalf("WriteQ4 failed: %v", err)
	}
	topItems := []model.Q4Result{
		{Word: "data", Count: 30},
		{Word: "network", Count: 25},
	}
	if err := writer.WriteQ4Top(topItems); err != nil {
		t.Fatalf("WriteQ4Top failed: %v", err)
	}

	// 5. Write Q5
	if err := writer.WriteQ5(&model.Q5Result{URL: "https://wiki/modern", WordCount: 1500}); err != nil {
		t.Fatalf("WriteQ5 failed: %v", err)
	}

	// Close writer
	if err := writer.Close(); err != nil {
		t.Fatalf("writer.Close() failed: %v", err)
	}

	readCSV := func(filename string) [][]string {
		f, err := os.Open(filepath.Join(tempDir, filename))
		if err != nil {
			t.Fatalf("Failed to open %s: %v", filename, err)
		}
		defer f.Close()
		records, err := csv.NewReader(f).ReadAll()
		if err != nil {
			t.Fatalf("Failed to parse %s: %v", filename, err)
		}
		return records
	}

	// Verify Q1
	q1Records := readCSV("q1.csv")
	if len(q1Records) != 2 || q1Records[0][0] != "url" || q1Records[1][0] != "https://wiki/1" || q1Records[1][1] != "2020-01-01" {
		t.Errorf("q1.csv mismatch: %+v", q1Records)
	}

	// Verify Q2
	q2Records := readCSV("q2.csv")
	if len(q2Records) != 3 {
		t.Fatalf("Expected 3 rows in q2.csv, got %d", len(q2Records))
	}
	if q2Records[1][0] != "Alan Turing" || q2Records[1][1] != "https://wiki/turing" {
		t.Errorf("q2.csv row 1 mismatch: %+v", q2Records[1])
	}
	savedImgRelPath := q2Records[1][2]
	if savedImgRelPath == "" {
		t.Errorf("Expected image file path in q2.csv row 1, got empty")
	}
	// Verify image file on disk
	savedImgBytes, err := os.ReadFile(filepath.Join(tempDir, savedImgRelPath))
	if err != nil || string(savedImgBytes) != string(fakeImgBytes) {
		t.Errorf("Saved image bytes mismatch: got %v, err=%v", savedImgBytes, err)
	}
	// Row 2 without image
	if q2Records[2][0] != "Ada Lovelace" || q2Records[2][2] != "" {
		t.Errorf("q2.csv row 2 mismatch: %+v", q2Records[2])
	}

	// Verify Q3
	q3Records := readCSV("q3.csv")
	if len(q3Records) != 2 || q3Records[1][0] != "science" {
		t.Errorf("q3.csv mismatch: %+v", q3Records)
	}

	// Verify Q4
	q4Records := readCSV("q4.csv")
	if len(q4Records) != 4 || q4Records[1][0] != "algorithm" || q4Records[1][1] != "42" {
		t.Errorf("q4.csv mismatch: %+v", q4Records)
	}
	if q4Records[2][0] != "data" || q4Records[2][1] != "30" {
		t.Errorf("q4.csv top item mismatch: %+v", q4Records[2])
	}

	// Verify Q5
	q5Records := readCSV("q5.csv")
	if len(q5Records) != 2 || q5Records[1][0] != "https://wiki/modern" || q5Records[1][1] != "1500" {
		t.Errorf("q5.csv mismatch: %+v", q5Records)
	}
}


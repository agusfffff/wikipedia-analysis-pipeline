package model

import "testing"

func TestYearOf_EpochMillis(t *testing.T) {
	// 1730379520000 ms = 2024-10-31, the format of date_modified in the parquet dataset
	year, ok := YearOf("1730379520000")
	if !ok || year != 2024 {
		t.Errorf("expected 2024, got %d (ok=%v)", year, ok)
	}
}

func TestYearOf_DateString(t *testing.T) {
	year, ok := YearOf("2020-05-01")
	if !ok || year != 2020 {
		t.Errorf("expected 2020, got %d (ok=%v)", year, ok)
	}
}

func TestYearOf_Invalid(t *testing.T) {
	if _, ok := YearOf("abc"); ok {
		t.Error("expected ok=false for an invalid date")
	}
}

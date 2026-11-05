package model

import (
	"strconv"
	"strings"
	"time"
)

// YearOf returns the year of an article's DateModified.
//
// The dataset stores date_modified as a parquet TIMESTAMP, which the client
// reads as epoch milliseconds in string form (e.g. "1730379520000"). Dates
// written as "2006-01-02..." (CSV datasets, tests) are accepted too.
// ok is false when the value can't be parsed.
func YearOf(date string) (year int, ok bool) {
	if millis, err := strconv.ParseInt(strings.TrimSpace(date), 10, 64); err == nil && millis > 1_000_000_000_000 {
		return time.UnixMilli(millis).UTC().Year(), true
	}
	if len(date) >= 4 {
		if year, err := strconv.Atoi(date[:4]); err == nil {
			return year, true
		}
	}
	if t, err := time.Parse(time.RFC3339, date); err == nil {
		return t.Year(), true
	}
	return 0, false
}

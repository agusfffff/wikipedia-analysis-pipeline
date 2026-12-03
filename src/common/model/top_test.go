package model

import (
	"slices"
	"testing"
)

func TestTopKeepsTheWordsWithTheHighestCountHighestFirst(t *testing.T) {
	words := map[string]uint32{"a": 1, "b": 5, "c": 3, "d": 4}

	got := Top(words, 3)

	want := []Q4Result{{"b", 5}, {"d", 4}, {"c", 3}}
	if !slices.Equal(got, want) {
		t.Errorf("Top = %v, want %v", got, want)
	}
}

func TestTopBreaksTiesByWord(t *testing.T) {
	words := map[string]uint32{"z": 2, "m": 2, "a": 2, "x": 9}

	got := Top(words, 3)

	want := []Q4Result{{"x", 9}, {"a", 2}, {"m", 2}}
	if !slices.Equal(got, want) {
		t.Errorf("Top = %v, want %v", got, want)
	}
}

func TestTopWithFewerWordsReturnsThemAll(t *testing.T) {
	got := Top(map[string]uint32{"a": 1, "b": 2}, 20)

	want := []Q4Result{{"b", 2}, {"a", 1}}
	if !slices.Equal(got, want) {
		t.Errorf("Top = %v, want %v", got, want)
	}
}

func TestTopOfNoWordsIsEmpty(t *testing.T) {
	if got := Top(nil, 20); len(got) != 0 {
		t.Errorf("Top = %v, want empty", got)
	}
}

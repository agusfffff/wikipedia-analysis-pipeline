package clientstate

import (
	"slices"
	"testing"
)

func setWith(ks ...uint32) *IntervalSet {
	is := NewIntervalSet()
	for _, k := range ks {
		is.Add(k)
	}
	return is
}

func TestAddReportsWhetherIdWasNew(t *testing.T) {
	is := NewIntervalSet()
	if !is.Add(5) {
		t.Fatal("first Add(5) = false, want true")
	}
	if is.Add(5) {
		t.Fatal("second Add(5) = true, want false (duplicate)")
	}
}

func TestDuplicateInsideIntervalIsDetected(t *testing.T) {
	is := setWith(1, 2, 3, 4)
	if is.Add(3) {
		t.Fatal("Add(3) inside [1,4] = true, want false")
	}
}

func TestContains(t *testing.T) {
	is := setWith(1, 2, 3, 7, 8, 9)
	for _, tc := range []struct {
		k    uint32
		want bool
	}{
		{0, false}, {1, true}, {2, true}, {3, true},
		{4, false}, {5, false}, {6, false},
		{7, true}, {9, true}, {10, false}, {100, false},
	} {
		if got := is.Contains(tc.k); got != tc.want {
			t.Errorf("Contains(%d) = %v, want %v", tc.k, got, tc.want)
		}
	}
}

func TestIntervalsMergeWhenGapIsFilled(t *testing.T) {
	is := NewIntervalSet()

	is.Add(1)
	is.Add(2)
	is.Add(5)
	assertIntervals(t, is, []interval{{1, 2}, {5, 5}})

	is.Add(4)
	assertIntervals(t, is, []interval{{1, 2}, {4, 5}})

	is.Add(3)
	assertIntervals(t, is, []interval{{1, 5}})
}

func assertIntervals(t *testing.T, is *IntervalSet, want []interval) {
	t.Helper()
	if !slices.Equal(is.intervals, want) {
		t.Fatalf("intervals = %v, want %v", is.intervals, want)
	}
}

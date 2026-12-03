package batchlog

import (
	"slices"
	"testing"

	"tp-wikimedia/common/binio"
	"tp-wikimedia/common/shard"
)

func setWith(ks ...uint32) *IntervalSet {
	is := NewIntervalSet(1)
	for _, k := range ks {
		is.Add(k)
	}
	return is
}

func TestAddReportsWhetherIdWasNew(t *testing.T) {
	is := NewIntervalSet(1)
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
	is := NewIntervalSet(1)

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

// Replica 2 of 3 receives k = 2, 5, 8...: stored by local index they form one
// interval, so its first 3 batches are complete.
func TestShardedKeysFormOneInterval(t *testing.T) {
	is := NewIntervalSet(3)
	for _, k := range []uint32{8, 2, 5} {
		if !is.Add(k) {
			t.Fatalf("Add(%d) = false, want true", k)
		}
	}
	if is.Add(5) {
		t.Fatal("Add(5) again = true, want false (duplicate)")
	}
	if !is.Contains(8) || is.Contains(11) {
		t.Fatalf("Contains(8) = %v, Contains(11) = %v; want true, false", is.Contains(8), is.Contains(11))
	}
	if got := is.Count(); got != 3 {
		t.Fatalf("Count() = %d, want 3", got)
	}
	if !is.IsComplete(3) {
		t.Fatal("IsComplete(3) = false, want true: k 2, 5, 8 are the first 3 of the shard")
	}
	assertIntervals(t, is, []interval{{1, 3}})
}

func TestCountAddsEveryInterval(t *testing.T) {
	if got := setWith(1, 2, 3, 7, 9).Count(); got != 5 {
		t.Fatalf("Count() = %d, want 5", got)
	}
}

func TestEncodeKeepsTheReplicas(t *testing.T) {
	is := NewIntervalSet(3)
	is.Add(2)
	is.Add(5)
	w := binio.NewWriter()
	is.Encode(w)

	decoded := DecodeIntervalSet(binio.NewReader(w.Bytes()))
	if !decoded.Contains(5) || decoded.Contains(8) || decoded.Count() != 2 {
		t.Fatalf("decoded set: Contains(5) = %v, Contains(8) = %v, Count() = %d; want true, false, 2",
			decoded.Contains(5), decoded.Contains(8), decoded.Count())
	}
	if !decoded.Add(8) {
		t.Fatal("decoded set lost the replicas: Add(8) was not new")
	}
	if !decoded.IsComplete(3) {
		t.Fatal("decoded set lost the replicas: k 2, 5, 8 are not the first 3 of the shard")
	}
}

// routed with shard.Replica, the batches of each replica form one interval:
// the set and the routing agree on which k belong together
func TestRoutedBatchesFormOneIntervalPerReplica(t *testing.T) {
	const replicas, n = 3, 20
	sets := map[int]*IntervalSet{}
	for r := 1; r <= replicas; r++ {
		sets[r] = NewIntervalSet(replicas)
	}
	for k := uint32(1); k <= n; k++ {
		if !sets[shard.Replica(k, replicas)].Add(k) {
			t.Fatalf("Add(%d) = false, want true", k)
		}
	}
	for r, is := range sets {
		want := shard.CountFor(n, replicas, r)
		assertIntervals(t, is, []interval{{1, want}})
	}
}

package shard

import "testing"

func TestReplicaFirstBatchGoesToReplicaOne(t *testing.T) {
	if got := Replica(1, 3); got != 1 {
		t.Fatalf("Replica(1, 3) = %d, want 1", got)
	}
}

func TestReplicaLastOfRoundGoesToLastReplica(t *testing.T) {
	if got := Replica(3, 3); got != 3 {
		t.Fatalf("Replica(3, 3) = %d, want 3", got)
	}
}

func TestReplicaWrapsAround(t *testing.T) {
	if got := Replica(4, 3); got != 1 {
		t.Fatalf("Replica(4, 3) = %d, want 1", got)
	}
}

func TestReplicaWithOneReplicaIsOne(t *testing.T) {
	if got := Replica(5, 1); got != 1 {
		t.Fatalf("Replica(5, 1) = %d, want 1", got)
	}
}

func TestReplicaWithoutSeqIsOne(t *testing.T) {
	if got := Replica(0, 3); got != 1 {
		t.Fatalf("Replica(0, 3) = %d, want 1", got)
	}
}

func TestCountForFirstReplicaGetsRemainder(t *testing.T) {
	if got := CountFor(7, 3, 1); got != 3 {
		t.Fatalf("CountFor(7, 3, 1) = %d, want 3", got)
	}
}

func TestCountForLastReplicaWithoutRemainder(t *testing.T) {
	if got := CountFor(7, 3, 3); got != 2 {
		t.Fatalf("CountFor(7, 3, 3) = %d, want 2", got)
	}
}

func TestCountForMoreReplicasThanBatches(t *testing.T) {
	if got := CountFor(2, 3, 3); got != 0 {
		t.Fatalf("CountFor(2, 3, 3) = %d, want 0", got)
	}
}

func TestCountForSingleReplicaGetsAll(t *testing.T) {
	if got := CountFor(5, 1, 1); got != 5 {
		t.Fatalf("CountFor(5, 1, 1) = %d, want 5", got)
	}
}

func TestCountForMatchesReplica(t *testing.T) {
	counts := map[int]uint32{}
	for k := uint32(1); k <= 7; k++ {
		counts[Replica(k, 3)]++
	}
	for r := 1; r <= 3; r++ {
		if got := CountFor(7, 3, r); got != counts[r] {
			t.Fatalf("CountFor(7, 3, %d) = %d, Replica counted %d", r, got, counts[r])
		}
	}
}

// the batches Replica sends to each replica get local indexes 1, 2, 3... in
// order, so a replica's batches have no gaps once indexed
func TestLocalIndexNumbersEachReplicaWithoutGaps(t *testing.T) {
	for r := 1; r <= 4; r++ {
		next := map[int]uint32{}
		for k := uint32(1); k <= 20; k++ {
			replica := Replica(k, r)
			next[replica]++
			if got := LocalIndex(k, r); got != next[replica] {
				t.Fatalf("LocalIndex(%d, %d) = %d, want %d (batch %d of replica %d)",
					k, r, got, next[replica], next[replica], replica)
			}
		}
	}
}

func TestLocalIndexWithoutSeqIsZero(t *testing.T) {
	if got := LocalIndex(0, 3); got != 0 {
		t.Fatalf("LocalIndex(0, 3) = %d, want 0", got)
	}
}

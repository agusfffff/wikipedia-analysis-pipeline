// single routing rule for batches by seq number
package shard

// returns the replica that receives batch k out of r replicas
// k == 0 (no seq) and r <= 1 always go to replica 1
func Replica(k uint32, r int) int {
	if k == 0 || r <= 1 {
		return 1
	}
	return int((k-1)%uint32(r)) + 1
}

// returns the position of batch k among the batches its replica receives:
// replica j of r gets k = j, j+r, j+2r... as 1, 2, 3...
// k == 0 (no seq) is 0 and r <= 1 keeps k as is
func LocalIndex(k uint32, r int) uint32 {
	if k == 0 || r <= 1 {
		return k
	}
	return (k-1)/uint32(r) + 1
}

// returns how many batches k in [1, n] Replica sends to replica
// r <= 1 is treated as a single replica
func CountFor(n uint32, r, replica int) uint32 {
	if r <= 1 {
		if replica == 1 {
			return n
		}
		return 0
	}
	if replica < 1 || replica > r {
		return 0
	}
	count := n / uint32(r)
	if uint32(replica) <= n%uint32(r) {
		count++
	}
	return count
}

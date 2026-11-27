// single routing rule for batches by seq number
// every publisher that spreads batch k over R replicas uses Replica, and whoever
// needs to know how many of 1..N a replica gets uses CountFor
package shard

// Replica returns the 1-based replica that receives batch k out of r replicas.
// k == 0 (no seq) and r <= 1 always go to replica 1.
func Replica(k uint32, r int) int {
	if k == 0 || r <= 1 {
		return 1
	}
	return int((k-1)%uint32(r)) + 1
}

// CountFor returns how many batches k in [1, n] Replica sends to replica.
// r <= 1 is treated as a single replica.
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

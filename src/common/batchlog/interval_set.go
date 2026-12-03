package batchlog

import (
	"slices"
	"sort"
	"tp-wikimedia/common/binio"
	"tp-wikimedia/common/shard"
)

type interval struct{ start, end uint32 }

// guarda los ids recibidos como intervalos ordenados, disjuntos y no adyacentes
// 1 2 3 5 queda [1,3] [5,5]
//
// con r replicas guarda shard.LocalIndex(k, r): la replica j de r recibe
// k = j, j+r, j+2r... y asi quedan seguidos. todos los k de un set tienen que
// ser del mismo shard (si no, dos k distintos caen en el mismo indice).
// con r = 1 guarda k tal cual. k = 0 (sin seq) no se guarda nunca
type IntervalSet struct {
	replicas  uint32
	intervals []interval
}

func NewIntervalSet(replicas int) *IntervalSet {
	if replicas < 1 {
		replicas = 1
	}
	return &IntervalSet{
		replicas:  uint32(replicas),
		intervals: []interval{},
	}
}

func (is *IntervalSet) index(k uint32) uint32 {
	return shard.LocalIndex(k, int(is.replicas))
}

// devuelve el priemr intervalo cuyo end sea mayor o igual a k
// si k esta en el set es en ese intervalo, si no en el anterior
func (is *IntervalSet) firstIntervalAfter(k uint32) int {
	return sort.Search(len(is.intervals), func(i int) bool {
		return is.intervals[i].end >= k
	})
}

func (is *IntervalSet) Contains(k uint32) bool {
	if k == 0 {
		return false
	}
	k = is.index(k)
	i := is.firstIntervalAfter(k)
	return i < len(is.intervals) && is.intervals[i].start <= k
}

// agrega k y devuelve si era nuevo
func (is *IntervalSet) Add(k uint32) bool {
	if k == 0 {
		return false
	}
	k = is.index(k)
	i := is.firstIntervalAfter(k)
	if i < len(is.intervals) && is.intervals[i].start <= k {
		return false
	}

	// k cae entre [i-1] y [i]
	joinsLeft := i > 0 && is.intervals[i-1].end+1 == k
	joinstRight := i < len(is.intervals) && is.intervals[i].start == k+1

	switch {

	case joinsLeft && joinstRight:
		is.intervals[i-1].end = is.intervals[i].end
		is.intervals = slices.Delete(is.intervals, i, i+1)

	case joinsLeft:
		is.intervals[i-1].end = k

	case joinstRight:
		is.intervals[i].start = k

	default:
		is.intervals = slices.Insert(is.intervals, i, interval{k, k})
	}
	return true
}

// cuantos k tiene el set
func (is *IntervalSet) Count() uint32 {
	var count uint32
	for _, iv := range is.intervals {
		count += iv.end - iv.start + 1
	}
	return count
}

// si tiene los primeros n batches de su shard
func (is *IntervalSet) IsComplete(n uint32) bool {
	return len(is.intervals) == 1 && is.intervals[0].start == 1 && is.intervals[0].end == n
}

func (is *IntervalSet) Encode(w *binio.Writer) {
	w.WriteUint32(is.replicas)
	w.WriteUint32(uint32(len(is.intervals)))
	for _, iv := range is.intervals {
		w.WriteUint32(iv.start)
		w.WriteUint32(iv.end)
	}
}

func DecodeIntervalSet(r *binio.Reader) *IntervalSet {
	replicas := max(r.ReadUint32(), 1)
	n := r.ReadCount()
	is := &IntervalSet{replicas: replicas, intervals: make([]interval, 0, n)}
	for range n {
		start := r.ReadUint32()
		end := r.ReadUint32()
		is.intervals = append(is.intervals, interval{start, end})
	}
	return is
}

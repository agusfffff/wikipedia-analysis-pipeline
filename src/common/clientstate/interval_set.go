package clientstate

import (
	"slices"
	"sort"
	"tp-wikimedia/common/binio"
)

type interval struct{ start, end uint32 }

// guarda los ids recibidos como intervalos ordenados, disjuntos y no adyacentes
// 1 2 3 5 queda [1,3] [5,5]
type IntervalSet struct {
	intervals []interval
}

func NewIntervalSet() *IntervalSet {
	return &IntervalSet{
		intervals: []interval{},
	}
}

// devuelve el priemr intervalo cuyo end sea mayor o igual a k
// si k esta en el set es en ese intervalo, si no en el anterior
func (is *IntervalSet) firstIntervalAfter(k uint32) int {
	return sort.Search(len(is.intervals), func(i int) bool {
		return is.intervals[i].end >= k
	})
}

func (is *IntervalSet) Contains(k uint32) bool {
	i := is.firstIntervalAfter(k)
	return i < len(is.intervals) && is.intervals[i].start <= k
}

// agrega k y devuelve si era nuevo
func (is *IntervalSet) Add(k uint32) bool {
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

// si el set es completo o sea se procesaron todos los datos
func (is *IntervalSet) IsComplete(n uint32) bool {
	return len(is.intervals) == 1 && is.intervals[0].start == 1 && is.intervals[0].end == n
}

func (is *IntervalSet) Encode(w *binio.Writer) {
	w.WriteUint32(uint32(len(is.intervals)))
	for _, iv := range is.intervals {
		w.WriteUint32(iv.start)
		w.WriteUint32(iv.end)
	}
}

func DecodeIntervalSet(r *binio.Reader) *IntervalSet {
	n := r.ReadCount()
	is := &IntervalSet{intervals: make([]interval, 0, n)}
	for range n {
		start := r.ReadUint32()
		end := r.ReadUint32()
		is.intervals = append(is.intervals, interval{start, end})
	}
	return is
}

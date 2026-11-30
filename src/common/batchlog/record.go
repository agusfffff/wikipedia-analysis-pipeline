package batchlog

import (
	"fmt"

	"tp-wikimedia/common/binio"
)

// byte type record
const (
	// applied batch: B + batch number + effect
	batchRecord byte = 'B'
	// origin sent n batches: C + origin + n
	sentCountRecord byte = 'C'
	// result of batch k published and confirmed: S + batch number
	sentRecord byte = 'S'
)

type record interface {
	encode(w *binio.Writer)
	in(c *clientState) bool
	markIn(c *clientState)
}

type batchRec struct {
	k      uint32
	effect []byte
}

func (b batchRec) encode(w *binio.Writer) {
	w.WriteUint8(batchRecord)
	w.WriteUint32(b.k)
	w.WriteBytes(b.effect)
}

func (b batchRec) in(c *clientState) bool {
	return c.seen.Contains(b.k)
}
func (b batchRec) markIn(c *clientState) {
	c.seen.Add(b.k)
}

type sentCountRec struct {
	origin string
	n      uint32
}

func (sc sentCountRec) encode(w *binio.Writer) {
	w.WriteUint8(sentCountRecord)
	w.WriteString(sc.origin)
	w.WriteUint32(sc.n)
}

func (sc sentCountRec) in(c *clientState) bool {
	_, ok := c.sentCounts[sc.origin]
	return ok
}
func (sc sentCountRec) markIn(c *clientState) {
	c.sentCounts[sc.origin] = sc.n
}

type sentRec struct {
	k uint32
}

func (s sentRec) encode(w *binio.Writer) {
	w.WriteUint8(sentRecord)
	w.WriteUint32(s.k)
}

func (s sentRec) in(c *clientState) bool {
	return c.sent.Contains(s.k)
}
func (s sentRec) markIn(c *clientState) {
	c.sent.Add(s.k)
}

// reads a record written by encode
func decodeRecord(data []byte) (record, error) {
	r := binio.NewReader(data)
	var rec record

	switch recordType := r.ReadUint8(); recordType {
	case batchRecord:
		rec = batchRec{k: r.ReadUint32(), effect: r.ReadBytes()}
	case sentCountRecord:
		rec = sentCountRec{origin: r.ReadString(), n: r.ReadUint32()}
	case sentRecord:
		rec = sentRec{k: r.ReadUint32()}
	default:
		return nil, fmt.Errorf("unknown record type %q", recordType)
	}
	return rec, r.Err()
}

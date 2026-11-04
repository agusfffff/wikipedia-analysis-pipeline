package main

import (
	"encoding/binary"
	"errors"

	"tp-wikimedia/common/model"
)

// Same wire layout as common/messageprotocol/inner (tag, length-prefixed
// big-endian strings), reimplemented here so both strategies pay exactly the
// same encoding cost and the only difference is which fields travel.

var errShort = errors.New("short message")

type writer struct{ buf []byte }

func newWriter(sizeHint int) *writer { return &writer{buf: make([]byte, 0, sizeHint)} }

func (w *writer) byte(b byte) { w.buf = append(w.buf, b) }
func (w *writer) u32(v uint32) { w.buf = binary.BigEndian.AppendUint32(w.buf, v) }
func (w *writer) str(s string) {
	w.u32(uint32(len(s)))
	w.buf = append(w.buf, s...)
}
func (w *writer) bool(v bool) {
	if v {
		w.byte(1)
	} else {
		w.byte(0)
	}
}

type reader struct {
	data []byte
	off  int
	err  error
}

func (r *reader) byte() byte {
	if r.err != nil || r.off+1 > len(r.data) {
		r.err = errShort
		return 0
	}
	b := r.data[r.off]
	r.off++
	return b
}

func (r *reader) u32() uint32 {
	if r.err != nil || r.off+4 > len(r.data) {
		r.err = errShort
		return 0
	}
	v := binary.BigEndian.Uint32(r.data[r.off:])
	r.off += 4
	return v
}

func (r *reader) str() string {
	n := int(r.u32())
	if r.err != nil || r.off+n > len(r.data) {
		r.err = errShort
		return ""
	}
	s := string(r.data[r.off : r.off+n])
	r.off += n
	return s
}

// projection describes which fields of an article travel to a destination.
type projection struct {
	tag    byte
	encode func(w *writer, a *model.Article)
	decode func(r *reader) model.Article
}

// full is what the parser sends today: the 7 fields, to every bound queue.
var full = projection{
	tag: 0x10,
	encode: func(w *writer, a *model.Article) {
		w.str(a.URL)
		w.str(a.Name)
		w.str(a.DateModified)
		w.str(a.Language)
		w.str(a.Sections)
		w.str(a.ImageURL)
		w.str(a.Abstract)
	},
	decode: func(r *reader) model.Article {
		return model.Article{
			URL: r.str(), Name: r.str(), DateModified: r.str(), Language: r.str(),
			Sections: r.str(), ImageURL: r.str(), Abstract: r.str(),
		}
	},
}

// q1Proj carries what results_q1 uses (model.Q1Result).
var q1Proj = projection{
	tag: 0x41,
	encode: func(w *writer, a *model.Article) {
		w.str(a.URL)
		w.str(a.DateModified)
	},
	decode: func(r *reader) model.Article {
		return model.Article{URL: r.str(), DateModified: r.str()}
	},
}

// abstractProj carries what the tokenizer uses (inner.TokenizedArticle + abstract).
var abstractProj = projection{
	tag: 0x42,
	encode: func(w *writer, a *model.Article) {
		w.str(a.URL)
		w.str(a.Language)
		w.str(a.DateModified)
		w.str(a.Abstract)
	},
	decode: func(r *reader) model.Article {
		return model.Article{URL: r.str(), Language: r.str(), DateModified: r.str(), Abstract: r.str()}
	},
}

// bioProj carries what the Q2 path uses (model.Q2Result needs name, url and the image).
var bioProj = projection{
	tag: 0x43,
	encode: func(w *writer, a *model.Article) {
		w.str(a.URL)
		w.str(a.Name)
		w.str(a.ImageURL)
	},
	decode: func(r *reader) model.Article {
		return model.Article{URL: r.str(), Name: r.str(), ImageURL: r.str()}
	},
}

func encodeBatch(p projection, clientID string, articles []*model.Article, isEOF bool) []byte {
	w := newWriter(1024)
	w.byte(p.tag)
	w.str(clientID)
	w.bool(isEOF)
	w.u32(uint32(len(articles)))
	for _, a := range articles {
		p.encode(w, a)
	}
	return w.buf
}

func decodeBatch(p projection, data []byte) (string, []model.Article, bool, error) {
	r := &reader{data: data}
	if tag := r.byte(); r.err == nil && tag != p.tag {
		return "", nil, false, errors.New("unexpected message tag")
	}
	clientID := r.str()
	isEOF := r.byte() == 1
	n := r.u32()
	if r.err != nil {
		return "", nil, false, r.err
	}
	articles := make([]model.Article, n)
	for i := range articles {
		articles[i] = p.decode(r)
	}
	return clientID, articles, isEOF, r.err
}

package transport_mock

import (
	"bytes"
	"hash/fnv"
	"image"
	"image/jpeg"
	"sync"
)

const DefaultPoolSize = 16

// Pool holds a pre-generated set of realistic, valid JPEG images in memory so
// mock downloads simulate real payload weight (~50-200 KB) with zero per-request
// CPU encoding overhead and zero binary assets in git.
type Pool struct {
	images [][]byte
}

var (
	defaultPoolOnce sync.Once
	defaultPool     *Pool
)

// DefaultPool returns the process-wide shared pool of 16 pre-generated JPEGs.
func DefaultPool() *Pool {
	defaultPoolOnce.Do(func() {
		defaultPool = NewPool(DefaultPoolSize)
	})
	return defaultPool
}

// NewPool generates size distinct valid JPEG images ranging across ~50-200 KB.
func NewPool(size int) *Pool {
	if size <= 0 {
		size = DefaultPoolSize
	}
	imgs := make([][]byte, size)
	for i := 0; i < size; i++ {
		imgs[i] = generateSyntheticJPEG(i, size)
	}
	return &Pool{images: imgs}
}

// Pick returns a deterministic JPEG from the pool for the given URL/key.
func (p *Pool) Pick(key string) []byte {
	if p == nil || len(p.images) == 0 {
		return nil
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	idx := int(h.Sum32()) % len(p.images)
	return p.images[idx]
}

// Len returns the number of images in the pool.
func (p *Pool) Len() int {
	if p == nil {
		return 0
	}
	return len(p.images)
}

// Images returns the underlying slice of pre-generated JPEG payloads.
func (p *Pool) Images() [][]byte {
	if p == nil {
		return nil
	}
	return p.images
}

// generateSyntheticJPEG builds a textured colorful RGBA image and JPEG-encodes it.
// Widths ramp from 360x270 up to 720x540 with deterministic high-frequency texture
// so JPEG compression yields realistic ~50-200 KB files without collapsing to tiny blobs.
func generateSyntheticJPEG(idx, total int) []byte {
	frac := 0.0
	if total > 1 {
		frac = float64(idx) / float64(total-1)
	}
	width := 360 + int(frac*360)
	height := (width * 3) / 4

	img := image.NewRGBA(image.Rect(0, 0, width, height))
	state := uint64(0x9e3779b97f4a7c15) ^ uint64(idx+1)*0xbf58476d1ce4e5b9
	pix := img.Pix

	for y := 0; y < height; y++ {
		gy := uint8((y * 255) / height)
		rowOff := y * img.Stride
		for x := 0; x < width; x++ {
			// xorshift64* for fast deterministic per-pixel detail
			state ^= state >> 12
			state ^= state << 25
			state ^= state >> 27
			rnd := state * 0x2545f4914f6cdd1d

			gx := uint8((x * 255) / width)
			off := rowOff + x*4
			pix[off] = uint8((uint16(gx)+uint16(byte(rnd>>56)))>>1) ^ uint8(idx*17)
			pix[off+1] = uint8((uint16(gy) + uint16(byte(rnd>>48))) >> 1)
			pix[off+2] = uint8((uint16(255-gx) + uint16(byte(rnd>>40))) >> 1)
			pix[off+3] = 255
		}
	}

	var buf bytes.Buffer
	buf.Grow(width * height / 2)
	_ = jpeg.Encode(&buf, img, &jpeg.Options{Quality: 82})
	return buf.Bytes()
}

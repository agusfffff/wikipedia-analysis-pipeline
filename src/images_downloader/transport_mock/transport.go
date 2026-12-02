package transport_mock

import (
	"bytes"
	"io"
	"math/rand"
	"net/http"
	"strconv"
	"time"
)

const (
	DefaultMinLatency = 150 * time.Millisecond
	DefaultMaxLatency = 600 * time.Millisecond
	DefaultTailChance = 0.10
	DefaultTailMax    = 1200 * time.Millisecond
)

// Config controls the simulated latency and image pool of the mock transport.
type Config struct {
	MinLatency time.Duration
	MaxLatency time.Duration
	TailChance float64
	TailMax    time.Duration
	Pool       *Pool
	// DisableLatency skips sleeping when explicitly set (useful for fast unit tests).
	DisableLatency bool
}

func (c Config) withDefaults() Config {
	if !c.DisableLatency {
		if c.MinLatency <= 0 {
			c.MinLatency = DefaultMinLatency
		}
		if c.MaxLatency < c.MinLatency {
			c.MaxLatency = DefaultMaxLatency
			if c.MaxLatency < c.MinLatency {
				c.MaxLatency = c.MinLatency
			}
		}
		if c.TailChance < 0 {
			c.TailChance = 0
		} else if c.TailChance == 0 {
			c.TailChance = DefaultTailChance
		}
		if c.TailMax < c.MaxLatency {
			c.TailMax = DefaultTailMax
			if c.TailMax < c.MaxLatency {
				c.TailMax = c.MaxLatency
			}
		}
	}
	if c.Pool == nil {
		c.Pool = DefaultPool()
	}
	return c
}

// transport replaces http.Client's RoundTripper with a realistic mock that
// introduces variable jitter and returns valid pre-generated JPEG images.
type transport struct {
	cfg Config
}

// NewTransport creates a realistic mock RoundTripper with default jitter (150-600ms)
// and the shared pool of 16 pre-generated 50-200 KB JPEGs.
func NewTransport() http.RoundTripper {
	return NewTransportWithConfig(Config{})
}

// NewTransportWithConfig creates a mock RoundTripper with custom latency/pool settings.
func NewTransportWithConfig(cfg Config) http.RoundTripper {
	return &transport{cfg: cfg.withDefaults()}
}

func (t *transport) sampleLatency() time.Duration {
	if t.cfg.DisableLatency {
		return 0
	}
	minNs := t.cfg.MinLatency.Nanoseconds()
	maxNs := t.cfg.MaxLatency.Nanoseconds()
	if t.cfg.TailChance > 0 && t.cfg.TailMax > t.cfg.MaxLatency && rand.Float64() < t.cfg.TailChance {
		minNs = maxNs
		maxNs = t.cfg.TailMax.Nanoseconds()
	}
	if maxNs <= minNs {
		return time.Duration(minNs)
	}
	return time.Duration(minNs + rand.Int63n(maxNs-minNs+1))
}

func (t *transport) RoundTrip(req *http.Request) (*http.Response, error) {
	if delay := t.sampleLatency(); delay > 0 {
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-req.Context().Done():
			timer.Stop()
			return nil, req.Context().Err()
		}
	}

	urlKey := ""
	if req != nil && req.URL != nil {
		urlKey = req.URL.String()
	}
	payload := t.cfg.Pool.Pick(urlKey)

	return &http.Response{
		StatusCode:    http.StatusOK,
		Header:        http.Header{"Content-Type": {"image/jpeg"}, "Content-Length": {strconv.Itoa(len(payload))}, "X-Image-Source": {"mock"}},
		ContentLength: int64(len(payload)),
		Body:          io.NopCloser(bytes.NewReader(payload)),
		Request:       req,
	}, nil
}

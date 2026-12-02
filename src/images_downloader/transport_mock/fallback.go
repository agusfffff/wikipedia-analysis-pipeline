package transport_mock

import (
	"log/slog"
	"net/http"
	"sync"
	"time"
)

const (
	DefaultRateLimitThreshold = 3
	DefaultRateLimitWindow    = time.Minute
	DefaultFallbackDuration   = time.Minute
)

type circuitState int

const (
	stateClosed circuitState = iota
	stateOpen
)

// FallbackConfig configures the circuit-breaker transport that uses the real
// HTTP API by default and fails over to the realistic mock API after repeated
// HTTP 429 (Too Many Requests) responses within RateLimitWindow.
type FallbackConfig struct {
	Base               http.RoundTripper
	Mock               http.RoundTripper
	MockConfig         Config
	RateLimitThreshold int
	RateLimitWindow    time.Duration
	FallbackDuration   time.Duration
	OnFallbackOpen     func(until time.Time)
	Now                func() time.Time
}

// FallbackTransport wraps a real RoundTripper with a 3-state circuit breaker
// (CLOSED -> OPEN for FallbackDuration -> HALF-OPEN single probe).
// When tripped or open, requests are fulfilled seamlessly by the mock transport
// so no article/image is dropped due to upstream rate limiting.
type FallbackTransport struct {
	base           http.RoundTripper
	mock           http.RoundTripper
	pool           *Pool
	threshold      int
	window         time.Duration
	duration       time.Duration
	onFallbackOpen func(until time.Time)
	now            func() time.Time

	mu            sync.Mutex
	state         circuitState
	rateLimitHits []time.Time
	openUntil     time.Time
	probing       bool
}

// NewFallbackTransport constructs a FallbackTransport with sensible defaults
// (threshold=3 429s within a 1m sliding window, fallback duration=1m, realistic JPEG pool + jitter).
func NewFallbackTransport(cfg FallbackConfig) *FallbackTransport {
	base := cfg.Base
	if base == nil {
		base = http.DefaultTransport
	}
	mockCfg := cfg.MockConfig.withDefaults()
	mock := cfg.Mock
	if mock == nil {
		mock = NewTransportWithConfig(mockCfg)
	}
	threshold := cfg.RateLimitThreshold
	if threshold <= 0 {
		threshold = DefaultRateLimitThreshold
	}
	window := cfg.RateLimitWindow
	if window <= 0 {
		window = DefaultRateLimitWindow
	}
	duration := cfg.FallbackDuration
	if duration <= 0 {
		duration = DefaultFallbackDuration
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	return &FallbackTransport{
		base:           base,
		mock:           mock,
		pool:           mockCfg.Pool,
		threshold:      threshold,
		window:         window,
		duration:       duration,
		onFallbackOpen: cfg.OnFallbackOpen,
		now:            nowFn,
	}
}

// OpenFallbackUntil switches this transport into OPEN (mock) state at least
// until the given timestamp. Used for cross-replica coordination when a sibling
// downloader trips the rate-limit circuit breaker.
func (t *FallbackTransport) OpenFallbackUntil(until time.Time) {
	now := t.now()
	if !until.After(now) {
		return
	}
	t.mu.Lock()
	wasOpen := t.state == stateOpen && now.Before(t.openUntil)
	if until.After(t.openUntil) {
		t.openUntil = until
	}
	t.state = stateOpen
	t.rateLimitHits = nil
	t.probing = false
	t.mu.Unlock()

	if !wasOpen {
		slog.Warn("Received sibling fallback notice; switching to mock image API", "until", until.Format(time.RFC3339))
	}
}

// IsFallbackActive reports whether the circuit breaker is currently open (serving mock).
func (t *FallbackTransport) IsFallbackActive() bool {
	now := t.now()
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.state == stateOpen && now.Before(t.openUntil)
}

// MockImage returns a deterministic synthetic JPEG from the shared pool so callers
// can synthesize a realistic fallback image without dropping an article.
func (t *FallbackTransport) MockImage(key string) []byte {
	return t.pool.Pick(key)
}

func (t *FallbackTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	isProbe := false

	t.mu.Lock()
	if t.state == stateOpen {
		if t.now().Before(t.openUntil) {
			t.mu.Unlock()
			return t.mock.RoundTrip(req)
		}
		if t.probing {
			t.mu.Unlock()
			return t.mock.RoundTrip(req)
		}
		t.probing = true
		isProbe = true
	}
	t.mu.Unlock()

	resp, err := t.base.RoundTrip(req)
	if err != nil {
		if isProbe {
			t.mu.Lock()
			t.probing = false
			t.state = stateClosed
			t.rateLimitHits = nil
			t.mu.Unlock()
		}
		return nil, err
	}

	if resp.StatusCode == http.StatusTooManyRequests {
		var openUntil time.Time
		var notify bool
		var serveMock bool

		t.mu.Lock()
		now := t.now()
		if isProbe {
			t.probing = false
			t.state = stateOpen
			t.openUntil = now.Add(t.duration)
			t.rateLimitHits = nil
			openUntil = t.openUntil
			notify = true
			serveMock = true
		} else {
			cutoff := now.Add(-t.window)
			kept := t.rateLimitHits[:0]
			for _, ts := range t.rateLimitHits {
				if !ts.Before(cutoff) {
					kept = append(kept, ts)
				}
			}
			t.rateLimitHits = append(kept, now)
			if len(t.rateLimitHits) >= t.threshold {
				t.state = stateOpen
				t.openUntil = now.Add(t.duration)
				t.rateLimitHits = nil
				openUntil = t.openUntil
				notify = true
				serveMock = true
			}
		}
		t.mu.Unlock()

		if serveMock {
			if resp.Body != nil {
				_ = resp.Body.Close()
			}
			if isProbe {
				slog.Warn("Wikimedia probe still rate-limited (429); extending mock image API fallback", "duration", t.duration, "until", openUntil.Format(time.RFC3339))
			} else {
				slog.Warn("Wikimedia rate-limited; switching to mock image API fallback", "threshold", t.threshold, "window", t.window, "duration", t.duration, "until", openUntil.Format(time.RFC3339))
			}
			if notify && t.onFallbackOpen != nil {
				t.onFallbackOpen(openUntil)
			}
			return t.mock.RoundTrip(req)
		}
		return resp, nil
	}

	// Non-429 response (200, 404, 5xx, etc.): real API responded.
	// Note: sliding-window rateLimitHits are NOT cleared by a single 200 so a
	// 429 -> 200 -> 429 -> 200 -> 429 throttle loop still trips within RateLimitWindow.
	t.mu.Lock()
	recovered := isProbe
	if isProbe {
		t.probing = false
		t.state = stateClosed
		t.rateLimitHits = nil
	}
	t.mu.Unlock()

	if recovered {
		slog.Info("Wikimedia API probe succeeded; returning to real image downloads", "status", resp.StatusCode)
	}
	return resp, nil
}

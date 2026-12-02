package transport_mock

import (
	"bytes"
	"context"
	"image/jpeg"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func makeResp(status int, body []byte) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{},
		Body:       io.NopCloser(bytes.NewReader(body)),
	}
}

func TestPoolGeneratesValidRealisticJPEGs(t *testing.T) {
	pool := NewPool(DefaultPoolSize)
	if pool.Len() != DefaultPoolSize {
		t.Fatalf("pool.Len() = %d, want %d", pool.Len(), DefaultPoolSize)
	}

	var minSz, maxSz int
	for i, imgBytes := range pool.Images() {
		if _, err := jpeg.Decode(bytes.NewReader(imgBytes)); err != nil {
			t.Fatalf("pool image %d is not a valid JPEG: %v", i, err)
		}
		sz := len(imgBytes)
		if i == 0 || sz < minSz {
			minSz = sz
		}
		if sz > maxSz {
			maxSz = sz
		}
		if sz < 30*1024 || sz > 350*1024 {
			t.Errorf("pool image %d size = %d bytes, want realistic 30KB-350KB range", i, sz)
		}
	}
	t.Logf("generated %d valid JPEGs: min=%d bytes, max=%d bytes", pool.Len(), minSz, maxSz)

	// Deterministic pick for the same URL
	a := pool.Pick("https://upload.wikimedia.org/wikipedia/commons/example.jpg")
	b := pool.Pick("https://upload.wikimedia.org/wikipedia/commons/example.jpg")
	if !bytes.Equal(a, b) {
		t.Fatal("Pick() was not deterministic for the same URL")
	}
}

func TestMockTransportRespectsContextCancel(t *testing.T) {
	tr := NewTransportWithConfig(Config{
		MinLatency: 5 * time.Second,
		MaxLatency: 5 * time.Second,
		Pool:       NewPool(2),
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://upload.wikimedia.org/a.jpg", nil)
	start := time.Now()
	_, err := tr.RoundTrip(req)
	if err == nil {
		t.Fatal("expected context canceled error, got nil")
	}
	if time.Since(start) > 500*time.Millisecond {
		t.Fatalf("RoundTrip did not abort quickly on canceled ctx (%v)", time.Since(start))
	}
}

func TestFallbackTransportCircuitBreakerLifecycle(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	var baseCalls atomic.Int32
	var baseStatus atomic.Int32
	baseStatus.Store(http.StatusTooManyRequests)

	var notified []time.Time
	fb := NewFallbackTransport(FallbackConfig{
		Base: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			baseCalls.Add(1)
			st := int(baseStatus.Load())
			if st == http.StatusOK {
				return makeResp(http.StatusOK, []byte("real-image-bytes")), nil
			}
			return makeResp(st, nil), nil
		}),
		MockConfig:         Config{DisableLatency: true, Pool: NewPool(2)},
		RateLimitThreshold: 3,
		FallbackDuration:   time.Minute,
		OnFallbackOpen: func(until time.Time) {
			notified = append(notified, until)
		},
		Now: func() time.Time { return now },
	})

	doReq := func(u string) (*http.Response, []byte) {
		req, _ := http.NewRequest(http.MethodGet, u, nil)
		resp, err := fb.RoundTrip(req)
		if err != nil {
			t.Fatalf("RoundTrip(%s) error: %v", u, err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp, b
	}

	// 1st and 2nd 429s: circuit stays CLOSED and returns 429
	for i := 1; i <= 2; i++ {
		resp, _ := doReq("https://upload.wikimedia.org/img1.jpg")
		if resp.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("attempt %d: status = %d, want 429", i, resp.StatusCode)
		}
		if fb.IsFallbackActive() {
			t.Fatalf("attempt %d: fallback opened prematurely", i)
		}
	}

	// 3rd consecutive 429: circuit OPENS for 1m, notifies siblings, and serves mock 200 immediately
	resp, body := doReq("https://upload.wikimedia.org/img1.jpg")
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Image-Source") != "mock" {
		t.Fatalf("3rd 429: got status=%d source=%q, want 200 mock", resp.StatusCode, resp.Header.Get("X-Image-Source"))
	}
	if _, err := jpeg.Decode(bytes.NewReader(body)); err != nil {
		t.Fatalf("mock body is not valid JPEG: %v", err)
	}
	if !fb.IsFallbackActive() {
		t.Fatal("expected fallback to be active after 3rd 429")
	}
	if len(notified) != 1 || !notified[0].Equal(now.Add(time.Minute)) {
		t.Fatalf("OnFallbackOpen calls = %v, want [now+1m]", notified)
	}

	// During the 1m window: requests hit mock without touching base
	callsBefore := baseCalls.Load()
	now = now.Add(30 * time.Second)
	resp, _ = doReq("https://upload.wikimedia.org/img2.jpg")
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Image-Source") != "mock" {
		t.Fatalf("during OPEN: got status=%d source=%q, want 200 mock", resp.StatusCode, resp.Header.Get("X-Image-Source"))
	}
	if baseCalls.Load() != callsBefore {
		t.Fatal("expected base transport not to be called while OPEN")
	}

	// After 1m: HALF-OPEN probe still gets 429 -> extends OPEN another 1m and serves mock
	now = now.Add(31 * time.Second)
	resp, _ = doReq("https://upload.wikimedia.org/img3.jpg")
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Image-Source") != "mock" {
		t.Fatalf("failed probe: got status=%d source=%q, want 200 mock", resp.StatusCode, resp.Header.Get("X-Image-Source"))
	}
	if baseCalls.Load() != callsBefore+1 {
		t.Fatalf("expected 1 probe call to base, got %d", baseCalls.Load()-callsBefore)
	}
	if len(notified) != 2 {
		t.Fatalf("expected 2nd OnFallbackOpen broadcast after failed probe, got %d", len(notified))
	}

	// After 2nd 1m window: upstream recovered (200) -> probe succeeds and closes circuit
	baseStatus.Store(http.StatusOK)
	now = now.Add(61 * time.Second)
	resp, body = doReq("https://upload.wikimedia.org/img4.jpg")
	if resp.StatusCode != http.StatusOK || string(body) != "real-image-bytes" {
		t.Fatalf("recovered probe: status=%d body=%q, want 200 real-image-bytes", resp.StatusCode, string(body))
	}
	if fb.IsFallbackActive() {
		t.Fatal("expected circuit to be CLOSED after successful probe")
	}
}

func TestFallbackTransportSlidingWindowAndSiblingNotice(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	// 1. Isolated 429s > 1m apart must NOT trip the circuit breaker
	fbIsolated := NewFallbackTransport(FallbackConfig{
		Base: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return makeResp(http.StatusTooManyRequests, nil), nil
		}),
		MockConfig:         Config{DisableLatency: true, Pool: NewPool(2)},
		RateLimitThreshold: 3,
		RateLimitWindow:    time.Minute,
		FallbackDuration:   time.Minute,
		Now:                func() time.Time { return now },
	})
	for i := 0; i < 4; i++ {
		req, _ := http.NewRequest(http.MethodGet, "https://upload.wikimedia.org/isolated.jpg", nil)
		resp, err := fbIsolated.RoundTrip(req)
		if err != nil {
			t.Fatalf("isolated step %d: %v", i, err)
		}
		_ = resp.Body.Close()
		if fbIsolated.IsFallbackActive() {
			t.Fatalf("isolated step %d: 429s >1m apart should not trip fallback", i)
		}
		now = now.Add(61 * time.Second)
	}

	// 2. Interleaved 429 -> 200 -> 429 -> 200 -> 429 within 60s MUST trip on the 3rd 429
	statuses := []int{429, 200, 429, 200, 429}
	var idx int
	fbSliding := NewFallbackTransport(FallbackConfig{
		Base: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			st := statuses[idx]
			idx++
			return makeResp(st, []byte("ok")), nil
		}),
		MockConfig:         Config{DisableLatency: true, Pool: NewPool(2)},
		RateLimitThreshold: 3,
		RateLimitWindow:    time.Minute,
		FallbackDuration:   time.Minute,
		Now:                func() time.Time { return now },
	})
	for i := range statuses {
		req, _ := http.NewRequest(http.MethodGet, "https://upload.wikimedia.org/x.jpg", nil)
		resp, err := fbSliding.RoundTrip(req)
		if err != nil {
			t.Fatalf("sliding step %d: %v", i, err)
		}
		_ = resp.Body.Close()
		if i < 4 && fbSliding.IsFallbackActive() {
			t.Fatalf("sliding step %d: fallback opened prematurely", i)
		}
		if i == 4 && (!fbSliding.IsFallbackActive() || resp.Header.Get("X-Image-Source") != "mock") {
			t.Fatalf("sliding step %d: expected fallback to trip on 3rd 429 within window", i)
		}
		now = now.Add(10 * time.Second)
	}

	// 3. Sibling broadcast opens fallback immediately
	fbIsolated.OpenFallbackUntil(now.Add(time.Minute))
	if !fbIsolated.IsFallbackActive() {
		t.Fatal("expected OpenFallbackUntil to activate fallback")
	}
}

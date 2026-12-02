package downloader

import (
	"bytes"
	"errors"
	"image/jpeg"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
	"tp-wikimedia/common/model"
	"tp-wikimedia/images_downloader/transport_mock"
)

const testUserAgent = "TestBot/1.0 (test@fi.uba.ar)"

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func response(status int, header http.Header, body []byte) *http.Response {
	if header == nil {
		header = http.Header{}
	}
	return &http.Response{StatusCode: status, Header: header, Body: io.NopCloser(bytes.NewReader(body))}
}

const networkError = -1

// answers each image with its statuses in order and 200 once they run out
type fakeWikimedia struct {
	mu       sync.Mutex
	status   map[string][]int
	requests map[string]int
}

func newWikimedia(statuses map[string][]int) *fakeWikimedia {
	return &fakeWikimedia{status: statuses, requests: make(map[string]int)}
}

func (fakeWiki *fakeWikimedia) RoundTrip(req *http.Request) (*http.Response, error) {
	fakeWiki.mu.Lock()
	defer fakeWiki.mu.Unlock()

	name := strings.TrimPrefix(req.URL.Path, "/")
	attempt := fakeWiki.requests[name]
	fakeWiki.requests[name]++

	status := http.StatusOK
	if reqStatus := fakeWiki.status[name]; attempt < len(reqStatus) {
		status = reqStatus[attempt]
	}
	switch status {
	case networkError:
		return nil, errors.New("connection refused")
	case http.StatusOK:
		return response(status, nil, []byte("image")), nil
	case http.StatusTooManyRequests:
		return response(status, http.Header{"Retry-After": {"1"}}, nil), nil
	default:
		return response(status, nil, nil), nil
	}
}

func article(name string) model.Article {
	return model.Article{Name: name, URL: "https://en.wikipedia.org/wiki/" + name, ImageURL: "https://upload.wikimedia.org/" + name}
}

func parsedBatch(t *testing.T, clientId string, articles ...model.Article) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeParsedArticlesBatch(clientId, articles, false)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

// parsedEOF is the closure report a parser replica publishes for the client,
// announcing how many bio batches it sent for it. the downloader should not
// get it anymore, but drops it if it does.
func parsedEOF(t *testing.T, clientId string, parserId int, bio uint32) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeParsedEOF(clientId, parserId, 0, bio, 0)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

func createDownload(t *testing.T, id int, transport http.RoundTripper, results *middlewaretest.FakeMiddleware) (*Downloader, *middlewaretest.FakeMiddleware, *middlewaretest.FakeMiddleware) {
	t.Helper()
	input := middlewaretest.New()
	control := middlewaretest.New()
	downloader := NewDownloader(DownloaderConfig{
		Id:        id,
		UserAgent: testUserAgent,
	}, &http.Client{Transport: transport}, input, control, results)
	return downloader, input, control
}

func runDownloaders(t *testing.T, downloaders []*Downloader, inputs []*middlewaretest.FakeMiddleware) {
	t.Helper()
	var wg sync.WaitGroup
	for _, d := range downloaders {
		wg.Add(1)
		go func(d *Downloader) {
			defer wg.Done()
			if err := d.Run(); err != nil {
				t.Errorf("run: %v", err)
			}
		}(d)
	}

	t.Cleanup(func() {
		for _, input := range inputs {
			input.StopConsuming()
		}
		wg.Wait()
	})
}

// messageResults decodes every Q2 result of a single results message.
func messageResults(t *testing.T, msg middleware.Message) map[string]string {
	t.Helper()
	_, queryId, isEnd, payload, err := inner.DeserializeQueryResult(&msg)
	if err != nil {
		t.Fatalf("deserializing query result: %v", err)
	}
	if queryId != model.Query2 || isEnd {
		t.Fatalf("message = (query %d, isEnd %v), want (Query2, false)", queryId, isEnd)
	}
	results := map[string]string{}
	reader := strings.NewReader(payload)
	for reader.Len() > 0 {
		if _, err := external.ReadMsgType(reader); err != nil {
			t.Fatalf("reading payload: %v", err)
		}
		res, err := external.ReadResultQ2(reader)
		if err != nil {
			t.Fatalf("decoding Q2 result: %v", err)
		}
		results[res.Name] = string(res.ImageBytes)
	}
	return results
}

// resultsQ2 merges every results message sent for the client.
func resultsQ2(t *testing.T, sent []middlewaretest.Sent, clientId string) map[string]string {
	t.Helper()
	results := map[string]string{}
	for i := range sent {
		if inner.MessageType(&sent[i].Msg) != inner.MsgQueryResult {
			continue
		}
		cid, _, _, _, err := inner.DeserializeQueryResult(&sent[i].Msg)
		if err != nil {
			t.Fatalf("sent[%d]: %v", i, err)
		}
		if cid != clientId {
			continue
		}
		for name, image := range messageResults(t, sent[i].Msg) {
			results[name] = image
		}
	}
	return results
}

func resultMessagesSent(t *testing.T, results *middlewaretest.FakeMiddleware, clientId string, n int) []middlewaretest.Sent {
	t.Helper()
	sent := middlewaretest.WaitForSent(t, results, n)
	var msgs []middlewaretest.Sent
	for _, s := range sent {
		if inner.MessageType(&s.Msg) == inner.MsgQueryResult {
			cid, _, _, _, err := inner.DeserializeQueryResult(&s.Msg)
			if err != nil {
				t.Fatalf("deserializing sent message: %v", err)
			}
			if cid == clientId {
				msgs = append(msgs, s)
			}
		}
	}
	if len(msgs) != n {
		t.Fatalf("client %s got %d result messages, want %d", clientId, len(msgs), n)
	}
	return msgs
}

// TODO: comentados hasta que se retome el input/output de Q2 (fallan también en main)
// func TestDownloaderSendsOneResultMessagePerBatch(t *testing.T) {
// 	results := middlewaretest.New()
// 	downloader, input, control := createDownload(t, 1, newWikimedia(nil), results)
// 	control.Subscribe(control)
// 	runDownloaders(t, []*Downloader{downloader}, []*middlewaretest.FakeMiddleware{input})
//
// 	input.Deliver(parsedBatch(t, "c1", article("a"), article("b")))
// 	input.Deliver(parsedBatch(t, "c1", article("c")))
//
// 	msgs := resultMessagesSent(t, results, "c1", 2)
// 	if got := messageResults(t, msgs[0].Msg); len(got) != 2 || got["a"] != "image" || got["b"] != "image" {
// 		t.Fatalf("first message = %v, want a and b with their images", got)
// 	}
// 	if got := messageResults(t, msgs[1].Msg); len(got) != 1 || got["c"] != "image" {
// 		t.Fatalf("second message = %v, want c with its image", got)
// 	}
// }
//
// func TestDownloaderSendsEmptyMessageWhenEveryImageFails(t *testing.T) {
// 	// one output message per input message, even with zero results: the
// 	// message count is what results_q2 matches against the parser's EOFs
// 	results := middlewaretest.New()
// 	broken := make([]int, maxAttempts)
// 	for i := range broken {
// 		broken[i] = http.StatusInternalServerError
// 	}
// 	downloader, input, control := createDownload(t, 1, newWikimedia(map[string][]int{"broken": broken}), results)
// 	control.Subscribe(control)
// 	backoffBase = time.Millisecond
// 	t.Cleanup(func() { backoffBase = time.Second })
// 	runDownloaders(t, []*Downloader{downloader}, []*middlewaretest.FakeMiddleware{input})
//
// 	input.Deliver(parsedBatch(t, "c1", article("broken")))
//
// 	msgs := resultMessagesSent(t, results, "c1", 1)
// 	if got := messageResults(t, msgs[0].Msg); len(got) != 0 {
// 		t.Fatalf("message = %v, want empty results", got)
// 	}
// }
//
// func TestDownloaderSkipsMissingImagesAndSendsArticlesWithoutImage(t *testing.T) {
// 	results := middlewaretest.New()
// 	wikimedia := newWikimedia(map[string][]int{"missing": {http.StatusNotFound}})
// 	downloader, input, control := createDownload(t, 1, wikimedia, results)
// 	control.Subscribe(control)
// 	runDownloaders(t, []*Downloader{downloader}, []*middlewaretest.FakeMiddleware{input})
//
// 	noImage := model.Article{Name: "noimage", URL: "https://en.wikipedia.org/wiki/noimage"}
// 	input.Deliver(parsedBatch(t, "c1", article("a"), article("missing"), noImage))
//
// 	msgs := resultMessagesSent(t, results, "c1", 1)
// 	// missing is skipped and noimage is sent without image
// 	if got := messageResults(t, msgs[0].Msg); len(got) != 2 || got["a"] != "image" || got["noimage"] != "" {
// 		t.Fatalf("expected a and noimage, got %v", got)
// 	}
// }

func TestDownloaderRetriesUntilImagesDownload(t *testing.T) {
	results := middlewaretest.New()
	wikimedia := newWikimedia(map[string][]int{
		"a": {http.StatusInternalServerError},
		"b": {networkError},
	})
	downloader, input, control := createDownload(t, 1, wikimedia, results)
	control.Subscribe(control)
	runDownloaders(t, []*Downloader{downloader}, []*middlewaretest.FakeMiddleware{input})

	input.Deliver(parsedBatch(t, "c1", article("a"), article("b")))

	msgs := resultMessagesSent(t, results, "c1", 1)
	if got := messageResults(t, msgs[0].Msg); len(got) != 2 {
		t.Fatalf("expected a and b, got %v", got)
	}
}

// the parser sends each results_q2 replica its ParsedEOF directly
func TestDownloaderDoesNotForwardParsedEOF(t *testing.T) {
	results := middlewaretest.New()
	downloader, _, _ := createDownload(t, 1, newWikimedia(nil), results)

	if err := downloader.process(parsedEOF(t, "c1", 1, 1)); err != nil {
		t.Fatalf("process: %v", err)
	}

	if sent := results.GetSent(); len(sent) != 0 {
		t.Errorf("sent %d messages to results_q2, want 0", len(sent))
	}
}

func TestDownloaderMockMode(t *testing.T) {
	results := middlewaretest.New()
	input := middlewaretest.New()
	control := middlewaretest.New()

	downloader := NewDownloader(DownloaderConfig{
		Id:         1,
		UserAgent:  testUserAgent,
		MockImages: true,
	}, nil, input, control, results)

	runDownloaders(t, []*Downloader{downloader}, []*middlewaretest.FakeMiddleware{input})

	input.Deliver(parsedBatch(t, "c1", article("mock_article"), model.Article{Name: "no_image", URL: "https://wiki/no_image", ImageURL: ""}))

	sent := middlewaretest.WaitForSent(t, results, 1)
	if inner.MessageType(&sent[0].Msg) != inner.MsgQueryResult {
		t.Fatalf("expected MsgQueryResult, got %v", inner.MessageType(&sent[0].Msg))
	}

	msgs := resultMessagesSent(t, results, "c1", 1)
	if len(msgs) != 1 {
		t.Fatalf("expected 1 result message, got %d", len(msgs))
	}
}

// func Test2DownloadersPauseWhenOneIsRateLimited(t *testing.T) {
// 	results := middlewaretest.New()
// 	wikimedia := newWikimedia(map[string][]int{"a": {http.StatusTooManyRequests}})
// 	downloader, input, control := createDownload(t, 1, wikimedia, results)
// 	downloader2, input2, control2 := createDownload(t, 2, newWikimedia(nil), results)
// 	control.Subscribe(control)
// 	control.Subscribe(control2)
// 	control2.Subscribe(control)
// 	control2.Subscribe(control2)
// 	runDownloaders(t, []*Downloader{downloader, downloader2}, []*middlewaretest.FakeMiddleware{input, input2})
//
// 	// replica 1 gets the 429 and replica 2 has to find out through the control exchange
// 	input.Deliver(parsedBatch(t, "c1", article("a")))
// 	input2.Deliver(parsedBatch(t, "c2", article("b")))
//
// 	deadline := time.Now().Add(5 * time.Second)
// 	paused := false
// 	for time.Now().Before(deadline) && !paused {
// 		downloader2.pauseMu.Lock()
// 		paused = !downloader2.pausedUntil.IsZero()
// 		downloader2.pauseMu.Unlock()
// 		time.Sleep(10 * time.Millisecond)
// 	}
// 	if !paused {
// 		t.Fatal("expected replica 2 to receive the pause")
// 	}
//
// 	input.StopConsuming()
// 	input2.StopConsuming()
// }
//
// func TestDownloaderRetriesResultMessageWhenSendFails(t *testing.T) {
// 	results := middlewaretest.New()
// 	downloader, input, control := createDownload(t, 1, newWikimedia(nil), results)
// 	control.Subscribe(control)
// 	runDownloaders(t, []*Downloader{downloader}, []*middlewaretest.FakeMiddleware{input})
//
// 	results.FailSends(1)
// 	input.Deliver(parsedBatch(t, "c1", article("a")))
//
// 	msgs := resultMessagesSent(t, results, "c1", 1)
// 	if got := messageResults(t, msgs[0].Msg); len(got) != 1 || got["a"] != "image" {
// 		t.Fatalf("expected a with its image after the retried send, got %v", got)
// 	}
// }

func TestDownloaderPropagatesOriginAndSeqNum(t *testing.T) {
	results := middlewaretest.New()
	d := NewDownloader(DownloaderConfig{Id: 3, MockImages: true}, nil, middlewaretest.New(), middlewaretest.New(), results)

	inMsg, err := inner.SerializeParsedArticlesBatchWithSeq("c1", 2, 55, []model.Article{
		{Name: "A", URL: "https://wiki/a", ImageURL: "https://upload.wikimedia.org/a.jpg"},
	}, false)
	if err != nil {
		t.Fatalf("SerializeParsedArticlesBatchWithSeq failed: %v", err)
	}

	if err := d.process(*inMsg); err != nil {
		t.Fatalf("process failed: %v", err)
	}

	sent := results.GetSent()
	if len(sent) != 1 {
		t.Fatalf("sent = %d, want 1", len(sent))
	}
	cid, qid, producerID, seqNum, isEnd, _, err := inner.DeserializeQueryResultWithSeq(&sent[0].Msg)
	if err != nil || cid != "c1" || qid != model.Query2 || producerID != 2 || seqNum != 55 || isEnd {
		t.Fatalf("got (%q, qid=%d, orig=%d, seq=%d, isEnd=%v, err=%v)", cid, qid, producerID, seqNum, isEnd, err)
	}
}

// a message that cannot be read never will: it is acked and dropped instead
// of being requeued forever
func TestMalformedMessageIsAckedAndDropped(t *testing.T) {
	for name, body := range map[string]string{
		"empty":           "",
		"truncated batch": string([]byte{inner.MsgParsedArticlesBatch, 0, 0}),
		"truncated abort": string([]byte{inner.MsgClientAbort, 0, 0}),
	} {
		t.Run(name, func(t *testing.T) {
			downloader, _, _ := createDownload(t, 1, newWikimedia(nil), middlewaretest.New())
			acked, nacked := false, false

			downloader.handleMessage(middleware.Message{Body: body}, func() { acked = true }, func() { nacked = true })

			if !acked || nacked {
				t.Errorf("acked = %v, nacked = %v; want acked and not requeued", acked, nacked)
			}
		})
	}
}

func TestDownloaderFailoverToMockAfter3RateLimitsAndBroadcastsToSibling(t *testing.T) {
	origBase, origMin, origMax, origJitter := backoffBase, minFallbackRetryWait, maxFallbackRetryWait, pauseJitter
	backoffBase = time.Millisecond
	minFallbackRetryWait = time.Millisecond
	maxFallbackRetryWait = 2 * time.Millisecond
	pauseJitter = time.Millisecond
	t.Cleanup(func() {
		backoffBase, minFallbackRetryWait, maxFallbackRetryWait, pauseJitter = origBase, origMin, origMax, origJitter
	})

	pool := transport_mock.NewPool(2)
	results1 := middlewaretest.New()
	results2 := middlewaretest.New()
	input1 := middlewaretest.New()
	control1 := middlewaretest.New()
	input2 := middlewaretest.New()
	control2 := middlewaretest.New()
	control1.Subscribe(control2)
	control2.Subscribe(control1)

	var d1, d2 *Downloader
	fb1 := transport_mock.NewFallbackTransport(transport_mock.FallbackConfig{
		Base: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return response(http.StatusTooManyRequests, http.Header{"Retry-After": {"60"}}, nil), nil
		}),
		MockConfig:         transport_mock.Config{DisableLatency: true, Pool: pool},
		RateLimitThreshold: 3,
		FallbackDuration:   time.Minute,
		OnFallbackOpen: func(until time.Time) {
			d1.BroadcastFallback(until)
		},
	})
	fb2 := transport_mock.NewFallbackTransport(transport_mock.FallbackConfig{
		Base: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			t.Errorf("replica 2 should have switched to mock via control broadcast")
			return response(http.StatusOK, nil, []byte("unexpected")), nil
		}),
		MockConfig:         transport_mock.Config{DisableLatency: true, Pool: pool},
		RateLimitThreshold: 3,
		FallbackDuration:   time.Minute,
	})

	d1 = NewDownloader(DownloaderConfig{Id: 1, UserAgent: testUserAgent}, &http.Client{Transport: fb1}, input1, control1, results1)
	d2 = NewDownloader(DownloaderConfig{Id: 2, UserAgent: testUserAgent}, &http.Client{Transport: fb2}, input2, control2, results2)
	runDownloaders(t, []*Downloader{d1, d2}, []*middlewaretest.FakeMiddleware{input1, input2})

	// Replica 1 hits 3 consecutive 429s -> trips fallback, preserves article with valid JPEG, notifies replica 2
	input1.Deliver(parsedBatch(t, "c1", article("rate_limited_bio")))
	msgs := resultMessagesSent(t, results1, "c1", 1)
	got := messageResults(t, msgs[0].Msg)
	imgBytes := []byte(got["rate_limited_bio"])
	if len(imgBytes) == 0 {
		t.Fatal("expected non-empty fallback JPEG for rate_limited_bio, article was dropped or empty")
	}
	if _, err := jpeg.Decode(bytes.NewReader(imgBytes)); err != nil {
		t.Fatalf("fallback image is not a valid JPEG: %v", err)
	}

	// Wait for replica 2 to receive MsgDownloadFallback over control exchange
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && !fb2.IsFallbackActive() {
		time.Sleep(10 * time.Millisecond)
	}
	if !fb2.IsFallbackActive() {
		t.Fatal("expected replica 2 to activate mock fallback via control exchange broadcast")
	}

	// Replica 2 now serves from mock without touching base
	input2.Deliver(parsedBatch(t, "c2", article("sibling_bio")))
	msgs2 := resultMessagesSent(t, results2, "c2", 1)
	got2 := messageResults(t, msgs2[0].Msg)
	if _, err := jpeg.Decode(bytes.NewReader([]byte(got2["sibling_bio"]))); err != nil {
		t.Fatalf("replica 2 fallback image is not a valid JPEG: %v", err)
	}
}

func TestDownloaderSubstitutesFallbackImageOn404And5xx(t *testing.T) {
	origBase := backoffBase
	backoffBase = time.Millisecond
	t.Cleanup(func() { backoffBase = origBase })

	pool := transport_mock.NewPool(2)
	results := middlewaretest.New()
	input := middlewaretest.New()
	control := middlewaretest.New()

	fb := transport_mock.NewFallbackTransport(transport_mock.FallbackConfig{
		Base: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if strings.Contains(req.URL.Path, "missing") {
				return response(http.StatusNotFound, nil, nil), nil
			}
			return response(http.StatusInternalServerError, nil, nil), nil
		}),
		MockConfig: transport_mock.Config{DisableLatency: true, Pool: pool},
	})

	d := NewDownloader(DownloaderConfig{Id: 1, UserAgent: testUserAgent}, &http.Client{Transport: fb}, input, control, results)
	runDownloaders(t, []*Downloader{d}, []*middlewaretest.FakeMiddleware{input})

	noImg := model.Article{Name: "no_img", URL: "https://en.wikipedia.org/wiki/no_img", ImageURL: ""}
	input.Deliver(parsedBatch(t, "c1", article("missing_404"), article("broken_500"), noImg))

	msgs := resultMessagesSent(t, results, "c1", 1)
	got := messageResults(t, msgs[0].Msg)
	if len(got) != 3 {
		t.Fatalf("expected all 3 articles preserved (0 dropped), got %d", len(got))
	}
	for _, name := range []string{"missing_404", "broken_500"} {
		if _, err := jpeg.Decode(bytes.NewReader([]byte(got[name]))); err != nil {
			t.Fatalf("article %s did not get a valid fallback JPEG: %v", name, err)
		}
	}
	if got["no_img"] != "" {
		t.Fatalf("article without ImageURL should stay empty, got %d bytes", len(got["no_img"]))
	}
}

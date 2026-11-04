package downloader

import (
	"bytes"
	"errors"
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

func article(name string) inner.ImageDownloadItem {
	return inner.ImageDownloadItem{Name: name, URL: "https://en.wikipedia.org/wiki/" + name, ImageURL: "https://upload.wikimedia.org/" + name}
}

func imagesBatch(t *testing.T, clientId string, items ...inner.ImageDownloadItem) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeImageDownloadBatch(clientId, 1, items, false, 0)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

func imagesEOF(t *testing.T, clientId string, origin int, expected uint32) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeImageDownloadBatch(clientId, origin, nil, true, expected)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

func createDownload(t *testing.T, id int, filterBioAmount int, transport http.RoundTripper, results *middlewaretest.FakeMiddleware) (*Downloader, *middlewaretest.FakeMiddleware, *middlewaretest.FakeMiddleware) {
	t.Helper()
	input := middlewaretest.New()
	control := middlewaretest.New()
	downloader := NewDownloader(DownloaderConfig{
		Id:              id,
		UserAgent:       testUserAgent,
		FilterBioAmount: filterBioAmount,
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

// keys of every end of Q2 sent
func endsQ2(t *testing.T, sent []middlewaretest.Sent) []string {
	t.Helper()
	var keys []string
	for i := range sent {
		_, queryId, isEnd, _, err := inner.DeserializeQueryResult(&sent[i].Msg)
		if err != nil {
			t.Fatalf("sent[%d]: %v", i, err)
		}
		if isEnd && queryId == model.Query2 {
			keys = append(keys, sent[i].Key)
		}
	}
	return keys
}

func isFinished(d *Downloader, clientId string) bool {
	return d.tracker.IsFinished(clientId)
}

func waitForFinished(t *testing.T, d *Downloader, clientId string) {
	t.Helper()
	timeout := time.Now().Add(5 * time.Second)
	for !isFinished(d, clientId) {
		if time.Now().After(timeout) {
			t.Fatalf("timeout waiting for client %s to finish", clientId)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// name -> image of every Q2 result sent with the given key
func resultsQ2(t *testing.T, sent []middlewaretest.Sent, key string) map[string]string {
	t.Helper()
	results := map[string]string{}
	for i := range sent {
		if sent[i].Key != key {
			continue
		}
		_, _, _, payload, err := inner.DeserializeQueryResult(&sent[i].Msg)
		if err != nil {
			t.Fatalf("sent[%d]: %v", i, err)
		}
		reader := strings.NewReader(payload)
		for reader.Len() > 0 {
			if _, err := external.ReadMsgType(reader); err != nil {
				t.Fatalf("sent[%d]: %v", i, err)
			}
			res, err := external.ReadResultQ2(reader)
			if err != nil {
				t.Fatalf("sent[%d]: %v", i, err)
			}
			results[res.Name] = string(res.ImageBytes)
		}
	}
	return results
}

func TestDownloaderSendsImagesAndFinishes(t *testing.T) {
	results := middlewaretest.New()
	downloader, input, control := createDownload(t, 1, 1, newWikimedia(nil), results)
	control.Subscribe(control)
	runDownloaders(t, []*Downloader{downloader}, []*middlewaretest.FakeMiddleware{input})

	input.Deliver(imagesBatch(t, "c1", article("a"), article("b")))
	input.Deliver(imagesBatch(t, "c1", article("c")))
	input.Deliver(imagesEOF(t, "c1", 1, 2))

	waitForFinished(t, downloader, "c1")
	if got := resultsQ2(t, results.GetSent(), "c1"); len(got) != 3 || got["a"] != "image" {
		t.Fatalf("expected a, b and c with their images, got %v", got)
	}
}

func TestDownloaderSkipsMissingImagesAndSendsArticlesWithoutImage(t *testing.T) {
	results := middlewaretest.New()
	wikimedia := newWikimedia(map[string][]int{"missing": {http.StatusNotFound}})
	downloader, input, control := createDownload(t, 1, 1, wikimedia, results)
	control.Subscribe(control)
	runDownloaders(t, []*Downloader{downloader}, []*middlewaretest.FakeMiddleware{input})

	noImage := inner.ImageDownloadItem{Name: "noimage", URL: "https://en.wikipedia.org/wiki/noimage"}
	input.Deliver(imagesBatch(t, "c1", article("a"), article("missing"), noImage))
	input.Deliver(imagesEOF(t, "c1", 1, 1))

	// missing is skipped and noimage is sent without image
	waitForFinished(t, downloader, "c1")
	if got := resultsQ2(t, results.GetSent(), "c1"); len(got) != 2 || got["noimage"] != "" {
		t.Fatalf("expected a and noimage, got %v", got)
	}
}

func TestDownloaderRetriesUntilImagesDownload(t *testing.T) {
	results := middlewaretest.New()
	wikimedia := newWikimedia(map[string][]int{
		"a": {http.StatusInternalServerError},
		"b": {networkError},
	})
	downloader, input, control := createDownload(t, 1, 1, wikimedia, results)
	control.Subscribe(control)
	runDownloaders(t, []*Downloader{downloader}, []*middlewaretest.FakeMiddleware{input})

	input.Deliver(imagesBatch(t, "c1", article("a"), article("b")))
	input.Deliver(imagesEOF(t, "c1", 1, 1))

	waitForFinished(t, downloader, "c1")
	if got := resultsQ2(t, results.GetSent(), "c1"); len(got) != 2 {
		t.Fatalf("expected a and b, got %v", got)
	}
}

func TestDownloaderSkipsArticleWhenRetriesRunOut(t *testing.T) {
	backoffBase = time.Millisecond
	t.Cleanup(func() { backoffBase = time.Second })

	results := middlewaretest.New()
	broken := make([]int, maxAttempts)
	for i := range broken {
		broken[i] = http.StatusInternalServerError
	}
	wikimedia := newWikimedia(map[string][]int{"broken": broken})
	downloader, input, control := createDownload(t, 1, 1, wikimedia, results)
	control.Subscribe(control)
	runDownloaders(t, []*Downloader{downloader}, []*middlewaretest.FakeMiddleware{input})

	input.Deliver(imagesBatch(t, "c1", article("a"), article("broken"), article("b")))
	input.Deliver(imagesEOF(t, "c1", 1, 1))

	// broken is skipped and the batch is not requeued
	waitForFinished(t, downloader, "c1")
	if got := resultsQ2(t, results.GetSent(), "c1"); len(got) != 2 || got["a"] != "image" || got["b"] != "image" {
		t.Fatalf("expected a and b, got %v", got)
	}
}

func TestDownloaderDoesNotFinishUntilAllBatchesArrive(t *testing.T) {
	results := middlewaretest.New()
	downloader, input, control := createDownload(t, 1, 2, newWikimedia(nil), results)
	control.Subscribe(control)
	runDownloaders(t, []*Downloader{downloader}, []*middlewaretest.FakeMiddleware{input})

	// both filter bio sent their EOF but one of the 2 batches is still missing
	input.Deliver(imagesBatch(t, "c1", article("a")))
	input.Deliver(imagesEOF(t, "c1", 1, 1))
	input.Deliver(imagesEOF(t, "c1", 2, 1))

	middlewaretest.WaitForSent(t, control, 2)
	if isFinished(downloader, "c1") {
		t.Fatal("expected the client not to finish before the missing batch arrives")
	}

	input.Deliver(imagesBatch(t, "c1", article("b")))
	waitForFinished(t, downloader, "c1")
}

func Test2DownloadersFinishWhenBatchAndEOFGoToDifferentReplicas(t *testing.T) {
	results := middlewaretest.New()
	downloader, input, control := createDownload(t, 1, 1, newWikimedia(nil), results)
	downloader2, input2, control2 := createDownload(t, 2, 1, newWikimedia(nil), results)
	control.Subscribe(control)
	control.Subscribe(control2)
	control2.Subscribe(control)
	control2.Subscribe(control2)
	runDownloaders(t, []*Downloader{downloader, downloader2}, []*middlewaretest.FakeMiddleware{input, input2})

	input.Deliver(imagesBatch(t, "c1", article("a")))
	input.Deliver(imagesBatch(t, "c1", article("b")))
	input2.Deliver(imagesEOF(t, "c1", 1, 2))

	waitForFinished(t, downloader, "c1")
	waitForFinished(t, downloader2, "c1")
}

func Test2DownloadersWithEOFsOf2FilterBioSplitBetweenReplicas(t *testing.T) {
	results := middlewaretest.New()
	downloader, input, control := createDownload(t, 1, 2, newWikimedia(nil), results)
	downloader2, input2, control2 := createDownload(t, 2, 2, newWikimedia(nil), results)
	control.Subscribe(control)
	control.Subscribe(control2)
	control2.Subscribe(control)
	control2.Subscribe(control2)
	runDownloaders(t, []*Downloader{downloader, downloader2}, []*middlewaretest.FakeMiddleware{input, input2})

	// filter bio 1 sent 2 batches and filter bio 2 sent 1, spread across both replicas
	input.Deliver(imagesBatch(t, "c1", article("a")))
	input2.Deliver(imagesBatch(t, "c1", article("b")))
	input.Deliver(imagesEOF(t, "c1", 1, 2))
	input2.Deliver(imagesEOF(t, "c1", 2, 1))
	input2.Deliver(imagesBatch(t, "c1", article("c")))

	waitForFinished(t, downloader, "c1")
	waitForFinished(t, downloader2, "c1")
	if got := resultsQ2(t, results.GetSent(), "c1"); len(got) != 3 {
		t.Fatalf("expected a, b and c, got %v", got)
	}
}

func Test2DownloadersWith2ClientsAndEOFsOf2FilterBioSplitBetweenReplicas(t *testing.T) {
	results := middlewaretest.New()
	downloader, input, control := createDownload(t, 1, 2, newWikimedia(nil), results)
	downloader2, input2, control2 := createDownload(t, 2, 2, newWikimedia(nil), results)
	control.Subscribe(control)
	control.Subscribe(control2)
	control2.Subscribe(control)
	control2.Subscribe(control2)
	runDownloaders(t, []*Downloader{downloader, downloader2}, []*middlewaretest.FakeMiddleware{input, input2})

	input.Deliver(imagesBatch(t, "c1", article("a")))
	input2.Deliver(imagesBatch(t, "c2", article("x")))
	input2.Deliver(imagesBatch(t, "c1", article("b")))
	input.Deliver(imagesEOF(t, "c1", 1, 2))
	input.Deliver(imagesEOF(t, "c2", 1, 1))
	input2.Deliver(imagesEOF(t, "c1", 2, 1))
	input.Deliver(imagesBatch(t, "c2", article("y")))
	input2.Deliver(imagesEOF(t, "c2", 2, 2))
	input2.Deliver(imagesBatch(t, "c1", article("c")))
	input2.Deliver(imagesBatch(t, "c2", article("z")))

	for _, clientId := range []string{"c1", "c2"} {
		waitForFinished(t, downloader, clientId)
		waitForFinished(t, downloader2, clientId)
	}
	if got := resultsQ2(t, results.GetSent(), "c1"); len(got) != 3 || got["a"] == "" || got["b"] == "" || got["c"] == "" {
		t.Fatalf("expected a, b and c for c1, got %v", got)
	}
	if got := resultsQ2(t, results.GetSent(), "c2"); len(got) != 3 || got["x"] == "" || got["y"] == "" || got["z"] == "" {
		t.Fatalf("expected x, y and z for c2, got %v", got)
	}
}

func Test2DownloadersPauseWhenOneIsRateLimited(t *testing.T) {
	results := middlewaretest.New()
	wikimedia := newWikimedia(map[string][]int{"a": {http.StatusTooManyRequests}})
	downloader, input, control := createDownload(t, 1, 1, wikimedia, results)
	downloader2, input2, control2 := createDownload(t, 2, 1, newWikimedia(nil), results)
	control.Subscribe(control)
	control.Subscribe(control2)
	control2.Subscribe(control)
	control2.Subscribe(control2)
	runDownloaders(t, []*Downloader{downloader, downloader2}, []*middlewaretest.FakeMiddleware{input, input2})

	// replica 1 gets the 429 and replica 2 has to find out through the control exchange
	input.Deliver(imagesBatch(t, "c1", article("a")))
	input2.Deliver(imagesBatch(t, "c1", article("b")))
	input2.Deliver(imagesEOF(t, "c1", 1, 2))

	waitForFinished(t, downloader, "c1")
	waitForFinished(t, downloader2, "c1")

	downloader2.pauseMu.Lock()
	paused := !downloader2.pausedUntil.IsZero()
	downloader2.pauseMu.Unlock()
	if !paused {
		t.Fatal("expected replica 2 to receive the pause")
	}
	if got := resultsQ2(t, results.GetSent(), "c1"); len(got) != 2 {
		t.Fatalf("expected a and b, got %v", got)
	}
}

func Test2DownloadersSendOnlyOneEnd(t *testing.T) {
	results := middlewaretest.New()
	downloader, input, control := createDownload(t, 1, 1, newWikimedia(nil), results)
	downloader2, input2, control2 := createDownload(t, 2, 1, newWikimedia(nil), results)
	control.Subscribe(control)
	control.Subscribe(control2)
	control2.Subscribe(control)
	control2.Subscribe(control2)
	runDownloaders(t, []*Downloader{downloader, downloader2}, []*middlewaretest.FakeMiddleware{input, input2})

	input.Deliver(imagesBatch(t, "g1:c1", article("a")))
	input2.Deliver(imagesEOF(t, "g1:c1", 1, 1))

	waitForFinished(t, downloader, "g1:c1")
	waitForFinished(t, downloader2, "g1:c1")

	ends := endsQ2(t, results.GetSent())
	if len(ends) != 1 || ends[0] != "g1" {
		t.Errorf("expected one end of Q2 to g1, got %v", ends)
	}
}

func TestDownloaderRetriesEndWhenSendFails(t *testing.T) {
	results := middlewaretest.New()
	downloader, input, control := createDownload(t, 1, 1, newWikimedia(nil), results)
	control.Subscribe(control)
	runDownloaders(t, []*Downloader{downloader}, []*middlewaretest.FakeMiddleware{input})

	// a client without articles, so the only send to results is the end
	results.FailSends(1)
	input.Deliver(imagesEOF(t, "g1:c1", 1, 0))

	waitForFinished(t, downloader, "g1:c1")

	ends := endsQ2(t, results.GetSent())
	if len(ends) != 1 {
		t.Errorf("expected the end of Q2 to be sent after the failure, got %v", ends)
	}
}

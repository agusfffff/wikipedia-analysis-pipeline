package transport_mock

import (
	"bytes"
	"image"
	"image/png"
	"io"
	"net/http"
	"time"
)

const latency = 50 * time.Millisecond

// 1x1 png
var fakeImage = func() []byte {
	var buf bytes.Buffer
	png.Encode(&buf, image.NewRGBA(image.Rect(0, 0, 1, 1)))
	return buf.Bytes()
}()

// replace the http.Client transport so no request reaches wikimedia
type transport struct{}

func NewTransport() http.RoundTripper {
	return &transport{}
}

func (t *transport) RoundTrip(req *http.Request) (*http.Response, error) {
	time.Sleep(latency)
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": {"image/png"}},
		Body:       io.NopCloser(bytes.NewReader(fakeImage)),
		Request:    req,
	}, nil
}

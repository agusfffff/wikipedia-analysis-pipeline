package downloader

import (
	"errors"
	"net/http"
	"testing"
	"time"
)

// real Wikimedia API test disabled by default
const runRealWikimediaTests = false

const (
	realImageURL    = "https://upload.wikimedia.org/wikipedia/commons/a/a9/Example.jpg"
	missingImageURL = "https://upload.wikimedia.org/wikipedia/commons/0/00/Archivo_que_no_existe_tp.jpg"
)

func realDownloader(t *testing.T) *Downloader {
	t.Helper()
	if !runRealWikimediaTests {
		t.Skip("runRealWikimediaTests is false")
	}
	return NewDownloader(DownloaderConfig{UserAgent: testUserAgent}, &http.Client{Timeout: 30 * time.Second}, nil, nil, nil)
}

func TestRealWikimediaDownloadsImage(t *testing.T) {
	downloader := realDownloader(t)

	image, err := downloader.download(realImageURL)
	if err != nil {
		t.Fatalf("download: %v", err)
	}
	if contentType := http.DetectContentType(image); contentType != "image/jpeg" {
		t.Fatalf("expected a jpeg, got %s (%d bytes)", contentType, len(image))
	}
}

func TestRealWikimediaMissingImageIsNotFound(t *testing.T) {
	downloader := realDownloader(t)

	if _, err := downloader.download(missingImageURL); !errors.Is(err, errImageNotFound) {
		t.Fatalf("expected errImageNotFound, got %v", err)
	}
}

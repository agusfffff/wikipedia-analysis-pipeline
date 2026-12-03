package batchlog

import (
	"slices"
	"testing"
)

// 2 upstreams: complete once each one sent its batch
func TestOnePerUpstreamCompleteWithTheBatchOfEveryUpstream(t *testing.T) {
	log, err := OpenOnePerUpstream(t.TempDir(), 2, noApply)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()

	res, _ := log.Batch(client, 1, []byte("a"))
	if res.Complete {
		t.Error("Complete without the batch of upstream 2")
	}

	res, _ = log.Batch(client, 2, []byte("b"))
	if !res.Complete {
		t.Error("not Complete with the batch of both upstreams")
	}
	if !log.Complete(client) {
		t.Error("Complete(client) = false with the batch of both upstreams")
	}
}

// an upstream that died after sending its batch sends it again: it does not count twice
func TestOnePerUpstreamRepeatedBatchDoesNotComplete(t *testing.T) {
	log, err := OpenOnePerUpstream(t.TempDir(), 2, noApply)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()

	log.Batch(client, 1, []byte("a"))
	res, _ := log.Batch(client, 1, []byte("a"))

	if !res.Duplicate || res.Complete {
		t.Errorf("repeated Batch(1) = %+v, want Duplicate and not Complete", res)
	}
}

// after a restart the batches are replayed and still count
func TestOnePerUpstreamReopenKeepsTheBatches(t *testing.T) {
	dir := t.TempDir()
	log, err := OpenOnePerUpstream(dir, 2, noApply)
	if err != nil {
		t.Fatal(err)
	}
	log.Batch(client, 1, []byte("a"))
	log.Close()

	var replayed []string
	log, err = OpenOnePerUpstream(dir, 2, func(client string, effect []byte) {
		replayed = append(replayed, string(effect))
	})
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	res, _ := log.Batch(client, 2, []byte("b"))

	if !slices.Equal(replayed, []string{"a"}) {
		t.Errorf("replayed %v, want [a]", replayed)
	}
	if !res.Complete {
		t.Error("not Complete after the reopen with the batch of both upstreams")
	}
}

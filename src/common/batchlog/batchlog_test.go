package batchlog

import (
	"errors"
	"slices"
	"testing"
)

const client = "gateway_1:client_1"

// for tests that dont look at what Open replays
func noApply(client string, effect []byte) {}

func TestRepeatedBatchIsDuplicate(t *testing.T) {
	log, err := Open(t.TempDir(), 1, 1, noApply)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()

	log.Batch(client, 1, []byte("a"))
	res, _ := log.Batch(client, 1, []byte("a"))

	if !res.Duplicate {
		t.Error("second Batch(1) is not Duplicate")
	}
}

// 2 parsers: complete only with the sent count of both and every batch
func TestCompleteWithEverySentCountAndEveryBatch(t *testing.T) {
	log, err := Open(t.TempDir(), 2, 1, noApply)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()

	log.SentCount(client, "parser_1", 1)
	log.Batch(client, 1, []byte("a"))
	res, _ := log.Batch(client, 2, []byte("b"))
	if res.Complete {
		t.Error("Complete without the sent count of parser_2")
	}

	res, _ = log.SentCount(client, "parser_2", 1)
	if !res.Complete {
		t.Error("not Complete with both sent counts and both batches")
	}
}

// died after sending the result and before Finish: the last batch comes back
// and has to say Complete again
func TestRedeliveredBatchOfCompleteClientIsComplete(t *testing.T) {
	log, err := Open(t.TempDir(), 1, 1, noApply)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()

	log.SentCount(client, "parser_1", 1)
	log.Batch(client, 1, []byte("a"))
	res, _ := log.Batch(client, 1, []byte("a"))

	if !res.Duplicate || !res.Complete {
		t.Errorf("redelivered Batch(1) = %+v, want Duplicate and Complete", res)
	}
}

// after a restart Open replays every effect and the saved k are still duplicates
func TestReopenReplaysEffectsAndKeepsState(t *testing.T) {
	dir := t.TempDir()
	log, err := Open(dir, 1, 1, noApply)
	if err != nil {
		t.Fatal(err)
	}

	log.Batch(client, 1, []byte("a"))
	log.Batch(client, 2, []byte("b"))
	log.Close()

	//log restarts
	var replayed []string
	log, err = Open(dir, 1, 1, func(client string, effect []byte) {
		replayed = append(replayed, string(effect))
	})
	if err != nil {
		t.Fatal(err)

	}

	defer log.Close()
	res, _ := log.Batch(client, 2, []byte("b"))

	if !slices.Equal(replayed, []string{"a", "b"}) {
		t.Errorf("replayed %v, want [a b]", replayed)
	}
	if !res.Duplicate {
		t.Error("Batch(2) after reopen is not Duplicate")
	}
}

// after Finish a late batch is a duplicate, also after a restart
func TestFinishedClientStaysFinished(t *testing.T) {
	dir := t.TempDir()
	log, err := Open(dir, 1, 1, noApply)
	if err != nil {
		t.Fatal(err)
	}

	log.Batch(client, 1, []byte("a"))
	if err := log.Finish(client); err != nil {
		t.Fatal(err)
	}

	log.Close()

	var replayed []string
	log, err = Open(dir, 1, 1, func(client string, effect []byte) {
		replayed = append(replayed, string(effect))
	})
	if err != nil {
		t.Fatal(err)
	}

	defer log.Close()
	res, _ := log.Batch(client, 2, []byte("late"))

	if len(replayed) != 0 {
		t.Errorf("replayed %v of a finished client", replayed)
	}
	if !res.Duplicate {
		t.Error("late Batch of a finished client is not Duplicate")
	}
}

// one message per batch in the order they were saved
func TestSendPendingSendsEveryBatchOnce(t *testing.T) {
	log, err := Open(t.TempDir(), 1, 1, noApply)
	if err != nil {
		t.Fatal(err)
	}

	defer log.Close()
	log.Batch(client, 2, []byte("b"))
	log.Batch(client, 1, []byte("a"))

	var sent []string
	send := func(k uint32, effect []byte) error {
		sent = append(sent, string(effect))
		return nil
	}
	log.SendPending(client, send)
	log.SendPending(client, send)

	if !slices.Equal(sent, []string{"b", "a"}) {
		t.Errorf("sent %v, want [b a]", sent)
	}
}

// died in the middle of sending: after the restart only send what was not sent
func TestSendPendingAfterReopenSkipsWhatWasSent(t *testing.T) {
	dir := t.TempDir()
	log, err := Open(dir, 1, 1, noApply)
	if err != nil {
		t.Fatal(err)
	}

	log.Batch(client, 1, []byte("a"))
	log.Batch(client, 2, []byte("b"))
	log.SendPending(client, func(k uint32, effect []byte) error {
		if k == 2 {
			return errors.New("publish failed")
		}
		return nil
	})
	log.Close()

	log, err = Open(dir, 1, 1, noApply)
	if err != nil {
		t.Fatal(err)
	}

	defer log.Close()
	var sent []string
	log.SendPending(client, func(k uint32, effect []byte) error {
		sent = append(sent, string(effect))
		return nil
	})

	if !slices.Equal(sent, []string{"b"}) {
		t.Errorf("sent %v after reopen, want [b]", sent)
	}
}

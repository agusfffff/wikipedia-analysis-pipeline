package batchlog

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"tp-wikimedia/common/appendlog"
	"tp-wikimedia/common/state"
)

const client = "gateway_1:client_1"

type applied struct{ client, effect string }

// open opens the log in dir for a node that receives every k (replicas 1)
// and returns it with the effects Open replayed.
func open(t *testing.T, dir string, upstreams int) (*Log, []applied) {
	t.Helper()
	return openReplica(t, dir, upstreams, 1)
}

func openReplica(t *testing.T, dir string, upstreams, replicas int) (*Log, []applied) {
	t.Helper()
	var replayed []applied
	l, err := Open(dir, upstreams, replicas, func(c string, effect []byte) { replayed = append(replayed, applied{c, string(effect)}) })
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	t.Cleanup(func() { l.Close() })
	return l, replayed
}

func batch(t *testing.T, l *Log, k uint32, effect string) Result {
	t.Helper()
	res, err := l.Batch(client, k, []byte(effect))
	if err != nil {
		t.Fatalf("Batch(%d) failed: %v", k, err)
	}
	return res
}

func sentCount(t *testing.T, l *Log, origin string, n uint32) Result {
	t.Helper()
	res, err := l.SentCount(client, origin, n)
	if err != nil {
		t.Fatalf("SentCount(%s, %d) failed: %v", origin, n, err)
	}
	return res
}

func TestRepeatedBatchIsDuplicate(t *testing.T) {
	l, _ := open(t, t.TempDir(), 1)

	if res := batch(t, l, 7, "a"); res.Duplicate {
		t.Fatal("first Batch(7) reported Duplicate")
	}
	if res := batch(t, l, 7, "a"); !res.Duplicate {
		t.Fatal("second Batch(7) did not report Duplicate")
	}
}

// Two parsers: parser 1 sent 2 batches with data, parser 2 sent 1. The
// client is complete only with both sent counts and 3 distinct k; repeated
// sent counts and batches do not count twice.
func TestCompleteWithEverySentCountAndEveryBatch(t *testing.T) {
	l, _ := open(t, t.TempDir(), 2)

	steps := []struct {
		name         string
		do           func() Result
		wantComplete bool
	}{
		{"sent count parser 1", func() Result { return sentCount(t, l, "parser_1", 2) }, false},
		{"batch 1", func() Result { return batch(t, l, 1, "a") }, false},
		{"batch 1 again", func() Result { return batch(t, l, 1, "a") }, false},
		{"batch 4", func() Result { return batch(t, l, 4, "b") }, false},
		{"sent count parser 1 again", func() Result { return sentCount(t, l, "parser_1", 2) }, false},
		{"sent count parser 2", func() Result { return sentCount(t, l, "parser_2", 1) }, false},
		{"batch 2", func() Result { return batch(t, l, 2, "c") }, true},
	}
	for _, step := range steps {
		if got := step.do().Complete; got != step.wantComplete {
			t.Fatalf("after %s: Complete = %v, want %v", step.name, got, step.wantComplete)
		}
	}
}

// The node died after publishing the result and before Finish: the message
// that completed the client comes back and must report Complete again.
func TestRedeliveredBatchOfCompleteClientReportsComplete(t *testing.T) {
	l, _ := open(t, t.TempDir(), 1)
	sentCount(t, l, "parser_1", 1)
	batch(t, l, 3, "a")

	if res := batch(t, l, 3, "a"); !res.Duplicate || !res.Complete {
		t.Fatalf("redelivered Batch(3) = %+v, want Duplicate and Complete", res)
	}
}

// After a restart Open replays every saved effect once, in order, and keeps
// what was already counted: the saved k are duplicates and the sent counts count.
func TestReopenReplaysEffectsAndKeepsState(t *testing.T) {
	dir := t.TempDir()
	l, _ := open(t, dir, 1)
	sentCount(t, l, "parser_1", 2)
	batch(t, l, 1, "a")
	batch(t, l, 1, "a")
	batch(t, l, 4, "b")
	if err := l.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	reopened, replayed := open(t, dir, 1)

	if want := []applied{{client, "a"}, {client, "b"}}; !slices.Equal(replayed, want) {
		t.Fatalf("replayed %v, want %v", replayed, want)
	}
	if res := batch(t, reopened, 4, "b"); !res.Duplicate || !res.Complete {
		t.Fatalf("Batch(4) after reopening = %+v, want Duplicate and Complete", res)
	}
}

// If saving fails the node nacks and the batch comes back: it must be saved
// then, not taken as a duplicate of a record that never reached the disk.
func TestBatchNotSavedIsNotMarked(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "log")
	l, _ := open(t, dir, 1)
	// a file where the log directory goes makes every Append fail
	if err := os.WriteFile(dir, nil, 0o644); err != nil {
		t.Fatalf("blocking the log directory: %v", err)
	}
	if _, err := l.Batch(client, 5, []byte("a")); err == nil {
		t.Fatal("Batch saved into a blocked directory")
	}

	if err := os.Remove(dir); err != nil {
		t.Fatalf("unblocking the log directory: %v", err)
	}
	if res := batch(t, l, 5, "a"); res.Duplicate {
		t.Fatal("Batch(5) after a failed save reported Duplicate")
	}
}

// After Finish (result sent, or ClientAbort) a late batch or sent count is a
// duplicate and does not bring the client back, not even after a restart.
func TestFinishedClientStaysFinished(t *testing.T) {
	dir := t.TempDir()
	l, _ := open(t, dir, 1)
	sentCount(t, l, "parser_1", 1)
	batch(t, l, 1, "a")
	if err := l.Finish(client); err != nil {
		t.Fatalf("Finish failed: %v", err)
	}

	if res := batch(t, l, 2, "late"); !res.Duplicate || res.Complete {
		t.Fatalf("late Batch = %+v, want Duplicate and not Complete", res)
	}
	if res := sentCount(t, l, "parser_2", 1); !res.Duplicate || res.Complete {
		t.Fatalf("late SentCount = %+v, want Duplicate and not Complete", res)
	}
	l.Close()

	reopened, replayed := open(t, dir, 1)
	if len(replayed) != 0 {
		t.Fatalf("replayed %v of a finished client", replayed)
	}
	if res := batch(t, reopened, 3, "late"); !res.Duplicate {
		t.Fatalf("late Batch after reopening = %+v, want Duplicate", res)
	}
}

// Died between the tombstone and dropping the log: on restart the log of a
// tombstoned client is not replayed and is deleted.
func TestOpenDropsLogOfTombstonedClient(t *testing.T) {
	dir := t.TempDir()
	l, _ := open(t, dir, 1)
	batch(t, l, 1, "a")
	l.Close()
	tombstones, err := state.NewExpiringSet(filepath.Join(dir, finishedFile), state.DefaultEntryTTL)
	if err != nil {
		t.Fatalf("opening tombstones: %v", err)
	}
	tombstones.Add(client)

	_, replayed := open(t, dir, 1)
	if len(replayed) != 0 {
		t.Fatalf("replayed %v of a tombstoned client", replayed)
	}
	if clients, _ := appendlog.New(dir).Clients(); len(clients) != 0 {
		t.Fatalf("logs left on disk for %q", clients)
	}
}

// If the tombstone cannot be saved, Finish keeps the log: dropping it would
// leave neither log nor tombstone after a crash, and a late message would
// start the client again. The node nacks and Finish works on the retry.
func TestFinishKeepsLogWhenTombstoneIsNotSaved(t *testing.T) {
	dir := t.TempDir()
	l, _ := open(t, dir, 1)
	sentCount(t, l, "parser_1", 1)
	batch(t, l, 1, "a")
	// a directory where the tombstones file goes makes saving it fail
	tombstonesPath := filepath.Join(dir, finishedFile)
	if err := os.Mkdir(tombstonesPath, 0o755); err != nil {
		t.Fatalf("blocking the tombstones file: %v", err)
	}
	if err := l.Finish(client); err == nil {
		t.Fatal("Finish returned nil without saving the tombstone")
	}
	if res := batch(t, l, 1, "a"); !res.Duplicate || !res.Complete {
		t.Fatalf("Batch(1) after a failed Finish = %+v, want the client still complete", res)
	}

	if err := os.Remove(tombstonesPath); err != nil {
		t.Fatalf("unblocking the tombstones file: %v", err)
	}
	if err := l.Finish(client); err != nil {
		t.Fatalf("retrying Finish failed: %v", err)
	}
	if clients, _ := appendlog.New(dir).Clients(); len(clients) != 0 {
		t.Fatalf("logs left on disk for %q", clients)
	}
}

// Replica 2 of 3 gets k = 2, 5, 8 from one parser that reported 3 batches:
// the sharded k count as 3 distinct batches and close the client, also after
// reopening.
func TestShardedReplicaCountsItsOwnBatches(t *testing.T) {
	dir := t.TempDir()
	l, _ := openReplica(t, dir, 1, 3)
	sentCount(t, l, "parser_1", 3)
	batch(t, l, 2, "a")
	batch(t, l, 5, "b")
	if res := batch(t, l, 5, "b"); !res.Duplicate {
		t.Fatal("repeated Batch(5) did not report Duplicate")
	}
	if res := batch(t, l, 8, "c"); !res.Complete {
		t.Fatalf("Batch(8) = %+v, want Complete", res)
	}
	l.Close()

	reopened, _ := openReplica(t, dir, 1, 3)
	if res := batch(t, reopened, 8, "c"); !res.Duplicate || !res.Complete {
		t.Fatalf("Batch(8) after reopening = %+v, want Duplicate and Complete", res)
	}
}

// k = 0 means a message without seq: it cannot be deduplicated, so Batch
// refuses it instead of saving it again on every redelivery.
func TestBatchWithoutKIsRejected(t *testing.T) {
	l, _ := open(t, t.TempDir(), 1)
	if _, err := l.Batch(client, 0, []byte("a")); err == nil {
		t.Fatal("Batch(0) returned nil")
	}
}

type sent struct {
	k      uint32
	effect string
}

// sendPending runs SendPending recording what it sent; failAt makes send fail
// on that k (0: never).
func sendPending(t *testing.T, l *Log, failAt uint32) ([]sent, error) {
	t.Helper()
	var got []sent
	err := l.SendPending(client, func(k uint32, effect []byte) error {
		if k == failAt {
			return errors.New("publish failed")
		}
		got = append(got, sent{k, string(effect)})
		return nil
	})
	return got, err
}

// The result goes out one message per saved batch, with its k and effect, in
// the order they were saved; what was already sent is not sent again.
func TestSendPendingSendsEveryBatchOnce(t *testing.T) {
	l, _ := open(t, t.TempDir(), 1)
	sentCount(t, l, "parser_1", 2)
	batch(t, l, 4, "b")
	batch(t, l, 1, "a")

	got, err := sendPending(t, l, 0)
	if err != nil {
		t.Fatalf("SendPending failed: %v", err)
	}
	if want := []sent{{4, "b"}, {1, "a"}}; !slices.Equal(got, want) {
		t.Fatalf("sent %v, want %v", got, want)
	}
	if again, _ := sendPending(t, l, 0); len(again) != 0 {
		t.Fatalf("second SendPending sent %v again", again)
	}
}

// A failed publish stops the send (the node nacks); the retry starts at the
// batch that failed and does not repeat the ones already confirmed.
func TestSendPendingResumesAfterAFailedSend(t *testing.T) {
	l, _ := open(t, t.TempDir(), 1)
	for _, k := range []uint32{1, 2, 3} {
		batch(t, l, k, "x")
	}

	got, err := sendPending(t, l, 2)
	if err == nil {
		t.Fatal("SendPending returned nil although send failed")
	}
	if want := []sent{{1, "x"}}; !slices.Equal(got, want) {
		t.Fatalf("first attempt sent %v, want %v", got, want)
	}

	got, err = sendPending(t, l, 0)
	if err != nil {
		t.Fatalf("retry failed: %v", err)
	}
	if want := []sent{{2, "x"}, {3, "x"}}; !slices.Equal(got, want) {
		t.Fatalf("retry sent %v, want %v", got, want)
	}
}

// Died in the middle of sending the result: after the restart only the
// batches without a sent record go out.
func TestSendPendingAfterReopenSkipsWhatWasSent(t *testing.T) {
	dir := t.TempDir()
	l, _ := open(t, dir, 1)
	for _, k := range []uint32{1, 2, 3} {
		batch(t, l, k, "x")
	}
	sendPending(t, l, 3)
	l.Close()

	reopened, replayed := open(t, dir, 1)
	if len(replayed) != 3 {
		t.Fatalf("replayed %d effects, want 3: sent records are not effects", len(replayed))
	}
	got, err := sendPending(t, reopened, 0)
	if err != nil {
		t.Fatalf("SendPending after reopening failed: %v", err)
	}
	if want := []sent{{3, "x"}}; !slices.Equal(got, want) {
		t.Fatalf("sent %v after reopening, want %v", got, want)
	}
}

func TestSendPendingOfFinishedClientSendsNothing(t *testing.T) {
	l, _ := open(t, t.TempDir(), 1)
	batch(t, l, 1, "x")
	if err := l.Finish(client); err != nil {
		t.Fatalf("Finish failed: %v", err)
	}
	if got, err := sendPending(t, l, 0); err != nil || len(got) != 0 {
		t.Fatalf("SendPending of a finished client sent %v, err %v", got, err)
	}
}

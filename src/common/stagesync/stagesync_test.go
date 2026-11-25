package stagesync

import (
	"path/filepath"
	"testing"
)

// newTracker builds a tracker for replica 1 of a stage fed by two upstreams.
func newTracker() *Tracker {
	return New(1, 2)
}

// echo simulates the control exchange fanout delivering a broadcast back to
// its own replica, as happens with a real fanout binding.
func echo(tr *Tracker, clientID string, r *Report) Result {
	if r == nil {
		return Result{}
	}
	return tr.HandleReport(clientID, *r)
}

func TestClosesWhenAllEOFsConsumedAndAllDataReceived(t *testing.T) {
	tr := newTracker()

	res := tr.RecordData("c1")
	if res.Closed || res.Broadcast != nil {
		t.Fatalf("data before close: closed=%v broadcast=%v, want false/nil", res.Closed, res.Broadcast)
	}
	tr.RecordData("c1")

	res = tr.RecordUpstreamEOF("c1", "g1", 2)
	if res.Closed {
		t.Fatal("closed with a single upstream EOF, want open")
	}
	if res.Broadcast == nil {
		t.Fatal("EOF did not trigger a report broadcast")
	}
	if *res.Broadcast != (Report{ReplicaID: 1, Received: 2, Eofs: 1, Expected: 2}) {
		t.Errorf("broadcast = %+v, want {1 2 1 2}", *res.Broadcast)
	}
	// the fanout echoes the report back to its own replica
	echo(tr, "c1", res.Broadcast)

	// replica 2 consumed the other upstream EOF plus the announced batches
	res = tr.HandleReport("c1", Report{ReplicaID: 2, Received: 2, Eofs: 1, Expected: 2})
	if !res.Closed {
		t.Fatal("did not close once every upstream EOF was consumed and received == expected")
	}
	if res.Broadcast != nil {
		t.Errorf("reply broadcast = %+v, want nil (replica already reported)", res.Broadcast)
	}
}

func TestIdleReplicaClosesViaReportReply(t *testing.T) {
	// Replica 2 never consumed data or EOFs from the input queue; it must still
	// close by replying to the reports of replica 1 (fanout echoes them back).
	tr := New(2, 1)

	res := tr.HandleReport("c1", Report{ReplicaID: 1, Received: 1, Eofs: 1, Expected: 2})
	if res.Closed {
		t.Fatal("closed with received < expected, want open")
	}
	if res.Broadcast == nil {
		t.Fatal("first foreign report did not trigger a reply broadcast")
	}
	if *res.Broadcast != (Report{ReplicaID: 2, Received: 0, Eofs: 0, Expected: 0}) {
		t.Errorf("idle reply = %+v, want zero report with own replica id", *res.Broadcast)
	}
	echo(tr, "c1", res.Broadcast)

	res = tr.HandleReport("c1", Report{ReplicaID: 1, Received: 2, Eofs: 1, Expected: 2})
	if !res.Closed {
		t.Fatal("idle replica did not close once totals were reached")
	}
}

func TestDuplicateUpstreamEOFIsCountedOnce(t *testing.T) {
	tr := newTracker()

	first := tr.RecordUpstreamEOF("c1", "g1", 2)
	if first.Broadcast == nil {
		t.Fatal("first EOF did not trigger a broadcast")
	}
	dup := tr.RecordUpstreamEOF("c1", "g1", 2)
	if dup.Broadcast == nil {
		t.Error("duplicate EOF did not re-broadcast, want a retry of the last report")
	}
	if *dup.Broadcast != *first.Broadcast {
		t.Errorf("duplicate broadcast = %+v, want the same report %+v", *dup.Broadcast, *first.Broadcast)
	}

	tr.HandleReport("c1", Report{ReplicaID: 2, Received: 2, Eofs: 1, Expected: 2})
	if tr.IsFinished("c1") {
		t.Error("client closed from a duplicate of g1's EOF, want open until g2's EOF is consumed")
	}
}

func TestDoesNotCloseWithMissingData(t *testing.T) {
	tr := newTracker()

	tr.RecordUpstreamEOF("c1", "g1", 2)
	tr.RecordUpstreamEOF("c1", "g2", 0)
	tr.HandleReport("c1", Report{ReplicaID: 2, Received: 0, Eofs: 2, Expected: 2})

	if tr.IsFinished("c1") {
		t.Fatal("closed with received < expected, want open")
	}
}

func TestDoesNotCloseWithMissingUpstreamEOF(t *testing.T) {
	tr := newTracker()

	tr.RecordData("c1")
	tr.RecordData("c1")
	tr.RecordUpstreamEOF("c1", "g1", 2)
	tr.HandleReport("c1", Report{ReplicaID: 2, Received: 2, Eofs: 1, Expected: 2})

	if tr.IsFinished("c1") {
		t.Fatal("closed with eofs < upstreams, want open")
	}
}

func TestClosesExactlyOnce(t *testing.T) {
	tr := newTracker()

	// each upstream EOF is consumed by exactly one replica: g1 by this one,
	// g2 by replica 2
	tr.RecordData("c1")
	tr.RecordData("c1")
	res := tr.RecordUpstreamEOF("c1", "g1", 2)
	echo(tr, "c1", res.Broadcast)

	first := tr.HandleReport("c1", Report{ReplicaID: 2, Received: 0, Eofs: 1, Expected: 0})
	if !first.Closed {
		t.Fatal("did not close when totals were reached")
	}

	// a redelivered report re-closes while the close action has not finished:
	// this is what lets a failed final publish retry through the redelivery
	second := tr.HandleReport("c1", Report{ReplicaID: 2, Received: 0, Eofs: 1, Expected: 0})
	if !second.Closed {
		t.Error("redelivered report did not re-close before Finish, want a retry")
	}

	tr.Finish("c1")

	after := tr.HandleReport("c1", Report{ReplicaID: 2, Received: 0, Eofs: 2, Expected: 2})
	if after.Closed || after.Broadcast != nil {
		t.Error("report for a finished client triggered a close, want no-op")
	}
	afterData := tr.RecordData("c1")
	if afterData.Broadcast != nil {
		t.Error("data for a finished client triggered a broadcast, want no-op")
	}
	afterEOF := tr.RecordUpstreamEOF("c1", "g3", 1)
	if afterEOF.Broadcast != nil {
		t.Error("EOF for a finished client triggered a broadcast, want no-op")
	}
}

func TestKeepsClientsSeparate(t *testing.T) {
	tr := newTracker()

	tr.RecordData("c1")
	tr.RecordData("c1")
	res := tr.RecordUpstreamEOF("c1", "g1", 2)
	echo(tr, "c1", res.Broadcast)

	tr.RecordData("c2")
	res = tr.RecordUpstreamEOF("c2", "g1", 1)
	echo(tr, "c2", res.Broadcast)

	// replica 2 consumed g2's EOF for both clients
	res = tr.HandleReport("c1", Report{ReplicaID: 2, Received: 0, Eofs: 1, Expected: 0})
	if !res.Closed {
		t.Fatal("c1 did not close")
	}
	tr.Finish("c1")
	if !tr.IsFinished("c1") {
		t.Error("c1 is not finished after Finish")
	}
	if tr.IsFinished("c2") {
		t.Error("c2 closed from c1's reports")
	}

	res = tr.HandleReport("c2", Report{ReplicaID: 2, Received: 0, Eofs: 1, Expected: 0})
	if !res.Closed {
		t.Fatal("c2 did not close")
	}
	tr.Finish("c2")
	if !tr.IsFinished("c2") {
		t.Error("c2 is not finished after Finish")
	}
}

func TestBroadcastsOnDataAfterClosingLocally(t *testing.T) {
	// After a replica reported (closed=true), every further data batch must be
	// broadcast so peers keep receiving its growing received count.
	tr := newTracker()

	tr.RecordUpstreamEOF("c1", "g1", 2)
	tr.RecordData("c1")
	res := tr.RecordData("c1")
	if res.Broadcast == nil {
		t.Fatal("data after local close did not trigger a report broadcast")
	}
	if res.Broadcast.Received != 2 {
		t.Errorf("broadcast received = %d, want 2", res.Broadcast.Received)
	}
}

func TestPersistentTrackerRecoversStateAndFinishedClients(t *testing.T) {
	dir := t.TempDir()

	// Instance 1 before restart: flushEvery = 3
	tr1, err := NewPersistent(1, 2, dir, 3)
	if err != nil {
		t.Fatalf("NewPersistent(tr1) failed: %v", err)
	}

	// Client "done_client" finishes completely on tr1
	tr1.RecordData("done_client")
	rDone := tr1.RecordUpstreamEOF("done_client", "g1", 1)
	echo(tr1, "done_client", rDone.Broadcast)
	resDone := tr1.HandleReport("done_client", Report{ReplicaID: 2, Received: 0, Eofs: 1, Expected: 0})
	if !resDone.Closed {
		t.Fatal("done_client should have closed on tr1")
	}
	tr1.Finish("done_client")

	// Client "active_client" receives 3 batches (triggers periodic checkpoint at 3),
	// plus 1 extra batch flushed on clean exit, plus 1 upstream EOF from "g1".
	tr1.RecordData("active_client")
	tr1.RecordData("active_client")
	tr1.RecordData("active_client") // auto-checkpointed at batch 3
	tr1.RecordData("active_client") // dirty batch #4
	rActive := tr1.RecordUpstreamEOF("active_client", "g1", 4)
	echo(tr1, "active_client", rActive.Broadcast)
	if err := tr1.Flush(); err != nil {
		t.Fatalf("tr1.Flush() failed: %v", err)
	}

	// Simulate restart: create tr2 on the same directory
	tr2, err := NewPersistent(1, 2, dir, 3)
	if err != nil {
		t.Fatalf("NewPersistent(tr2) failed: %v", err)
	}

	if !tr2.IsFinished("done_client") {
		t.Fatal("expected done_client to remain finished after restart")
	}

	// Redelivered "g1" EOF on tr2 must be deduplicated because seenEOF was persisted
	dupEOF := tr2.RecordUpstreamEOF("active_client", "g1", 4)
	if dupEOF.Broadcast == nil || dupEOF.Broadcast.Eofs != 1 || dupEOF.Broadcast.Received != 4 {
		t.Fatalf("unexpected broadcast after duplicate g1 EOF on recovered tracker: %+v", dupEOF.Broadcast)
	}

	// Now replica 2 reports the second upstream EOF ("g2" with 0 batches), which should close "active_client"
	closeRes := tr2.HandleReport("active_client", Report{ReplicaID: 2, Received: 0, Eofs: 1, Expected: 0})
	if !closeRes.Closed {
		t.Fatal("expected active_client to close on tr2 once replica 2 report arrived")
	}
}

func TestPersistentTrackerFlushSavesUncommittedDataBatches(t *testing.T) {
	dir := t.TempDir()

	// flushEvery = 10, but only 2 batches arrive before clean shutdown
	tr1, err := NewPersistent(1, 1, dir, 10)
	if err != nil {
		t.Fatalf("NewPersistent(tr1) failed: %v", err)
	}
	tr1.RecordData("c1")
	tr1.RecordData("c1")
	if err := tr1.Flush(); err != nil {
		t.Fatalf("Flush() failed: %v", err)
	}

	// Restarted instance must have received == 2
	tr2, err := NewPersistent(1, 1, dir, 10)
	if err != nil {
		t.Fatalf("NewPersistent(tr2) failed: %v", err)
	}
	res := tr2.RecordUpstreamEOF("c1", "g1", 2)
	if res.Broadcast == nil || res.Broadcast.Received != 2 {
		t.Fatalf("recovered tracker broadcast = %+v, want Received=2", res.Broadcast)
	}
	closeRes := echo(tr2, "c1", res.Broadcast)
	if !closeRes.Closed {
		t.Fatal("expected c1 to close immediately with recovered Received=2")
	}
}

func TestPersistentTrackerFinishDropsPerClientFileAndDropClearsAll(t *testing.T) {
	dir := t.TempDir()

	tr, err := NewPersistent(1, 1, dir, 1)
	if err != nil {
		t.Fatalf("NewPersistent failed: %v", err)
	}
	tr.RecordData("c_done")
	tr.Finish("c_done")

	matches, err := filepath.Glob(filepath.Join(dir, "state_*.bin"))
	if err != nil {
		t.Fatalf("Glob failed: %v", err)
	}
	if len(matches) != 0 {
		t.Fatalf("expected 0 per-client state files after Finish, got %v", matches)
	}

	// Active client aborted via Drop
	tr.RecordData("c_abort")
	matches, _ = filepath.Glob(filepath.Join(dir, "state_*.bin"))
	if len(matches) != 1 {
		t.Fatalf("expected 1 per-client state file for active client, got %v", matches)
	}

	tr.Drop("c_abort")
	matches, _ = filepath.Glob(filepath.Join(dir, "state_*.bin"))
	if len(matches) != 0 {
		t.Fatalf("expected 0 per-client state files after Drop, got %v", matches)
	}
	if tr.IsFinished("c_abort") {
		t.Fatal("expected IsFinished(c_abort) to be false after Drop")
	}
}

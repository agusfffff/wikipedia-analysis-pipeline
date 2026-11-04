package stagesync

import "testing"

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

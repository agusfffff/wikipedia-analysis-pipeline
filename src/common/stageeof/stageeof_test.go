package stageeof

import "testing"

// the replica publishes its report and merges it back when it arrives through the control exchange
func mergeOwn(t *testing.T, c Client, replica int) (Client, bool) {
	t.Helper()
	next, _, done := c.Merge(replica, c.Report())
	return next, done
}

func TestOneReplicaFinishesWhenEveryBatchWasReceived(t *testing.T) {
	c := New(1)
	c, _ = c.Received()
	c, _ = c.Received()
	c = c.EOF(2)

	if _, done := mergeOwn(t, c, 1); !done {
		t.Fatal("expected the client to be done with 2 of 2 batches and the only EOF")
	}
}

func TestNotDoneWhileABatchIsMissing(t *testing.T) {
	c := New(1)
	c, _ = c.Received()
	c = c.EOF(2)

	if _, done := mergeOwn(t, c, 1); done {
		t.Fatal("expected the client not to be done with 1 of 2 batches")
	}
}

func TestNotDoneWhileAnUpstreamEOFIsMissing(t *testing.T) {
	c := New(2)
	c, _ = c.Received()
	c = c.EOF(1)

	if _, done := mergeOwn(t, c, 1); done {
		t.Fatal("expected the client not to be done with 1 of 2 upstream EOFs")
	}
}

func TestTwoReplicasFinishWithTheBatchesAndEOFsSplitBetweenThem(t *testing.T) {
	// replica 1 got both batches, replica 2 got the only EOF
	r1 := New(1)
	r1, _ = r1.Received()
	r1, _ = r1.Received()
	r2 := New(1).EOF(2)

	r1, publish, done := r1.Merge(2, r2.Report())
	if !publish || done {
		t.Fatalf("expected replica 1 to publish its count and wait for it, got publish=%v done=%v", publish, done)
	}
	if _, done := mergeOwn(t, r1, 1); !done {
		t.Fatal("expected replica 1 to be done")
	}

	r2, _, _ = r2.Merge(1, r1.Report())
	if _, done := mergeOwn(t, r2, 2); !done {
		t.Fatal("expected replica 2 to be done")
	}
}

func TestReceivedPublishesOnlyOnceClosed(t *testing.T) {
	c := New(1)
	c, publish := c.Received()
	if publish {
		t.Fatal("expected no publish before the client is closed")
	}

	c = c.EOF(2)
	if _, publish := c.Received(); !publish {
		t.Fatal("expected a publish for a batch received after the client was closed")
	}
}

func TestOlderReportOfAReplicaIsIgnored(t *testing.T) {
	c := New(1)
	c, _, _ = c.Merge(2, Report{Received: 2, EOFs: 1, Expected: 2})
	c, _, _ = c.Merge(2, Report{Received: 1, EOFs: 1, Expected: 2})

	if _, _, done := c.Merge(1, c.Report()); !done {
		t.Fatal("expected the older report not to replace the newer one")
	}
}

func TestRepeatedReportIsCountedOnce(t *testing.T) {
	c := New(1)
	c, _, _ = c.Merge(2, Report{Received: 1, EOFs: 1, Expected: 2})
	c, _, _ = c.Merge(2, Report{Received: 1, EOFs: 1, Expected: 2})

	if _, _, done := c.Merge(1, c.Report()); done {
		t.Fatal("expected a repeated report not to add up twice")
	}
}

func TestStateIsUnchangedWhenTheCallerDiscardsTheNext(t *testing.T) {
	c := New(1)
	c, _ = c.Received()

	// the publish of these failed, so the caller keeps c
	c.EOF(1)
	c.Merge(2, Report{Received: 0, EOFs: 1, Expected: 1})

	if got := c.Report(); got != (Report{Received: 1}) {
		t.Fatalf("expected the own count untouched, got %+v", got)
	}
	if _, publish, _ := c.Merge(1, c.Report()); !publish {
		t.Fatal("expected the client to be still open")
	}
	if _, _, done := c.Merge(1, c.Report()); done {
		t.Fatal("expected the discarded report of replica 2 not to be kept")
	}
}

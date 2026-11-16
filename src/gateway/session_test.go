package main

import (
	"testing"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware/middlewaretest"
	"tp-wikimedia/common/model"
)

func TestQueryCompletesOnlyWhenEveryReplicaEnded(t *testing.T) {
	s := NewClientSession("c1", nil)

	if done, _ := s.MarkReplicaEnded(model.Query1, 1, 2); done {
		t.Fatal("query completed with 1 of 2 replicas ended")
	}
	if done, _ := s.MarkReplicaEnded(model.Query1, 2, 2); !done {
		t.Fatal("query not completed with 2 of 2 replicas ended")
	}
}

func TestRepeatedEndOfAReplicaCountsOnce(t *testing.T) {
	s := NewClientSession("c1", nil)

	s.MarkReplicaEnded(model.Query1, 1, 2)
	if done, _ := s.MarkReplicaEnded(model.Query1, 1, 2); done {
		t.Fatal("query completed with the same replica ending twice")
	}
}

func TestAllDoneAfterTheFiveQueries(t *testing.T) {
	s := NewClientSession("c1", nil)

	var allDone bool
	for q := model.Query1; q <= model.Query5; q++ {
		_, allDone = s.MarkReplicaEnded(q, 1, 1)
	}
	if !allDone {
		t.Fatal("allDone = false after the 5 queries completed")
	}
}

func TestResultHandlerRequeuesWhenClientNotConnected(t *testing.T) {
	sm := NewSessionManager()
	rh := NewResultHandler(sm)

	msg, err := inner.SerializeQueryResult("gw1:client_1", model.Query1, false, "payload")
	if err != nil {
		t.Fatalf("SerializeQueryResult failed: %v", err)
	}

	if err := rh.ProcessResultMessage(*msg); err == nil {
		t.Fatal("expected error (nack/requeue) when client session is not connected, got nil")
	}
}

func TestSessionClosePreservesQueueWhileDeleteRemovesIt(t *testing.T) {
	fakeConsumer := middlewaretest.New()
	s := NewClientSession("gw1:client_1", nil)
	s.SetResultsConsumer(fakeConsumer)

	// Normal Close (e.g., on gateway shutdown/disconnect) must not delete the queue
	if err := s.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if fakeConsumer.IsDeleted() {
		t.Fatal("Close() deleted the per-client results queue, want preserved for failover")
	}

	fakeConsumer2 := middlewaretest.New()
	s2 := NewClientSession("gw1:client_2", nil)
	s2.SetResultsConsumer(fakeConsumer2)
	s2.DeleteResultsQueue()
	if !fakeConsumer2.IsDeleted() {
		t.Fatal("DeleteResultsQueue() did not delete the per-client results queue")
	}
}

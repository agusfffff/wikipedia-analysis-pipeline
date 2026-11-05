package main

import (
	"testing"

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

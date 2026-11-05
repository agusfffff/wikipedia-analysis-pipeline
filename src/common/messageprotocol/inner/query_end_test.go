package inner

import (
	"testing"

	"tp-wikimedia/common/model"
)

func TestQueryEndCarriesReplicaAndTotal(t *testing.T) {
	msg, _ := SerializeQueryEnd("c1", model.Query1, 2, 3)

	replicaID, total, err := DeserializeQueryEnd(msg)
	if err != nil || replicaID != 2 || total != 3 {
		t.Errorf("got (replica %d, total %d, err %v), want (2, 3, nil)", replicaID, total, err)
	}
}

func TestQueryEndIsStillAnEndMarker(t *testing.T) {
	msg, _ := SerializeQueryEnd("c1", model.Query1, 2, 3)

	clientID, queryID, isEnd, _, err := DeserializeQueryResult(msg)
	if err != nil || clientID != "c1" || queryID != model.Query1 || !isEnd {
		t.Errorf("got (%q, %d, isEnd %v, err %v), want (c1, 1, true, nil)", clientID, queryID, isEnd, err)
	}
}
